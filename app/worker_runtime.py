from __future__ import annotations

from .parallel_video_download import VideoDownloadCleanupFailed

import asyncio
import logging
import os
import random
import time
from threading import Event
from uuid import uuid4
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from aiogram.exceptions import TelegramEntityTooLarge

from .delivery_result import normalize_delivery_result
from .delivery_job_fence import DELIVERY_JOB_TYPES, enter_delivery_job, leave_delivery_job
from .single_publication_reconciliation import existing_publication_key_for_job, reconcile_pending_publication
from .job_service import (
    enqueue_video_download,
    enqueue_video_delivery_fallback,
    enqueue_video_process,
    enqueue_video_send,
)
from .limit_service import LimitService
from .subscription_service import SubscriptionService
from .transport_policy import TransportRateLimited
from .usage_service import UsageService
from .worker_load_service import build_worker_load_snapshot
from .worker_resource_policy import POLICY, WorkerResourcePolicy
from .worker_shutdown import drain_in_flight

logger = logging.getLogger("forwarder")

_LIGHT_JOB_TYPES = {"repost_single", "repost_album", "repost_campaign_send_copy", "repost_campaign_delete_copy"}
_HEAVY_STAGE_TYPES = {"video_download", "video_process", "video_send", "video_delivery"}
_LEGACY_PRIORITY_AGE_SEC = 300
_LEGACY_PRIORITY_COOLDOWN_SEC = 60
_LEGACY_PRIORITY_DRAIN_SEC = 15


@dataclass(slots=True)
class _InFlightState:
    light_active: int = 0
    heavy_active: int = 0
    heavy_download_active: int = 0
    heavy_process_active: int = 0
    heavy_send_active: int = 0


class _ThroughputMetrics:
    def __init__(self, window_sec: int) -> None:
        self.window_sec = max(30, int(window_sec))
        self._events: deque[dict[str, Any]] = deque()
        self._stage_durations: dict[str, deque[float]] = defaultdict(deque)
        self._stage_retries: dict[str, int] = defaultdict(int)
        self._lock = asyncio.Lock()

    async def record_done(self, *, queue: str, job_type: str, duration_sec: float) -> None:
        now = time.time()
        async with self._lock:
            self._events.append({"ts": now, "queue": queue, "job_type": job_type})
            self._stage_durations[job_type].append(float(max(duration_sec, 0.0)))
            self._prune(now)

    async def record_retry(self, *, job_type: str) -> None:
        async with self._lock:
            self._stage_retries[job_type] += 1

    async def snapshot(self) -> dict[str, Any]:
        now = time.time()
        async with self._lock:
            self._prune(now)
            light_done = 0
            heavy_done = 0
            by_stage: dict[str, int] = defaultdict(int)
            for event in self._events:
                job_type = str(event.get("job_type") or "")
                if job_type in _LIGHT_JOB_TYPES:
                    light_done += 1
                if job_type in _HEAVY_STAGE_TYPES:
                    heavy_done += 1
                    by_stage[job_type] += 1

            avg_stage_sec: dict[str, float] = {}
            for stage, values in self._stage_durations.items():
                if values:
                    avg_stage_sec[stage] = round(sum(values) / len(values), 3)

            return {
                "window_sec": self.window_sec,
                "light_done": light_done,
                "heavy_done": heavy_done,
                "by_stage": dict(by_stage),
                "avg_stage_sec": avg_stage_sec,
                "stage_retries": dict(self._stage_retries),
            }

    def _prune(self, now_ts: float) -> None:
        border = now_ts - self.window_sec
        while self._events and float(self._events[0].get("ts") or 0.0) < border:
            self._events.popleft()
        for stage in list(self._stage_durations.keys()):
            values = self._stage_durations[stage]
            while len(values) > 5000:
                values.popleft()


_runtime_metrics = _ThroughputMetrics(POLICY.throughput_window_sec)


async def get_worker_runtime_metrics_snapshot() -> dict[str, Any]:
    return await _runtime_metrics.snapshot()


def get_worker_runtime_metrics_snapshot_sync() -> dict[str, Any]:
    loop = None
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    if loop and loop.is_running():
        return {"warning": "runtime_loop_active", "window_sec": POLICY.throughput_window_sec}
    return asyncio.run(_runtime_metrics.snapshot())


def _safe_payload(job: dict) -> dict:
    payload = job.get("payload_json")
    return payload if isinstance(payload, dict) else {}


def _row_get(row, key, default=None):
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[key]
    except Exception:
        return default


def _extract_delivery_ids_from_payload(payload: dict) -> list[int]:
    if not isinstance(payload, dict):
        return []
    raw_ids = payload.get("delivery_ids")
    if isinstance(raw_ids, list):
        result: list[int] = []
        for value in raw_ids:
            try:
                result.append(int(value))
            except Exception:
                continue
        if result:
            return result
    delivery_id = payload.get("delivery_id")
    try:
        return [int(delivery_id)] if delivery_id is not None else []
    except Exception:
        return []


def _delivery_ids_already_sent(repo, delivery_ids: list[int]) -> bool:
    if not delivery_ids:
        return False
    for delivery_id in delivery_ids:
        row = repo.get_delivery(int(delivery_id))
        if str(_row_get(row, "status", "") or "").strip().lower() == "sent":
            return True
    return False


def _delivery_ids_still_processing(repo, delivery_ids: list[int]) -> bool:
    """Read-only check; terminal deliveries should not be deferred forever."""
    return any(
        str(_row_get(repo.get_delivery(int(delivery_id)), "status", "") or "").strip().lower() == "processing"
        for delivery_id in delivery_ids
    )


def _complete_job_if_delivery_already_sent(
    repo, job_id: int, payload: dict, *, stage: str,
    worker_id: str | None = None, finalization_started: Event | None = None,
) -> bool:
    delivery_ids = _extract_delivery_ids_from_payload(payload)
    if not delivery_ids:
        return False
    if not _delivery_ids_already_sent(repo, delivery_ids):
        return False
    pending_reaction = getattr(repo, "has_unfinished_publication_reaction", None)
    if callable(pending_reaction) and any(pending_reaction(delivery_id) is True for delivery_id in delivery_ids):
        return False
    logger.info("IDEMPOTENCY_GUARD_ALREADY_SENT | job_id=%s | stage=%s | delivery_ids=%s", int(job_id), stage, delivery_ids)
    # Finalization may commit before the DB thread returns. Signal heartbeat
    # before the CAS so own completion never looks like an external takeover.
    if finalization_started is not None:
        finalization_started.set()
    if worker_id and hasattr(repo, "finalize_owned_job"):
        updated = repo.finalize_owned_job(int(job_id), worker_id, "complete")
    else:
        updated = repo.complete_job(int(job_id))
    if not updated:
        logger.warning(
            "JOB_FENCED_STALE_COMPLETION | job_id=%s | stage=%s | owner=%s",
            job_id, stage, worker_id,
        )
    else:
        logger.info("JOB_COMPLETED_BY_IDEMPOTENCY_GUARD | job_id=%s | stage=%s | delivery_ids=%s", int(job_id), stage, delivery_ids)
    return True

async def _finish_owned_job(
    repo, action: str, job_id: int, worker_id: str, *args,
    finalization_started: Event | None = None,
) -> bool:
    """Stop heartbeat false positives during CAS, then reject stale executions."""
    if finalization_started is not None:
        finalization_started.set()
    if hasattr(repo, "finalize_owned_job"):
        updated = await asyncio.to_thread(repo.finalize_owned_job, job_id, worker_id, action, *args)
    else:
        updated = await asyncio.to_thread(getattr(repo, f"{action}_job"), job_id, *args)
    if not updated:
        logger.warning("JOB_FENCED_STALE_TRANSITION | job_id=%s | action=%s | owner=%s", job_id, action, worker_id)
        # CancelledError bypasses the worker's generic Exception/retry handler.
        # The old invocation must never reach file cleanup, usage or follow-up
        # changes after a rejected CAS.
        raise asyncio.CancelledError(f"Stale lease owner for job {job_id}, action {action}")
    return True


def _await_chain(task: asyncio.Task, limit: int = 8) -> str:
    """Diagnostic await location for stalled jobs, without message text or credentials."""
    awaited: Any = task.get_coro()
    names: list[str] = []
    for _ in range(limit):
        code = getattr(awaited, "cr_code", None) or getattr(awaited, "gi_code", None)
        frame = getattr(awaited, "cr_frame", None) or getattr(awaited, "gi_frame", None)
        if code is not None:
            names.append(f"{code.co_name}:{frame.f_lineno if frame else '?'}")
        awaited = getattr(awaited, "cr_await", None) or getattr(awaited, "gi_yieldfrom", None)
        if awaited is None:
            break
    return " > ".join(names) or "<await-unavailable>"


async def _heartbeat_active_job(
    repo, job_id: int, worker_id: str, job_type: str, running_task: asyncio.Task,
    *, interval_seconds: float = 15.0, finalization_started: Event | None = None,
) -> None:
    """Keep a live execution from being requeued after 600s without progress DB writes.

    The heartbeat is liveness, not successful Telegram progress. Ownership loss cancels
    the stale local task; final job transitions use CAS to prevent stale updates.
    """
    if not hasattr(repo, "heartbeat_job_processing"):
        return
    started = time.monotonic()
    last_stalled_log = 0.0
    while True:
        await asyncio.sleep(max(0.01, interval_seconds))
        try:
            owned = await asyncio.to_thread(repo.heartbeat_job_processing, job_id, worker_id)
        except Exception as exc:
            logger.warning("JOB_HEARTBEAT_DB_ERROR | job_id=%s | error=%s", job_id, exc)
            continue
        if not owned:
            if finalization_started is not None and finalization_started.is_set():
                # This job may have just committed its own terminal CAS.
                # Never cancel the post-commit usage / cleanup path.
                logger.debug("JOB_HEARTBEAT_OWN_FINALIZATION | job_id=%s | owner=%s", job_id, worker_id)
                return
            logger.error("JOB_HEARTBEAT_OWNERSHIP_LOST | job_id=%s | worker=%s | action=cancel_stale_task", job_id, worker_id)
            running_task.cancel()
            return
        elapsed = time.monotonic() - started
        if elapsed >= 120 and (last_stalled_log == 0.0 or elapsed - last_stalled_log >= 60):
            logger.warning(
                "JOB_LONG_RUNNING | job_id=%s | job_type=%s | owner=%s | elapsed_sec=%s | await_chain=%s",
                job_id, job_type, worker_id, round(elapsed), _await_chain(running_task),
            )
            last_stalled_log = elapsed


def _heavy_stage_key(job_type: str) -> str | None:
    value = str(job_type or "").strip().lower()
    if value == "video_download":
        return "download"
    if value == "video_process":
        return "process"
    if value == "video_send":
        return "send"
    return None


def compute_retry_delay_seconds(queue: str, attempts: int, job_type: str, policy: WorkerResourcePolicy | None = None) -> int:
    cfg = policy or POLICY
    step = max(1, int(attempts))
    if (queue or "").strip().lower() == "heavy" or str(job_type).startswith("video_"):
        schedule = [30, 90, 180]
    else:
        schedule = [10, 30, 60]
    base = schedule[min(step - 1, len(schedule) - 1)]

    if (queue or "").strip().lower() != "heavy" and not str(job_type).startswith("video_"):
        return base

    lo = min(cfg.retry_jitter_min_sec, cfg.retry_jitter_max_sec)
    hi = max(cfg.retry_jitter_min_sec, cfg.retry_jitter_max_sec)
    if hi <= 0:
        return base
    jitter = random.randint(max(0, lo), max(0, hi))
    if jitter > 0:
        logger.info(
            "Retry heavy job отложен с jitter | job_type=%s | base=%s | jitter=%s | total=%s",
            job_type,
            base,
            jitter,
            base + jitter,
        )
    return base + jitter


def _log_video_stage_event(event_text: str, delivery_id: int) -> None:
    logger.info("%s | delivery_id=%s | ts=%s", event_text, int(delivery_id), datetime.now(timezone.utc).isoformat())


def _finalize_invalid_source_file(repo, *, payload: dict, job_id: int, error_text: str, result: dict[str, Any] | None = None) -> None:
    delivery_id = int(payload.get("delivery_id") or 0)
    rule_id = int(payload.get("rule_id") or 0)
    post_id = repo.get_post_id_by_delivery(delivery_id)
    details = dict(result or {})
    repo.mark_delivery_faulty(delivery_id, error_text)
    repo.log_video_event(
        event_type="video_invalid_source_file",
        delivery_id=delivery_id,
        rule_id=rule_id,
        post_id=post_id,
        status="faulty",
        error_text=error_text,
        extra={
            "delivery_id": delivery_id,
            "rule_id": rule_id,
            "job_id": int(job_id),
            "path": details.get("path"),
            "size": details.get("size"),
            "ffprobe_stderr": details.get("ffprobe_stderr"),
            "validation_attempt": details.get("validation_attempt"),
            "max_validation_attempts": details.get("max_validation_attempts"),
        },
    )


def _log_transport_rate_limited_diagnostic_event(
    repo,
    *,
    job_id: int,
    job_type: str,
    queue: str,
    payload: dict,
    exc: TransportRateLimited,
    delay: int,
    error_text: str,
) -> None:
    delivery_id_raw = payload.get("delivery_id")
    rule_id_raw = payload.get("rule_id")
    if delivery_id_raw is None or rule_id_raw is None:
        return
    try:
        delivery_id = int(delivery_id_raw)
        rule_id = int(rule_id_raw)
    except Exception:
        return
    if delivery_id <= 0 or rule_id <= 0:
        return

    post_id = None
    if hasattr(repo, "get_post_id_by_delivery"):
        try:
            post_id = repo.get_post_id_by_delivery(delivery_id)
        except Exception as event_exc:
            logger.warning(
                "TRANSPORT_RATE_LIMIT_EVENT_POST_LOOKUP_FAILED | job_id=%s | delivery_id=%s | error=%s",
                job_id,
                delivery_id,
                event_exc,
            )

    extra = {
        "job_id": int(job_id),
        "job_type": str(job_type),
        "queue": str(queue),
        "backend": exc.backend,
        "op_name": exc.op_name,
        "key": exc.key,
        "retry_after_seconds": exc.retry_after_seconds,
        "delay_seconds": int(delay),
    }

    try:
        if str(job_type).startswith("video_") and hasattr(repo, "log_video_event"):
            repo.log_video_event(
                event_type="transport_rate_limited",
                delivery_id=delivery_id,
                rule_id=rule_id,
                post_id=post_id,
                status="retry",
                error_text=error_text,
                extra=extra,
            )
            return
        if hasattr(repo, "log_delivery_event"):
            repo.log_delivery_event(
                event_type="transport_rate_limited",
                delivery_id=delivery_id,
                rule_id=rule_id,
                post_id=post_id,
                status="retry",
                error_text=error_text,
                extra=extra,
            )
    except Exception as event_exc:
        logger.warning(
            "TRANSPORT_RATE_LIMIT_EVENT_LOG_FAILED | job_id=%s | delivery_id=%s | error=%s",
            job_id,
            delivery_id,
            event_exc,
        )


def cleanup_video_artifacts(payload: dict, *, mode: str) -> None:
    unique_paths: list[str] = []
    for path in [
        payload.get("source_video_path") or payload.get("video_file_path"),
        payload.get("processed_video_path") or payload.get("processed_file_path"),
        payload.get("thumbnail_path"),
        *(payload.get("cleanup_paths") or []),
    ]:
        if not path:
            continue
        value = str(path)
        if value not in unique_paths:
            unique_paths.append(value)

    for path in unique_paths:
        try:
            os.remove(path)
        except FileNotFoundError:
            continue
        except Exception as cleanup_exc:
            logger.warning("VIDEO CLEANUP WARNING | mode=%s | path=%s | error=%s", mode, path, cleanup_exc)


def _can_start_job(queue: str, job_type: str, state: _InFlightState, policy: WorkerResourcePolicy) -> tuple[bool, str | None]:
    if queue == "light":
        if state.light_active >= int(policy.light_max_concurrency):
            return False, "Light worker достиг лимита concurrency"
        return True, None

    if state.heavy_active >= int(policy.heavy_max_concurrency):
        return False, "Heavy worker достиг лимита concurrency"

    stage = _heavy_stage_key(job_type)
    legacy = job_type == "video_delivery"
    if (legacy or stage == "download") and state.heavy_download_active >= int(policy.heavy_download_max_concurrency):
        return False, "Heavy download stage достиг лимита concurrency"
    if (legacy or stage == "process") and state.heavy_process_active >= int(policy.heavy_process_max_concurrency):
        return False, "Heavy process stage достиг лимита concurrency"
    if (legacy or stage == "send") and state.heavy_send_active >= int(policy.heavy_send_max_concurrency):
        return False, "Heavy send stage достиг лимита concurrency"
    return True, None


def _inc_in_flight(queue: str, job_type: str, state: _InFlightState) -> None:
    if queue == "light":
        state.light_active += 1
        return
    state.heavy_active += 1
    stage = _heavy_stage_key(job_type)
    legacy = job_type == "video_delivery"
    if legacy or stage == "download":
        state.heavy_download_active += 1
    if legacy or stage == "process":
        state.heavy_process_active += 1
    if legacy or stage == "send":
        state.heavy_send_active += 1


def _dec_in_flight(queue: str, job_type: str, state: _InFlightState) -> None:
    if queue == "light":
        state.light_active = max(0, state.light_active - 1)
        return
    state.heavy_active = max(0, state.heavy_active - 1)
    stage = _heavy_stage_key(job_type)
    legacy = job_type == "video_delivery"
    if legacy or stage == "download":
        state.heavy_download_active = max(0, state.heavy_download_active - 1)
    if legacy or stage == "process":
        state.heavy_process_active = max(0, state.heavy_process_active - 1)
    if legacy or stage == "send":
        state.heavy_send_active = max(0, state.heavy_send_active - 1)


def _excluded_heavy_types(job_types, policy: WorkerResourcePolicy, buffered: int = 0, *, prefer_legacy: bool = False) -> list[str]:
    """Reserve capacity from lease through final cleanup, not just processing."""
    reserved = _InFlightState()
    for job_type in job_types:
        _inc_in_flight("heavy", job_type, reserved)
    excluded = {
        job_type for job_type in _HEAVY_STAGE_TYPES
        if not _can_start_job("heavy", job_type, reserved, policy)[0]
    }
    # Count incoming downloads before their downstream rows exist. Never
    # throttle processing or sending because of download backpressure.
    if buffered + reserved.heavy_download_active >= policy.heavy_video_buffer_limit:
        excluded.add("video_download")
    if prefer_legacy:
        excluded.update(_HEAVY_STAGE_TYPES - {"video_delivery"})
    return sorted(excluded)


async def _finish_unstarted_job(
    repo, job_id: int, worker_id: str, action: str, error_text: str, delay: int = 1,
) -> bool:
    """A leased job has not entered the Telegram pipeline yet."""
    finalize = getattr(repo, "finalize_leased_job", None)
    if callable(finalize):
        return bool(await asyncio.to_thread(finalize, job_id, worker_id, action, error_text, delay))
    # Compatibility for repositories without the PostgreSQL owner-fenced API.
    if action == "fail":
        return bool(await asyncio.to_thread(repo.fail_job, job_id, error_text))
    method = (getattr(repo, "defer_job", None) if action == "defer" else None) or repo.retry_job
    return bool(await asyncio.to_thread(method, job_id, error_text, delay))


async def _settle_terminal_video_cleanup(
    repo, *, job_id: int, worker_id: str, job_type: str, payload: dict,
    tenant_id: int, error_text: str, finalization_started: Event,
) -> None:
    """Retry persistence only; a failed sender cleanup never authorizes another download."""
    error_text = error_text or "Не удалось безопасно завершить скачивание видео"
    try:
        # A concurrent publication receipt takes precedence over a stale pre-send error.
        key = await existing_publication_key_for_job(repo, "video_send", payload, tenant_id)
        if key is None:
            await asyncio.to_thread(
                repo.finalize_video_download_cleanup_failure,
                delivery_id=int(payload["delivery_id"]), rule_id=int(payload["rule_id"]),
                source_channel=str(payload["source_channel"]), target_id=str(payload["target_id"]),
                target_thread_id=payload.get("target_thread_id"),
                source_message_id=int(payload["message_id"]), error_text=error_text,
            )
            if await asyncio.to_thread(
                _complete_job_if_delivery_already_sent, repo, job_id, payload,
                stage="after_terminal_video_cleanup", worker_id=worker_id,
                finalization_started=finalization_started,
            ):
                return
            # Receipt registration may have won the routing lock after the
            # first lookup. Preserve the job for reconciliation in that case.
            if await existing_publication_key_for_job(repo, "video_send", payload, tenant_id) is None:
                await _finish_owned_job(
                    repo, "fail", job_id, worker_id, error_text,
                    finalization_started=finalization_started,
                )
                return
    except Exception:
        logger.exception("VIDEO_CLEANUP_FAILURE_FINALIZATION_FAILED | job_id=%s", job_id)

    # Durable owner-fenced marker and deferred job transition are one DB write.
    # If even that write fails, retain ownership and retry the marker, never media.
    while True:
        try:
            await _finish_owned_job(
                repo, "defer_video_cleanup", job_id, worker_id, error_text, 30,
                finalization_started=finalization_started,
            )
            return
        except Exception:
            logger.exception("VIDEO_CLEANUP_FAILURE_DEFER_FAILED | job_id=%s", job_id)
            await asyncio.sleep(5)


async def _process_job(repo, sender_service, worker_id: str, queue: str, job: dict, *, policy: WorkerResourcePolicy, state: _InFlightState) -> bool:
    job_id = int(job["id"])
    job_type = str(job["job_type"])
    payload = _safe_payload(job)
    payload.pop("job_id", None)
    payload.pop("tenant_id", None)
    terminal_cleanup_error = payload.pop("terminal_video_cleanup_error", None)
    terminal_cleanup_pending = job_type in {"video_download", "video_delivery"} and isinstance(terminal_cleanup_error, str)
    tenant_id = int(await asyncio.to_thread(
        getattr(repo, "get_rule_tenant_id", lambda _x: 1), int(payload.get("rule_id") or 0)
    ) or 1)
    subscription_service = SubscriptionService(repo)
    usage_service = UsageService(repo)
    limit_service = LimitService(repo, subscription_service, usage_service)

    publication_key = await existing_publication_key_for_job(
        repo, "video_send" if terminal_cleanup_pending else job_type, payload, tenant_id,
    )
    reconcile_only = publication_key is not None
    # Delivery jobs have already consumed quota at admission, including retries
    # and all stages of a video. Keep the subscription gate, not a second quota gate.
    admission_check = (
        limit_service.can_execute_admitted_job if job_type in DELIVERY_JOB_TYPES
        else limit_service.can_enqueue_job
    )
    can_enqueue, enqueue_reason = (True, None) if (reconcile_only or terminal_cleanup_pending) else await asyncio.to_thread(admission_check, tenant_id)
    if not can_enqueue:
        logger.warning("Worker блокирует выполнение job #%s tenant_id=%s: %s", job_id, tenant_id, enqueue_reason)
        if hasattr(repo, "create_billing_event"):
            sub = await asyncio.to_thread(subscription_service.get_active_subscription, int(tenant_id)) or {}
            usage_today = await asyncio.to_thread(usage_service.get_today_usage, int(tenant_id)) or {}
            event_type = "subscription_blocked_action" if str(enqueue_reason or "").strip().lower() == "подписка неактивна" else "limit_job_blocked"
            await asyncio.to_thread(repo.create_billing_event,
                int(tenant_id),
                event_type,
                event_source="worker_runtime",
                metadata={
                    "tenant_id": int(tenant_id),
                    "plan_name": str(sub.get("plan_name") or "FREE"),
                    "action": "worker_job_execution",
                    "reason": str(enqueue_reason or "limit"),
                    "usage_snapshot": {
                        "jobs_count": int(usage_today.get("jobs_count") or 0),
                        "video_count": int(usage_today.get("video_count") or 0),
                    },
                },
            )
        await _finish_unstarted_job(repo, job_id, worker_id, "fail", enqueue_reason or "Подписка неактивна")
        return True

    if not (reconcile_only or terminal_cleanup_pending) and str(job_type).startswith("video_"):
        can_video, video_reason = await asyncio.to_thread(limit_service.can_process_video, tenant_id)
        if not can_video:
            logger.warning("Видео не обработано: лимит тарифа tenant_id=%s reason=%s", tenant_id, video_reason or "unknown")
            if hasattr(repo, "create_billing_event"):
                sub = await asyncio.to_thread(subscription_service.get_active_subscription, int(tenant_id)) or {}
                usage_today = await asyncio.to_thread(usage_service.get_today_usage, int(tenant_id)) or {}
                await asyncio.to_thread(repo.create_billing_event,
                    int(tenant_id),
                    "limit_video_blocked",
                    event_source="worker_runtime",
                    metadata={
                        "tenant_id": int(tenant_id),
                        "plan_name": str(sub.get("plan_name") or "FREE"),
                        "action": "video_processing",
                        "reason": str(video_reason or "limit"),
                        "usage_snapshot": {
                            "jobs_count": int(usage_today.get("jobs_count") or 0),
                            "video_count": int(usage_today.get("video_count") or 0),
                        },
                    },
                )
            friendly = (
                "🎬 Лимит видео на сегодня исчерпан. "
                "Новые видео будут доступны после обновления дневного лимита "
                "или после перехода на PRO."
            )
            await _finish_unstarted_job(repo, job_id, worker_id, "fail", video_reason or friendly)
            return True

    can_start, reason = _can_start_job(queue, job_type, state, policy)
    if not can_start:
        logger.warning("%s | queue=%s | job_id=%s | job_type=%s", reason, queue, job_id, job_type)
        await _finish_unstarted_job(repo, job_id, worker_id, "defer", reason or "Лимит concurrency", 5)
        return True

    # No await between checking and reserving capacity: DB latency must
    # not let concurrent admissions oversubscribe a stage.
    _inc_in_flight(queue, job_type, state)
    try:
        marked = await asyncio.to_thread(repo.mark_job_processing, job_id, worker_id)
    except BaseException:
        _dec_in_flight(queue, job_type, state)
        raise
    if not marked:
        _dec_in_flight(queue, job_type, state)
        return False

    started_at = time.perf_counter()

    finalization_started = Event()
    heartbeat_task = None
    scope_token = None
    result: dict[str, Any] | None = None
    try:
        # Setup is covered by the same owner-fenced error handling and
        # resource cleanup as execution; no slot/heartbeat can escape.
        logger.info("JOB PROCESSING | %s обрабатывает задачу #%s (%s)", worker_id, job_id, job_type)
        heartbeat_task = asyncio.create_task(
            _heartbeat_active_job(
                repo, job_id, worker_id, job_type, asyncio.current_task(),
                finalization_started=finalization_started,
                interval_seconds=2.0 if job_type in DELIVERY_JOB_TYPES else 15.0,
            )
        )
        scope_token = enter_delivery_job(repo, job_type, int(payload.get("rule_id") or 0), job_id, worker_id)
        if terminal_cleanup_pending and not reconcile_only:
            raise VideoDownloadCleanupFailed(terminal_cleanup_error)
        # Late publication mappings may identify an already queued self-loop
        # echo. Suppress exact echoes before entering any Telegram RPC.
        if not reconcile_only and job_type in {"repost_single", "repost_album", "video_download", "video_process", "video_delivery", "video_send"}:
            echo_guard = getattr(repo, "quarantine_queued_self_target_echo_deliveries", None)
            ids = _extract_delivery_ids_from_payload(payload)
            if callable(echo_guard) and ids:
                echoes = await asyncio.to_thread(
                    echo_guard, int(payload.get("rule_id") or 0), ids,
                    job_id=job_id, worker_id=worker_id,
                )
                if echoes is None:
                    logger.warning("JOB_FENCED_STALE_ECHO_GUARD | job_id=%s", job_id)
                    return True
                if echoes:
                    logger.warning(
                        "SELF_LOOP_ECHO_FENCED_BEFORE_SEND | rule=%s | job=%s | echoes=%s",
                        payload.get("rule_id"), job_id, echoes,
                    )
                    completed = await _finish_owned_job(
                        repo, "complete", job_id, worker_id,
                        finalization_started=finalization_started,
                    )
                    if completed and job_type in {"video_download", "video_process", "video_delivery", "video_send"}:
                        try:
                            cleanup_video_artifacts(payload, mode="success")
                        except Exception:
                            logger.exception("SELF_LOOP_ECHO_VIDEO_CLEANUP_FAILED | job=%s", job_id)
                    return True
        if not reconcile_only and job_type in {"repost_single", "repost_album", "repost_campaign_send_copy", "repost_campaign_delete_copy", "video_delivery", "video_send"}:
            guarded = await asyncio.to_thread(
                _complete_job_if_delivery_already_sent,
                repo,
                job_id,
                payload,
                stage="before_sender",
            worker_id=worker_id,
            finalization_started=finalization_started,
            )
            if guarded:
                return True
        if reconcile_only:
            try:
                raw_result = await reconcile_pending_publication(sender_service, publication_key)
            except Exception:
                logger.exception("JOB_PUBLICATION_RECONCILE_FAILED | job_id=%s", job_id)
                raw_result = {"ok": False, "accepted": True, "retryable": False, "publication_pending": True}
            delivery_result = normalize_delivery_result(raw_result or {
                "ok": False, "retryable": False, "accepted": True,
                "error_text": "publication_receipt_changed_no_resend",
            })
            result = delivery_result.to_dict()
            ok = delivery_result.ok
        elif job_type == "repost_single":
            raw_result = await sender_service.execute_repost_single_from_job(**payload)
            delivery_result = normalize_delivery_result(raw_result)
            result = delivery_result.to_dict()
            ok = delivery_result.ok
        elif job_type == "repost_album":
            async def pre_send_echo_guard(member_ids):
                return await asyncio.to_thread(
                    echo_guard, int(payload.get("rule_id") or 0), member_ids,
                    job_id=job_id, worker_id=worker_id,
                )

            album_payload = dict(payload)
            if callable(echo_guard):
                album_payload["pre_send_echo_guard"] = pre_send_echo_guard
            raw_result = await sender_service.execute_repost_album_from_job(**album_payload)
            if isinstance(raw_result, dict) and raw_result.get("self_loop_echo_fenced"):
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                return True
            delivery_result = normalize_delivery_result(raw_result)
            result = delivery_result.to_dict()
            ok = delivery_result.ok
        elif job_type == "video_download":
            _log_video_stage_event("VIDEO DOWNLOAD START | запуск стадии скачивания", int(payload.get("delivery_id") or 0))
            result = await sender_service.execute_video_download_from_job(
                **payload,
                job_attempt=int(job.get("attempts") or 0) + 1,
            )
            if result.get("fallback_to_legacy"):
                await asyncio.to_thread(enqueue_video_delivery_fallback, repo, int(payload.get("delivery_id") or 0))
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                _log_video_stage_event("VIDEO FALLBACK TO LEGACY | fallback в video_delivery", int(payload.get("delivery_id") or 0))
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            if result.get("ok"):
                next_payload = dict(payload)
                next_payload["source_video_path"] = result.get("source_video_path")
                next_payload["processed_video_path"] = None
                next_payload["thumbnail_path"] = None
                next_payload["cleanup_paths"] = [result.get("source_video_path")] if result.get("source_video_path") else []
                await asyncio.to_thread(enqueue_video_process, repo, next_payload)
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                _log_video_stage_event("VIDEO DOWNLOAD DONE | стадия скачивания завершена", int(payload.get("delivery_id") or 0))
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            ok = False
        elif job_type == "video_process":
            _log_video_stage_event("VIDEO PROCESS START | запуск стадии обработки", int(payload.get("delivery_id") or 0))
            result = await sender_service.execute_video_process_from_job(
                **payload,
                job_attempt=int(job.get("attempts") or 0) + 1,
            )
            if result.get("fallback_to_legacy"):
                await asyncio.to_thread(enqueue_video_delivery_fallback, repo, int(payload.get("delivery_id") or 0))
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                _log_video_stage_event("VIDEO FALLBACK TO LEGACY | fallback в video_delivery", int(payload.get("delivery_id") or 0))
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            if result.get("ok"):
                next_payload = dict(payload)
                next_payload["source_video_path"] = payload.get("source_video_path") or payload.get("video_file_path")
                next_payload["processed_video_path"] = result.get("processed_video_path")
                next_payload["thumbnail_path"] = result.get("thumbnail_path")
                next_payload["processing_diagnostics"] = result.get("processing_diagnostics")
                next_payload["cleanup_paths"] = result.get("cleanup_paths") or payload.get("cleanup_paths") or []
                await asyncio.to_thread(enqueue_video_send, repo, next_payload)
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                _log_video_stage_event("VIDEO PROCESS DONE | стадия обработки завершена", int(payload.get("delivery_id") or 0))
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            if result.get("restart_download"):
                delivery_id = int(payload.get("delivery_id") or 0)
                await asyncio.to_thread(
                    enqueue_video_download, repo,
                    delivery_id,
                    extra_payload={
                        "invalid_file_attempts": int(result.get("invalid_file_attempts") or int(payload.get("invalid_file_attempts") or 0) + 1),
                    },
                )
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                cleanup_video_artifacts(payload, mode="restart_download")
                _log_video_stage_event(
                    "VIDEO PROCESS RETRY DOWNLOAD | обнаружен битый файл, создана повторная download-задача",
                    delivery_id,
                )
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            ok = False
        elif job_type == "video_send":
            _log_video_stage_event("VIDEO SEND START | запуск стадии отправки", int(payload.get("delivery_id") or 0))
            raw_result = await sender_service.execute_video_send_from_job(**payload)
            delivery_result = normalize_delivery_result(raw_result)
            result = delivery_result.to_dict()
            if delivery_result.fallback_to_legacy:
                await asyncio.to_thread(enqueue_video_delivery_fallback, repo, int(payload.get("delivery_id") or 0))
                await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
                _log_video_stage_event("VIDEO FALLBACK TO LEGACY | fallback в video_delivery", int(payload.get("delivery_id") or 0))
                await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
                return True
            ok = delivery_result.ok
            if ok:
                _log_video_stage_event("VIDEO SEND DONE | стадия отправки завершена", int(payload.get("delivery_id") or 0))
        elif job_type == "video_delivery":
            raw_result = await sender_service.execute_video_delivery_from_job(**payload)
            delivery_result = normalize_delivery_result(raw_result)
            result = delivery_result.to_dict()
            ok = delivery_result.ok
        else:
            await _finish_owned_job(repo, "fail", job_id, worker_id, f"Неподдерживаемый job_type: {job_type}", finalization_started=finalization_started)
            logger.warning("JOB FAILED | %s завершил задачу #%s с ошибкой: неподдерживаемый тип", worker_id, job_id)
            return True

        if isinstance(result, dict) and result.get("album_membership_changed_pre_send"):
            # No send RPC was invoked. After checking job ownership and the
            # exact failed-before-send attempt, let the scheduler regroup
            # the album from the authoritative logical queue.
            release = getattr(repo, "release_stale_album_job_members", None)
            released = None
            if callable(release):
                finalization_started.set()
                try:
                    released = await asyncio.to_thread(
                        release, job_id=job_id, worker_id=worker_id,
                        rule_id=int(payload.get("rule_id") or 0),
                        delivery_ids=_extract_delivery_ids_from_payload(payload),
                        idempotency_key=str(result.get("idempotency_key") or ""),
                    )
                except Exception:
                    logger.exception("ALBUM_STALE_PAYLOAD_RELEASE_FAILED | job_id=%s", job_id)
            if released is None:
                # A failed/vetoed release must not abandon processing rows.
                # CAS also rejects an owner whose transaction already committed.
                await _finish_owned_job(
                    repo, "defer", job_id, worker_id,
                    "Альбом изменился; безопасный сброс недоступен", 60,
                    finalization_started=finalization_started,
                )
            else:
                logger.warning(
                    "ALBUM_STALE_PAYLOAD_RELEASED | job_id=%s | members=%s | count=%s",
                    job_id, payload.get("delivery_ids"), released,
                )
            return True

        if result is not None:
            result_retryable = bool(result.get("retryable", True))
            log_needed = bool(
                (not ok)
                or bool(result.get("cache_hit"))
                or bool(result.get("accepted"))
                or bool(result.get("fallback_to_legacy"))
            )
            if log_needed:
                logger.info(
                    "DELIVERY_RESULT_NORMALIZED | job_id=%s | job_type=%s | ok=%s | retryable=%s | accepted=%s | cache_hit=%s | fallback_to_legacy=%s | sent_message_ids=%s",
                    job_id,
                    job_type,
                    ok,
                    result_retryable,
                    bool(result.get("accepted")),
                    bool(result.get("cache_hit")),
                    bool(result.get("fallback_to_legacy")),
                    result.get("sent_message_ids") or [],
                )

        if isinstance(result, dict) and result.get("publication_pending") is True:
            await _finish_owned_job(repo, "defer", job_id, worker_id, "", 30, finalization_started=finalization_started)
            return True

        if ok:
            completed = await _finish_owned_job(repo, "complete", job_id, worker_id, finalization_started=finalization_started)
            if not completed:
                return True
            if job_type == "video_send":
                cleanup_video_artifacts(payload, mode="success")
            # Учитываем видео usage один раз на завершение конечной стадии доставки.
            # Это защищает от накрутки на download/process/retry этапах.
            if str(job_type) in {"video_send", "video_delivery"}:
                await asyncio.to_thread(usage_service.increment_video, tenant_id, 1)
            logger.info("JOB DONE | %s завершил задачу #%s", worker_id, job_id)
            await _runtime_metrics.record_done(queue=queue, job_type=job_type, duration_sec=time.perf_counter() - started_at)
            return True

        guarded = await asyncio.to_thread(
            _complete_job_if_delivery_already_sent,
            repo,
            job_id,
            payload,
            stage="after_unsuccessful_result",
            worker_id=worker_id,
            finalization_started=finalization_started,
        )
        if guarded:
            return True

        retryable = bool(payload.get("retryable", True))
        error_text = "Исполнитель вернул неуспешный результат"
        if isinstance(result, dict):
            retryable = bool(result.get("retryable", True))
            result_error_text = str(result.get("error_text") or "").strip()
            if result_error_text:
                error_text = result_error_text
            if bool(result.get("final_invalid_source_file")):
                if hasattr(repo, "heartbeat_job_processing"):
                    if not await asyncio.to_thread(repo.heartbeat_job_processing, job_id, worker_id):
                        logger.warning("JOB_FENCED_STALE_INVALID_SOURCE | job_id=%s", job_id)
                        return True
                await asyncio.to_thread(
                    _finalize_invalid_source_file,
                    repo,
                    payload=payload,
                    job_id=job_id,
                    error_text=error_text,
                    result=result,
                )
        attempts = int(job.get("attempts") or 0) + 1
        max_attempts = int(job.get("max_attempts") or 3)
        if (not retryable) or attempts >= max_attempts:
            if (not reconcile_only and job_type == "video_download" and retryable
                    and isinstance(result, dict) and result.get("download_failed")):
                # The last failed pre-send download must not strand a delivery
                # in processing. Reuse the receipt-safe terminal settlement.
                await _settle_terminal_video_cleanup(
                    repo, job_id=job_id, worker_id=worker_id, job_type=job_type,
                    payload=payload, tenant_id=tenant_id, error_text=error_text,
                    finalization_started=finalization_started,
                )
                return True
            # Unknown send result after a crashed/expired owner must not
            # leave a delivery forever processing and block the whole rule.
            # At the LAST retry, finish only orphaned entries, after a
            # current lease check; never issue a second Telegram upload.
            if (
                retryable and attempts >= max_attempts
                and job_type in {"repost_single", "repost_album"}
                and isinstance(result, dict)
                and result.get("manual_review_required")
                and result.get("idempotency_key")
                and hasattr(repo, "finalize_orphaned_repost_attempt")
            ):
                owner_ok = True
                if hasattr(repo, "heartbeat_job_processing"):
                    owner_ok = bool(await asyncio.to_thread(repo.heartbeat_job_processing, job_id, worker_id))
                if not owner_ok:
                    logger.warning("REPOST_ORPHAN_FINALIZE_LEASE_LOST | job_id=%s | action=skip", job_id)
                    return True
                try:
                    candidates = payload.get("delivery_ids") or [payload.get("delivery_id")]
                    delivery_ids = [int(x) for x in candidates if x is not None]
                    count = await asyncio.to_thread(
                        repo.finalize_orphaned_repost_attempt,
                        idempotency_key=str(result["idempotency_key"]),
                        job_id=job_id, worker_id=worker_id,
                        rule_id=int(payload.get("rule_id") or 0),
                        delivery_ids=delivery_ids, error_text=error_text,
                    )
                    logger.warning(
                        "REPOST_ORPHAN_FINALIZED | job_id=%s | rule_id=%s | marked_manual_review=%s | action=no_resend",
                        job_id, payload.get("rule_id"), count,
                    )
                except Exception:
                    logger.exception("REPOST_ORPHAN_FINALIZE_ERROR | job_id=%s | action=defer_not_fail", job_id)
                    count = 0
                if not count:
                    # Two competing last-attempt workers can veto one another.
                    # Defer while any delivery is still processing; otherwise
                    # fail the exhausted job normally (no infinite deferral of
                    # deliveries already resolved as sent/faulty/deleted).
                    try:
                        still_processing = await asyncio.to_thread(
                            _delivery_ids_still_processing, repo, delivery_ids,
                        )
                    except Exception:
                        still_processing = True  # DB outage must not abandon recovery.
                    if still_processing:
                        delay = max(30, compute_retry_delay_seconds(queue, attempts, job_type, policy))
                        await _finish_owned_job(
                            repo, "defer", job_id, worker_id,
                            "Orphan finalization vetoed/unavailable; recheck without second send",
                            delay, finalization_started=finalization_started,
                        )
                        logger.warning(
                            "REPOST_ORPHAN_FINALIZE_DEFERRED | job_id=%s | rule_id=%s | "
                            "delay_sec=%s | attempts_unchanged=true | action=no_resend",
                            job_id, payload.get("rule_id"), delay,
                        )
                        await _runtime_metrics.record_retry(job_type=job_type)
                        return True
            failed = await _finish_owned_job(repo, "fail", job_id, worker_id, error_text, finalization_started=finalization_started)
            if failed and job_type.startswith("video_"):
                cleanup_video_artifacts(payload, mode="final_failure")
            logger.warning("JOB FAILED | Задача #%s помечена как failed", job_id)
        else:
            delay = compute_retry_delay_seconds(queue, attempts, job_type, policy)
            # Explicit Bot API rate limits are rejected BEFORE publishing.
            # Honor Telegram's retry_after instead of the shorter worker
            # backoff, while keeping ambiguous accepted sends terminal.
            if isinstance(result, dict) and result.get("retry_after_seconds"):
                delay = max(delay, int(result["retry_after_seconds"]) + 1)
            await _finish_owned_job(repo, "retry", job_id, worker_id, error_text, delay, finalization_started=finalization_started)
            logger.warning("VIDEO STAGE RETRY | задача переведена в retry | #%s | через %s сек", job_id, delay)
            await _runtime_metrics.record_retry(job_type=job_type)
        return True

    except TransportRateLimited as exc:
        delay = int(exc.retry_after_seconds) + 10
        error_text = (
            f"Transport rate limited: backend={exc.backend} "
            f"op={exc.op_name} key={exc.key} "
            f"retry_after={exc.retry_after_seconds}"
        )

        if hasattr(repo, "defer_job"):
            await _finish_owned_job(repo, "defer", job_id, worker_id, error_text, delay, finalization_started=finalization_started)
        else:
            logger.warning(
                "TRANSPORT_RATE_LIMIT_DEFER_FALLBACK | job_id=%s | repository_missing_defer_job=true",
                job_id,
            )
            await _finish_owned_job(repo, "retry", job_id, worker_id, error_text, delay, finalization_started=finalization_started)

        await asyncio.to_thread(
            _log_transport_rate_limited_diagnostic_event,
            repo,
            job_id=job_id,
            job_type=job_type,
            queue=queue,
            payload=payload,
            exc=exc,
            delay=delay,
            error_text=error_text,
        )

        logger.warning(
            "TRANSPORT_RATE_LIMIT_JOB_DEFERRED | job_id=%s | job_type=%s | queue=%s | "
            "backend=%s | op=%s | key=%s | retry_after=%s | delay=%s",
            job_id,
            job_type,
            queue,
            exc.backend,
            exc.op_name,
            exc.key,
            exc.retry_after_seconds,
            delay,
        )
        await _runtime_metrics.record_retry(job_type=job_type)
        return True

    except Exception as exc:
        if isinstance(exc, VideoDownloadCleanupFailed) and job_type in {"video_download", "video_delivery"}:
            await _settle_terminal_video_cleanup(
                repo, job_id=job_id, worker_id=worker_id, job_type=job_type,
                payload=payload, tenant_id=tenant_id, error_text=str(exc),
                finalization_started=finalization_started,
            )
            return True
        if not finalization_started.is_set():
            try:
                latest_key = await existing_publication_key_for_job(repo, job_type, payload, tenant_id)
            except Exception:
                latest_key = None
                logger.exception("JOB_PUBLICATION_RECEIPT_LOOKUP_FAILED | job_id=%s", job_id)
            if latest_key is not None:
                await _finish_owned_job(repo, "defer", job_id, worker_id, "", 30, finalization_started=finalization_started)
                return True
        guarded = await asyncio.to_thread(
            _complete_job_if_delivery_already_sent,
            repo,
            job_id,
            payload,
            stage="after_exception",
            worker_id=worker_id,
            finalization_started=finalization_started,
        )
        if guarded:
            logger.warning("JOB_EXCEPTION_SUPPRESSED_AFTER_SENT | job_id=%s | error=%s", job_id, exc)
            return True
        attempts = int(job.get("attempts") or 0) + 1
        max_attempts = int(job.get("max_attempts") or 3)
        terminal_too_large = job_type in _HEAVY_STAGE_TYPES and isinstance(exc, TelegramEntityTooLarge)
        terminal_cleanup = job_type in _HEAVY_STAGE_TYPES and isinstance(exc, VideoDownloadCleanupFailed)
        if terminal_too_large or terminal_cleanup or attempts >= max_attempts:
            failed = await _finish_owned_job(repo, "fail", job_id, worker_id, str(exc), finalization_started=finalization_started)
            if failed and terminal_too_large:
                cleanup_video_artifacts(payload, mode="final_failure")
                logger.warning(
                    "VIDEO_SEND_TOO_LARGE_TERMINAL | job_id=%s | job_type=%s | delivery_id=%s",
                    job_id, job_type, payload.get("delivery_id"),
                )
            logger.warning("JOB FAILED | Задача #%s завершилась ошибкой: %s", job_id, exc)
        else:
            delay = compute_retry_delay_seconds(queue, attempts, job_type, policy)
            await _finish_owned_job(repo, "retry", job_id, worker_id, str(exc), delay, finalization_started=finalization_started)
            logger.warning("Задача переведена в retry | #%s | через %s сек: %s", job_id, delay, exc)
            await _runtime_metrics.record_retry(job_type=job_type)
        return True
    finally:
        try:
            leave_delivery_job(scope_token)
        finally:
            _dec_in_flight(queue, job_type, state)
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)


async def _run_one_job(repo, sender_service, worker_id: str, queue: str, *, policy: WorkerResourcePolicy | None = None, state: _InFlightState | None = None) -> bool:
    cfg = policy or POLICY
    active_state = state or _InFlightState()

    lease_batch = cfg.lease_batch_size_light if queue == "light" else cfg.lease_batch_size_heavy
    queue_cap = cfg.light_max_concurrency if queue == "light" else cfg.heavy_max_concurrency
    active_now = active_state.light_active if queue == "light" else active_state.heavy_active
    lease_limit = max(1, min(int(lease_batch), max(int(queue_cap) - int(active_now), 1)))
    if hasattr(repo, "lease_fair_jobs"):
        leased = await asyncio.to_thread(repo.lease_fair_jobs, queue, worker_id, lease_limit, 30)
    else:
        leased = await asyncio.to_thread(repo.lease_jobs, queue, worker_id, lease_limit, 30)
    if not leased:
        return False

    job = leased[0]
    logger.info("JOB LEASED | %s взял задачу #%s (%s)", worker_id, int(job["id"]), str(job["job_type"]))
    # Возвращаем остальные в очередь, если взяли batch>1 и сейчас не запускаем их.
    for extra in leased[1:]:
        await _finish_unstarted_job(repo, int(extra["id"]), worker_id, "defer", "Контролируемый leasing: слот пока недоступен")

    return await _process_job(repo, sender_service, worker_id, queue, job, policy=cfg, state=active_state)


async def _worker_loop(repo, sender_service, *, queue: str, worker_id: str, policy: WorkerResourcePolicy, stop_event: asyncio.Event | None = None) -> None:
    state = _InFlightState()
    in_flight: set[asyncio.Task] = set()
    reservations: dict[asyncio.Task, str] = {}
    queue_limit = int(policy.light_max_concurrency if queue == "light" else policy.heavy_max_concurrency)

    logger.info("%s worker запущен: %s | max_concurrency=%s", queue.capitalize(), worker_id, queue_limit)
    last_saturation_log = 0.0
    last_backpressure_log = 0.0
    last_legacy_priority_log = 0.0
    next_legacy_priority_at = 0.0
    legacy_wait_started = None

    try:
        while True:
            if stop_event is not None and stop_event.is_set():
                logger.info("Worker завершает работу в graceful shutdown | queue=%s", queue)
                break

            if queue == "heavy":
                load = await asyncio.to_thread(build_worker_load_snapshot, repo, policy)
                if load.heavy_hard_limit_exceeded:
                    logger.warning(
                        "Heavy backlog превысил жёсткий порог | heavy_pending=%s | hard_limit=%s",
                        load.heavy_pending,
                        policy.backlog_hard_limit_heavy,
                    )
                elif load.heavy_soft_limit_exceeded:
                    logger.warning(
                        "Система перешла в degraded mode | heavy_pending=%s | soft_limit=%s",
                        load.heavy_pending,
                        policy.backlog_soft_limit_heavy,
                    )
                if load.retry_storm_warning:
                    logger.warning(
                        "Retry storm warning | heavy_retry_in_flight=%s | cap=%s",
                        load.heavy_retry_in_flight,
                        policy.max_heavy_retries_in_flight,
                    )

            while in_flight and len(in_flight) >= queue_limit:
                if stop_event is not None and stop_event.is_set():
                    break
                done, pending = await asyncio.wait(in_flight, return_when=asyncio.FIRST_COMPLETED, timeout=0.3)
                in_flight = set(pending)
                if not done:
                    now = time.monotonic()
                    if now - last_saturation_log >= 30.0:
                        logger.warning(
                            "%s worker достиг лимита concurrency | active=%s | limit=%s",
                            queue.capitalize(), len(in_flight), queue_limit,
                        )
                        last_saturation_log = now
                    break

            if stop_event is not None and stop_event.is_set():
                logger.info("WORKER_DRAIN | queue=%s | active=%s | action=stop_leasing", queue, len(in_flight))
                break
            if len(in_flight) >= queue_limit:
                await asyncio.sleep(0.2 if queue == "light" else 0.5)
                continue

            available = max(queue_limit - len(in_flight), 0)
            batch_size = policy.lease_batch_size_light if queue == "light" else policy.lease_batch_size_heavy
            lease_limit = max(1, min(available, int(batch_size)))
            leased: list[dict[str, Any]] = []
            # Unique per batch: an old async attempt can never impersonate a new lease.
            lease_owner = f"{worker_id}:{uuid4().hex}"
            stage_lease = getattr(repo, "lease_stage_aware_job", None)
            if queue == "heavy" and callable(stage_lease):
                active_kinds = [kind for task, kind in reservations.items() if not task.done()]
                now = time.monotonic()
                incoming = active_kinds.count("video_download") + active_kinds.count("video_delivery")
                if load.buffered_video_jobs + incoming >= policy.heavy_video_buffer_limit and now - last_backpressure_log >= 30:
                    logger.warning("HEAVY_DOWNLOAD_BACKPRESSURE | buffered=%s | incoming=%s", load.buffered_video_jobs, incoming)
                    last_backpressure_log = now
                prefer_legacy = (load.oldest_runnable_legacy_age_sec >= _LEGACY_PRIORITY_AGE_SEC
                                 and now >= next_legacy_priority_at and "video_delivery" not in active_kinds)
                if prefer_legacy and now - last_legacy_priority_log >= 30:
                    logger.warning("LEGACY_VIDEO_PRIORITY | age_sec=%s", load.oldest_runnable_legacy_age_sec)
                    last_legacy_priority_log = now
                excluded = _excluded_heavy_types(active_kinds, policy, load.buffered_video_jobs, prefer_legacy=prefer_legacy)
                if prefer_legacy and _HEAVY_STAGE_TYPES.issubset(excluded):
                    if legacy_wait_started is None:
                        legacy_wait_started = now
                    if now - legacy_wait_started >= _LEGACY_PRIORITY_DRAIN_SEC:
                        next_legacy_priority_at = now + _LEGACY_PRIORITY_COOLDOWN_SEC
                        prefer_legacy = False
                        excluded = _excluded_heavy_types(active_kinds, policy, load.buffered_video_jobs)
                else:
                    legacy_wait_started = None
                if not prefer_legacy:
                    legacy_wait_started = None
                if _HEAVY_STAGE_TYPES.issubset(excluded):
                    await asyncio.sleep(0.6)
                    continue
                try:
                    leased = await asyncio.to_thread(stage_lease, lease_owner, excluded)
                except Exception:
                    logger.exception("HEAVY_STAGE_AWARE_LEASE_FAILED")
                    await asyncio.sleep(1.0)
                    continue
                # Once a priority lease was attempted, yield a cooldown even
                # if another worker took the legacy row or fairness vetoed it.
                # Do not start the cooldown while waiting for slots to drain.
                if prefer_legacy:
                    next_legacy_priority_at = time.monotonic() + _LEGACY_PRIORITY_COOLDOWN_SEC
            elif hasattr(repo, "lease_fair_jobs"):
                try:
                    leased = await asyncio.to_thread(repo.lease_fair_jobs, queue, lease_owner, lease_limit, 30)
                except Exception as exc:
                    logger.warning(
                        "Fair leasing недоступен, используем fallback к обычному lease | queue=%s | ошибка=%s",
                        queue,
                        exc,
                    )
                    leased = await asyncio.to_thread(repo.lease_jobs, queue, lease_owner, lease_limit, 30)
            else:
                leased = await asyncio.to_thread(repo.lease_jobs, queue, lease_owner, lease_limit, 30)
            if not leased:
                await asyncio.sleep(0.2 if queue == "light" else 0.6)
                continue

            for job in leased:
                if stop_event is not None and stop_event.is_set():
                    # Lease returned after drain started. No Telegram send was begun.
                    released = await _finish_unstarted_job(
                        repo, int(job["id"]), lease_owner, "defer", "Worker draining: job never started",
                    )
                    logger.info("WORKER_DRAIN | queue=%s | job_id=%s | released=%s", queue, job["id"], released)
                    continue
                if len(in_flight) >= queue_limit:
                    await _finish_unstarted_job(
                        repo, int(job["id"]), lease_owner, "defer", "Контролируемый leasing: нет свободных execution slots",
                    )
                    continue
                logger.info("JOB LEASED | %s взял задачу #%s (%s)", worker_id, int(job["id"]), str(job["job_type"]))
                task = asyncio.create_task(_process_job(repo, sender_service, lease_owner, queue, job, policy=policy, state=state))
                in_flight.add(task)
                reservations[task] = str(job["job_type"])

                def forget(done):
                    in_flight.discard(done)
                    reservations.pop(done, None)

                task.add_done_callback(forget)

    except asyncio.CancelledError:
        logger.info("Worker получил сигнал отмены | queue=%s | worker_id=%s", queue, worker_id)
        raise
    finally:
        if in_flight:
            logger.info("Worker ждёт завершения in-flight задач | queue=%s | count=%s", queue, len(in_flight))
            await drain_in_flight(
                tuple(in_flight), timeout_sec=policy.graceful_shutdown_timeout_sec,
                logger=logger, queue=queue,
            )


async def run_light_worker(repo, sender_service, worker_id: str = "light-worker-1", *, stop_event: asyncio.Event | None = None, policy: WorkerResourcePolicy | None = None) -> None:
    await _worker_loop(repo, sender_service, queue="light", worker_id=worker_id, stop_event=stop_event, policy=policy or POLICY)


async def run_heavy_worker(repo, sender_service, worker_id: str = "heavy-worker-1", *, stop_event: asyncio.Event | None = None, policy: WorkerResourcePolicy | None = None) -> None:
    await _worker_loop(repo, sender_service, queue="heavy", worker_id=worker_id, stop_event=stop_event, policy=policy or POLICY)
