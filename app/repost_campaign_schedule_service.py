from __future__ import annotations

from app.runtime_utils import run_db

import asyncio
import hashlib
import json
import logging
import os
from uuid import uuid4
from datetime import datetime, timedelta, timezone
from typing import Any

from app.repost_campaign_placement_service import RepostCampaignPlacementService
from app.repost_campaign_runtime_service import (
    RepostCampaignActionResult, campaign_content_fingerprint, campaign_destination_blocker_text,
    parse_campaign_schedule_preview,
)
from app.repost_campaign_top_time import normalize_repost_campaign_top_time_settings

CAMPAIGN_SCHEDULE_TIMEZONE_OFFSET_MINUTES = 180
CAMPAIGN_SCHEDULE_TIMEZONE_LABEL = "UTC+3"
CAMPAIGN_SCHEDULE_LOOP_INTERVAL_SECONDS = 15
CAMPAIGN_SCHEDULE_STUCK_SECONDS = 300
CAMPAIGN_SCHEDULE_CLEAN_CHANNEL_RETRY_SECONDS = 300
CAMPAIGN_SCHEDULE_CLEAN_CHANNEL_MAX_ATTEMPTS = 288
CAMPAIGN_SCHEDULE_POLICY_MAX_ATTEMPTS = 5


def schedule_confirmation_digest(*, rule_id, scheduled_at_utc, saved_post, readiness, top_time):
    """Bind a confirmation to content, canonical recipients, duration and time."""
    vector = [(str(int(readiness["main_target_id"])), readiness.get("main_target_thread_id"))]
    vector.extend((str(int(t["target_id"])), t.get("target_thread_id"))
                  for t in readiness.get("ready_extra_targets") or [])
    payload = [rule_id, int(scheduled_at_utc.timestamp()), int(readiness["saved_post_id"]),
               int(readiness["show_seconds"]), campaign_content_fingerprint(saved_post), vector, top_time]
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]


def campaign_schedule_now_utc() -> datetime:
    return datetime.now(timezone.utc)


def parse_campaign_schedule_input_to_utc(
    text: str,
    *,
    now_utc: datetime | None = None,
    timezone_offset_minutes: int = 180,
) -> datetime | None:
    src = (text or "").strip()
    now_utc = now_utc or campaign_schedule_now_utc()
    local_now = now_utc + timedelta(minutes=timezone_offset_minutes)

    for fmt in ("%d.%m %H:%M", "%d.%m.%Y %H:%M", "%Y-%m-%d %H:%M"):
        try:
            local_value = datetime.strptime(src, fmt)
        except Exception:
            continue

        if fmt == "%d.%m %H:%M":
            local_value = local_value.replace(year=local_now.year)

        scheduled_utc = (local_value - timedelta(minutes=timezone_offset_minutes)).replace(tzinfo=timezone.utc)
        if scheduled_utc < now_utc + timedelta(minutes=1):
            return None
        return scheduled_utc

    return None


def _coerce_schedule_datetime_utc(value) -> datetime:
    try:
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str):
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        else:
            return campaign_schedule_now_utc()
    except Exception:
        return campaign_schedule_now_utc()

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _campaign_schedule_clean_channel_next_retry_at(now_utc: datetime | None = None) -> datetime:
    now = now_utc or campaign_schedule_now_utc()
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    return now + timedelta(seconds=CAMPAIGN_SCHEDULE_CLEAN_CHANNEL_RETRY_SECONDS)


def _campaign_schedule_clean_channel_attempt_count(row: dict | None) -> int:
    try:
        return max(0, int((row or {}).get("clean_channel_wait_attempt_count") or 0))
    except (TypeError, ValueError):
        return 0


def _campaign_schedule_clean_channel_wait_reason(policy_state: dict | None) -> str:
    blockers = ((policy_state or {}).get("base_readiness") or {}).get("destination_blockers") or []
    return campaign_destination_blocker_text(blockers[0]) if blockers else "Чистый канал занят активной рекламой"


def _is_scheduled_launch_blocked_by_clean_channel_result(result) -> bool:
    if not result or result.ok is not False:
        return False

    extra = result.extra if isinstance(getattr(result, "extra", None), dict) else {}
    launch_readiness = extra.get("launch_readiness") if isinstance(extra.get("launch_readiness"), dict) else {}

    if extra.get("clean_channel_blocked") is True:
        return True
    if extra.get("active_placement") is True:
        return True
    if launch_readiness.get("active_placement") is True:
        return True
    try:
        if int(launch_readiness.get("delete_failed") or 0) > 0:
            return True
    except (TypeError, ValueError):
        pass

    return result.error_text in {
        "Кампания уже активна",
        "Есть проблемы удаления в предыдущем запуске.",
    }


def format_campaign_schedule_datetime(
    value: datetime | str | None,
    *,
    timezone_offset_minutes: int = 180,
    timezone_label: str = "UTC+3",
) -> str:
    if value is None:
        return "—"

    dt: datetime
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        dt = value

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    local = dt.astimezone(timezone.utc) + timedelta(minutes=timezone_offset_minutes)
    return f"{local.strftime('%d.%m %H:%M')} {timezone_label}"


class RepostCampaignScheduleService:
    def __init__(self, *, repo, campaign_runtime, logger_=None):
        self.repo = repo
        self.campaign_runtime = campaign_runtime
        self.logger = logger_ or logging.getLogger("forwarder")

    def build_schedule_readiness(self, *, rule_id: int, scheduled_at_utc: datetime) -> dict:
        readiness = self.campaign_runtime.build_campaign_launch_readiness(rule_id=rule_id)
        readiness["scheduled_at"] = scheduled_at_utc.isoformat()
        readiness["scheduled_at_text"] = format_campaign_schedule_datetime(scheduled_at_utc)

        show_seconds = int(readiness.get("show_seconds") or 0)
        if show_seconds > 0:
            expected_delete_at = scheduled_at_utc + timedelta(seconds=show_seconds)
            readiness["expected_delete_at_text"] = format_campaign_schedule_datetime(expected_delete_at)
        else:
            readiness["expected_delete_at_text"] = "—"

        return readiness

    def build_scheduled_launch_policy_state(
        self,
        *,
        rule_id: int,
        scheduled_at_utc: datetime,
        expected_schedule: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scheduled_at_text = format_campaign_schedule_datetime(scheduled_at_utc)
        preview = parse_campaign_schedule_preview((expected_schedule or {}).get("preview_json"))
        if expected_schedule is not None and expected_schedule.get("preview_json") is not None and preview is None:
            base_readiness = {
                "can_launch": False,
                "snapshot_error": "Сохранённые параметры расписания повреждены. Проверьте расписание.",
            }
        elif preview is not None and "launch_snapshot" in preview:
            base_readiness = self.campaign_runtime.build_campaign_snapshot_readiness(
                rule_id=rule_id, expected_schedule=expected_schedule,
            )
        else:
            base_readiness = self.campaign_runtime.build_campaign_launch_readiness(
                rule_id=rule_id,
                include_active_placement_block=False,
            )

        if not base_readiness.get("can_launch"):
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_POLICY | rule_id=%s | action=%s | clean_channel_enabled=%s | active_placements=%s | delete_problem=%s",
                rule_id,
                "base_block",
                True,
                0,
                0,
            )
            return {
                "ok": True,
                "rule_id": int(rule_id),
                "launch_mode": "scheduled",
                "scheduled_at": scheduled_at_utc.isoformat(),
                "scheduled_at_text": scheduled_at_text,
                "base_readiness": base_readiness,
                "clean_channel_settings": None,
                "clean_channel_enabled": True,
                "clean_channel_policy": None,
                "state": "base_block",
                "action": "base_block",
                "can_schedule": False,
                "can_launch_if_due_now": False,
                "requires_confirmation": False,
                "will_wait_if_busy": False,
                "will_launch_over_active": False,
                "blocking_text": "Кампания не готова к планированию",
                "warning_text": None,
                "active_placements_total": 0,
                "delete_problem_total": 0,
                "placements": [],
            }

        settings = self.repo.get_rule_repost_campaign_clean_channel_settings(rule_id) or {
            "ok": False,
            "rule_id": rule_id,
            "enabled": True,
        }
        enabled = True if not settings.get("ok") else bool(settings.get("enabled", True))

        placement_service = RepostCampaignPlacementService(self.repo, logger=self.logger)
        try:
            policy = placement_service.build_launch_policy_preview(
                rule_id=rule_id,
                clean_channel_enabled=enabled,
                launch_mode="scheduled",
                basic_only=True,
            )
        except Exception as exc:
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_POLICY_FAILED | rule_id=%s | error=%s",
                rule_id,
                exc,
            )
            policy = {
                "ok": False,
                "rule_id": int(rule_id),
                "launch_mode": "scheduled",
                "clean_channel_enabled": enabled,
                "state": "unknown",
                "action": "block",
                "error_text": "Не удалось проверить активные размещения",
                "active_placements_total": 0,
                "delete_problem_total": 0,
                "placements": [],
            }

        if not policy.get("ok"):
            error_text = policy.get("error_text") or "Не удалось проверить активные размещения"
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_POLICY_FAILED | rule_id=%s | error=%s",
                rule_id,
                error_text,
            )
            return {
                "ok": False,
                "rule_id": int(rule_id),
                "launch_mode": "scheduled",
                "scheduled_at": scheduled_at_utc.isoformat(),
                "scheduled_at_text": scheduled_at_text,
                "base_readiness": base_readiness,
                "clean_channel_settings": settings,
                "clean_channel_enabled": enabled,
                "clean_channel_policy": policy,
                "state": "unknown",
                "action": "policy_error",
                "can_schedule": False,
                "can_launch_if_due_now": False,
                "requires_confirmation": False,
                "will_wait_if_busy": False,
                "will_launch_over_active": False,
                "blocking_text": "Не удалось проверить активные размещения",
                "warning_text": None,
                "active_placements_total": 0,
                "delete_problem_total": 0,
                "placements": [],
            }

        policy_action = str(policy.get("action") or "block")
        state = str(policy.get("state") or "unknown")
        active_placements_total = int(policy.get("active_placements_total") or 0)
        delete_problem_total = int(policy.get("delete_problem_total") or 0)
        placements = policy.get("placements") or []
        blocking_text = None
        warning_text = None

        blockers = base_readiness.get("destination_blockers") or []
        if enabled and blockers:
            action = "schedule_with_clean_channel_wait"
            can_launch_if_due_now = False
            requires_confirmation = False
            will_wait_if_busy = True
            will_launch_over_active = False
            warning_text = campaign_destination_blocker_text(blockers[0])
        elif policy_action == "allow":
            action = "allow"
            can_launch_if_due_now = True
            requires_confirmation = False
            will_wait_if_busy = False
            will_launch_over_active = False
        elif enabled and policy_action == "block":
            action = "schedule_with_clean_channel_wait"
            can_launch_if_due_now = False
            requires_confirmation = False
            will_wait_if_busy = True
            will_launch_over_active = False
            warning_text = "Если к моменту запуска в канале будет активная реклама, ViMi подождёт и не опубликует новый рекламный пост поверх неё."
        elif (not enabled) and policy_action == "allow_with_warning":
            action = "schedule_with_overlap_warning"
            can_launch_if_due_now = True
            requires_confirmation = True
            will_wait_if_busy = False
            will_launch_over_active = True
            warning_text = "Чистый канал выключен. Если к моменту запуска в канале уже будет активная реклама, новая реклама может быть опубликована поверх старой."
        else:
            action = "policy_error"
            can_launch_if_due_now = False
            requires_confirmation = False
            will_wait_if_busy = False
            will_launch_over_active = False
            blocking_text = "Не удалось проверить активные размещения"

        ok = action != "policy_error"
        can_schedule = action in {"allow", "schedule_with_clean_channel_wait", "schedule_with_overlap_warning"}
        if not ok:
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_POLICY_FAILED | rule_id=%s | error=%s",
                rule_id,
                f"unexpected policy action: {policy_action}",
            )
        else:
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_POLICY | rule_id=%s | action=%s | clean_channel_enabled=%s | active_placements=%s | delete_problem=%s",
                rule_id,
                action,
                enabled,
                active_placements_total,
                delete_problem_total,
            )

        return {
            "ok": ok,
            "rule_id": int(rule_id),
            "launch_mode": "scheduled",
            "scheduled_at": scheduled_at_utc.isoformat(),
            "scheduled_at_text": scheduled_at_text,
            "base_readiness": base_readiness,
            "clean_channel_settings": settings,
            "clean_channel_enabled": enabled,
            "clean_channel_policy": policy,
            "state": state,
            "action": action,
            "can_schedule": can_schedule,
            "can_launch_if_due_now": can_launch_if_due_now,
            "requires_confirmation": requires_confirmation,
            "will_wait_if_busy": will_wait_if_busy,
            "will_launch_over_active": will_launch_over_active,
            "blocking_text": blocking_text,
            "warning_text": warning_text,
            "active_placements_total": active_placements_total if ok else 0,
            "delete_problem_total": delete_problem_total if ok else 0,
            "placements": placements if ok else [],
        }

    def build_confirmable_schedule_policy(self, *, rule_id: int, scheduled_at_utc: datetime) -> dict:
        policy = self.build_scheduled_launch_policy_state(rule_id=rule_id, scheduled_at_utc=scheduled_at_utc)
        if not policy.get("can_schedule"):
            return policy
        readiness = policy["base_readiness"]
        # A mutable @username cannot authorize a future publication. Explain
        # the existing numeric-peer requirement before rendering confirmation.
        peer_ids = [readiness.get("main_target_id"), *(
            t.get("target_id") for t in readiness.get("ready_extra_targets") or []
        )]
        try:
            if not all(int(peer) != 0 for peer in peer_ids):
                raise ValueError("zero peer")
        except (TypeError, ValueError):
            policy.update(ok=False, can_schedule=False, action="policy_error",
                          blocking_text="Для расписания нужны числовые ID получателей, а не @username. Выберите канал или группу заново по числовому ID.")
            return policy
        post = self.repo.get_saved_post(int(readiness["saved_post_id"]))
        rule = self.repo.get_rule(rule_id)
        if post and rule:
            top_time = normalize_repost_campaign_top_time_settings(
                enabled=bool(getattr(rule,"repost_campaign_top_time_enabled",False)),
                seconds=int(getattr(rule,"repost_campaign_top_time_seconds",0) or 0))
            try:
                policy["confirmation_digest"] = schedule_confirmation_digest(
                    rule_id=rule_id, scheduled_at_utc=scheduled_at_utc, saved_post=post,
                    readiness=readiness, top_time=top_time)
            except (KeyError, TypeError, ValueError):
                pass
        if not policy.get("confirmation_digest"):
            policy.update(ok=False, can_schedule=False, action="policy_error",
                          blocking_text="Не удалось подтвердить параметры рекламного поста и получателей")
        return policy

    def schedule_campaign_launch(
        self,
        *,
        rule_id: int,
        scheduled_at_utc: datetime,
        created_by: int | None = None,
        scheduled_policy: dict[str, Any] | None = None,
        expected_confirmation: str | None = None,
    ) -> RepostCampaignActionResult:
        policy_blocked = False
        if scheduled_policy is None:
            readiness = self.build_schedule_readiness(rule_id=rule_id, scheduled_at_utc=scheduled_at_utc)
            if not readiness.get("can_launch"):
                return RepostCampaignActionResult(
                    ok=False,
                    action="schedule_campaign_launch",
                    rule_id=rule_id,
                    error_text="Кампания не готова к запуску",
                    extra={"launch_readiness": readiness},
                )
        else:
            policy_action = scheduled_policy.get("action")
            can_schedule = scheduled_policy.get("can_schedule") is True
            readiness = scheduled_policy.get("base_readiness") or self.build_schedule_readiness(rule_id=rule_id, scheduled_at_utc=scheduled_at_utc)
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_CREATE_POLICY | rule_id=%s | action=%s | can_schedule=%s",
                rule_id,
                policy_action,
                can_schedule,
            )
            policy_blocked = scheduled_policy.get("ok") is False or not can_schedule

        if not readiness.get("expected_delete_at_text"):
            show_seconds = int(readiness.get("show_seconds") or 0)
            if show_seconds > 0:
                expected_delete_at = scheduled_at_utc + timedelta(seconds=show_seconds)
                readiness = {
                    **readiness,
                    "expected_delete_at_text": format_campaign_schedule_datetime(expected_delete_at),
                }
            else:
                readiness = {**readiness, "expected_delete_at_text": "—"}

        if scheduled_policy is not None and policy_blocked:
            return RepostCampaignActionResult(
                ok=False,
                action="schedule_campaign_launch",
                rule_id=rule_id,
                error_text=scheduled_policy.get("blocking_text") or "Кампания не готова к запуску",
                extra={"launch_readiness": readiness, "scheduled_policy": scheduled_policy},
            )

        rule = self.repo.get_rule(rule_id)
        top_time_snapshot = normalize_repost_campaign_top_time_settings(
            enabled=bool(getattr(rule, "repost_campaign_top_time_enabled", False)),
            seconds=int(getattr(rule, "repost_campaign_top_time_seconds", 0) or 0),
        )
        preview = {**readiness, "scheduled_policy": scheduled_policy} if scheduled_policy is not None else dict(readiness)
        preview["top_time_snapshot"] = top_time_snapshot
        saved_post = self.repo.get_saved_post(int(readiness.get("saved_post_id")))
        if not saved_post:
            return RepostCampaignActionResult(ok=False, action="schedule_campaign_launch", rule_id=rule_id,
                                              error_text="Рекламный пост не найден")
        preview["main_target_id"] = readiness.get("main_target_id") or getattr(rule, "target_id", None)
        preview["main_target_thread_id"] = readiness.get("main_target_thread_id", getattr(rule, "target_thread_id", None))
        preview["ready_extra_targets"] = readiness.get("ready_extra_targets") or []
        preview["content_sha256"] = campaign_content_fingerprint(saved_post)
        content = saved_post.get("content_json") or saved_post.get("content") or {}
        targets = [
            {"target_kind": "main", "target_id": preview["main_target_id"],
             "target_thread_id": preview["main_target_thread_id"],
             "target_title": getattr(rule, "target_title", None)},
            *[{"target_kind": "extra", "target_id": t.get("target_id"),
               "target_thread_id": t.get("target_thread_id"), "target_title": t.get("title")}
              for t in readiness.get("ready_extra_targets") or []],
        ]
        # Freeze peer IDs, not mutable usernames. Telegram selections normally
        # already store numeric IDs; an unresolved alias cannot be authorized
        # for future publication safely.
        try:
            for target in targets:
                peer_id = int(target["target_id"])
                if not peer_id:
                    raise ValueError("zero peer")
                target["target_id"] = str(peer_id)
        except (TypeError, ValueError):
            return RepostCampaignActionResult(
                ok=False, action="schedule_campaign_launch", rule_id=rule_id,
                error_text="Для расписания нужны точные ID получателей. Проверьте каналы и группы.",
            )
        preview["main_target_id"] = targets[0]["target_id"]
        preview["ready_extra_targets"] = [
            {**original, "target_id": canonical["target_id"], "target_thread_id": canonical["target_thread_id"]}
            for original, canonical in zip(preview["ready_extra_targets"], targets[1:], strict=True)
        ]
        preview["launch_snapshot"] = {"version": 1, "content": content, "targets": targets}
        if expected_confirmation is not None and expected_confirmation != schedule_confirmation_digest(
                rule_id=rule_id, scheduled_at_utc=scheduled_at_utc, saved_post=saved_post,
                readiness=preview, top_time=top_time_snapshot):
            return RepostCampaignActionResult(ok=False, action="schedule_campaign_launch", rule_id=rule_id,
                error_text="Параметры рекламы изменились. Проверьте новый предпросмотр.",
                extra={"confirmation_changed": True})
        scheduled_launch_id = self.repo.create_campaign_scheduled_launch(
            rule_id=rule_id,
            saved_post_id=int(readiness.get("saved_post_id")),
            show_seconds=int(readiness.get("show_seconds") or 0),
            scheduled_at=scheduled_at_utc.isoformat(),
            timezone_offset_minutes=CAMPAIGN_SCHEDULE_TIMEZONE_OFFSET_MINUTES,
            timezone_label=CAMPAIGN_SCHEDULE_TIMEZONE_LABEL,
            created_by=created_by,
            preview=preview,
            top_time_enabled_snapshot=bool(top_time_snapshot["enabled"]),
            top_time_seconds_snapshot=int(top_time_snapshot["seconds"]),
        )
        if not scheduled_launch_id:
            return RepostCampaignActionResult(
                ok=False, action="schedule_campaign_launch", rule_id=rule_id,
                error_text="Не удалось сохранить расписание. Если этот слот уже занят другим снимком, отмените прежнее расписание и создайте новое.",
            )
        extra = {
            "scheduled_launch_id": scheduled_launch_id,
            "scheduled_at": scheduled_at_utc.isoformat(),
            "scheduled_at_text": format_campaign_schedule_datetime(scheduled_at_utc),
            "expected_delete_at_text": readiness.get("expected_delete_at_text"),
        }
        if scheduled_policy is not None:
            extra["scheduled_policy"] = scheduled_policy
        return RepostCampaignActionResult(
            ok=bool(scheduled_launch_id),
            action="schedule_campaign_launch",
            rule_id=rule_id,
            saved_post_id=int(readiness.get("saved_post_id")),
            extra=extra,
        )

    def cancel_scheduled_launch(self, *, scheduled_launch_id: int, cancelled_by: int | None = None) -> RepostCampaignActionResult:
        row = self.repo.get_campaign_scheduled_launch(scheduled_launch_id)
        if not row:
            return RepostCampaignActionResult(ok=False, action="cancel_scheduled_launch", rule_id=0, error_text="Запланированный запуск не найден")
        if row.get("status") not in {"scheduled", "waiting_clean_channel"}:
            return RepostCampaignActionResult(ok=False, action="cancel_scheduled_launch", rule_id=int(row.get("rule_id") or 0), error_text="Запуск уже нельзя отменить")

        ok = self.repo.cancel_campaign_scheduled_launch(scheduled_launch_id, cancelled_by=cancelled_by)
        return RepostCampaignActionResult(ok=ok, action="cancel_scheduled_launch", rule_id=int(row.get("rule_id") or 0))

    async def _retry_policy_check(self, row, owner):
        # Use the existing durable pre-launch retry slot without creating a run.
        reason = "Временная ошибка проверки кампании"
        if _campaign_schedule_clean_channel_attempt_count(row) >= CAMPAIGN_SCHEDULE_POLICY_MAX_ATTEMPTS:
            await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                int(row["id"]), owner=owner, error_text=reason+"; исчерпаны повторные попытки")
            return
        await run_db(self.repo.mark_campaign_scheduled_launch_waiting_clean_channel,
            int(row["id"]), owner=owner, next_retry_at=_campaign_schedule_clean_channel_next_retry_at().isoformat(),
            reason=reason, policy_snapshot={"source": "policy_retry"})

    async def process_due_scheduled_launches(self, *, worker_id: str, limit: int = 5, stop_event: asyncio.Event | None = None) -> dict:
        reset_result = await run_db(self.repo.reset_stuck_campaign_scheduled_launches, stuck_seconds=CAMPAIGN_SCHEDULE_STUCK_SECONDS)
        if isinstance(reset_result, dict) and reset_result.get("needs_review"):
            self.logger.warning(
                "CAMPAIGN_SCHEDULE_NEEDS_REVIEW | reason=stale_processing_with_campaign_run | count=%s",
                reset_result.get("needs_review"),
            )
        if stop_event is not None and stop_event.is_set():
            return {"claimed": 0}
        claimed_count = 0
        for _ in range(max(0, int(limit))):
            if stop_event is not None and stop_event.is_set():
                break
            claim_worker = f"{worker_id}:{uuid4().hex}"
            claimed = await run_db(self.repo.claim_due_campaign_scheduled_launches,
                now_iso=campaign_schedule_now_utc().isoformat(), worker_id=claim_worker, limit=1)
            if not claimed:
                break
            row = claimed[0]
            claimed_count += 1
            rule_id = int(row["rule_id"])
            scheduled_launch_id = int(row["id"])
            created_by = row.get("created_by")
            owner = {"id": scheduled_launch_id, "worker_id": claim_worker,
                     "locked_at": row.get("locked_at"), "ttl_seconds": CAMPAIGN_SCHEDULE_STUCK_SECONDS}
            scheduled_at_utc = _coerce_schedule_datetime_utc(row.get("scheduled_at"))
            try:
                if row.get("campaign_run_id"):
                    # Already approved and reserved; resume validates the durable plan and owner.
                    policy_state = {"ok":True,"action":"allow","can_schedule":True,"can_launch_if_due_now":True}
                else:
                    policy_state = await run_db(self.build_scheduled_launch_policy_state,
                        rule_id=rule_id, scheduled_at_utc=scheduled_at_utc, expected_schedule=row)
            except Exception:
                self.logger.exception("CAMPAIGN_SCHEDULE_POLICY_FAILED | id=%s", scheduled_launch_id)
                await self._retry_policy_check(row, owner)
                continue
            action = str(policy_state.get("action") or "")
            self.logger.info(
                "REPOST_CAMPAIGN_SCHEDULE_DUE_POLICY | scheduled_launch_id=%s | rule_id=%s | action=%s | can_schedule=%s | can_launch_if_due_now=%s",
                scheduled_launch_id,
                rule_id,
                action,
                policy_state.get("can_schedule"),
                policy_state.get("can_launch_if_due_now"),
            )

            if policy_state.get("ok") is False or action == "policy_error":
                await self._retry_policy_check(row, owner)
                self.logger.warning(
                    "REPOST_CAMPAIGN_SCHEDULE_NEEDS_REVIEW | scheduled_launch_id=%s | rule_id=%s | reason=clean_channel_policy_error",
                    scheduled_launch_id,
                    rule_id,
                )
                continue

            if action == "base_block" and (policy_state.get("base_readiness") or {}).get("snapshot_error"):
                await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                    scheduled_launch_id, owner=owner,
                    error_text=policy_state["base_readiness"]["snapshot_error"],
                )
                continue
            if action == "base_block" or policy_state.get("can_schedule") is not True:
                await run_db(self.repo.mark_campaign_scheduled_launch_failed,
                    scheduled_launch_id, owner=owner,
                    error_text="Кампания не готова к запуску в момент старта",
                )
                self.logger.warning(
                    "REPOST_CAMPAIGN_SCHEDULE_FAILED_AT_START | scheduled_launch_id=%s | rule_id=%s | action=%s",
                    scheduled_launch_id,
                    rule_id,
                    action,
                )
                continue

            if action == "schedule_with_clean_channel_wait":
                attempt_count = _campaign_schedule_clean_channel_attempt_count(row)
                if attempt_count >= CAMPAIGN_SCHEDULE_CLEAN_CHANNEL_MAX_ATTEMPTS:
                    await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                        scheduled_launch_id, owner=owner,
                        error_text="Запуск слишком долго ждёт чистый канал",
                        campaign_run_id=None,
                    )
                    self.logger.warning(
                        "REPOST_CAMPAIGN_SCHEDULE_NEEDS_REVIEW | scheduled_launch_id=%s | rule_id=%s | reason=clean_channel_wait_limit",
                        scheduled_launch_id,
                        rule_id,
                    )
                    continue

                next_retry_at = _campaign_schedule_clean_channel_next_retry_at()
                await run_db(self.repo.mark_campaign_scheduled_launch_waiting_clean_channel,
                    scheduled_launch_id, owner=owner,
                    next_retry_at=next_retry_at.isoformat(),
                    reason=_campaign_schedule_clean_channel_wait_reason(policy_state),
                    policy_snapshot=policy_state,
                )
                self.logger.info(
                    "REPOST_CAMPAIGN_SCHEDULE_WAITING_CLEAN_CHANNEL | scheduled_launch_id=%s | rule_id=%s | next_retry_at=%s | attempt=%s",
                    scheduled_launch_id,
                    rule_id,
                    next_retry_at.isoformat(),
                    attempt_count + 1,
                )
                continue

            if action not in {"allow", "schedule_with_overlap_warning"}:
                await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                    scheduled_launch_id, owner=owner,
                    error_text="Неизвестное состояние проверки Чистого канала",
                    campaign_run_id=None,
                )
                self.logger.warning(
                    "REPOST_CAMPAIGN_SCHEDULE_NEEDS_REVIEW | scheduled_launch_id=%s | rule_id=%s | reason=unknown_clean_channel_action",
                    scheduled_launch_id,
                    rule_id,
                )
                continue

            top_time_snapshot = {
                "enabled": bool(row.get("top_time_enabled_snapshot") or False),
                "seconds": int(row.get("top_time_seconds_snapshot") or 0),
            }
            captured_run_id: int | None = int(row["campaign_run_id"]) if row.get("campaign_run_id") else None

            def _remember_campaign_run(campaign_run_id: int) -> None:
                nonlocal captured_run_id
                captured_run_id = int(campaign_run_id)
                if not self.repo.set_campaign_scheduled_launch_campaign_run_id(
                    scheduled_launch_id,
                    int(campaign_run_id), owner=owner,
                ):
                    raise RuntimeError("Не удалось привязать запуск к расписанию")

            try:
                result = await self.campaign_runtime.launch_campaign_now(
                    rule_id=rule_id,
                    admin_id=created_by,
                    run_type="scheduled",
                    on_campaign_run_created=_remember_campaign_run,
                    ignore_active_placement_block=(action == "schedule_with_overlap_warning"),
                    top_time_snapshot=top_time_snapshot,
                    expected_schedule=row,
                    launch_owner=owner,
                    **({"resume_run_id":captured_run_id} if captured_run_id is not None else {}),
                )
            except Exception as exc:
                current = await run_db(self.repo.get_campaign_scheduled_launch, scheduled_launch_id) or {}
                if current.get("locked_by") and current["locked_by"] != claim_worker:
                    continue
                run_id = int(captured_run_id or current.get("campaign_run_id") or 0)
                if run_id:
                    await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                        scheduled_launch_id, owner=owner,
                        error_text=str(exc) or "Запуск прерван после создания campaign_run",
                        campaign_run_id=run_id,
                    )
                    self.logger.warning(
                        "CAMPAIGN_SCHEDULE_NEEDS_REVIEW | scheduled_launch_id=%s | campaign_run_id=%s | reason=stale_processing_with_campaign_run",
                        scheduled_launch_id,
                        run_id,
                    )
                else:
                    await run_db(self.repo.mark_campaign_scheduled_launch_failed,
                        scheduled_launch_id, owner=owner,
                        error_text=str(exc) or "Ошибка запуска",
                    )
                continue

            if result and (result.extra or {}).get("owner_lost"):
                self.logger.warning("CAMPAIGN_SCHEDULE_OWNER_LOST | scheduled_launch_id=%s", scheduled_launch_id)
                continue
            run_id = int(((result.extra or {}) if result else {}).get("campaign_run_id") or captured_run_id or 0)
            if result and result.ok and run_id and (result.extra or {}).get("final_status") != "partial":
                await run_db(self.repo.mark_campaign_scheduled_launch_launched, scheduled_launch_id, owner=owner, campaign_run_id=run_id)
            elif result and (result.extra or {}).get("scheduled_snapshot_changed") and not run_id:
                await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                    scheduled_launch_id, owner=owner, error_text=result.error_text or "Параметры кампании изменились")
            elif result and _is_scheduled_launch_blocked_by_clean_channel_result(result) and not run_id:
                if _campaign_schedule_clean_channel_attempt_count(row) >= CAMPAIGN_SCHEDULE_CLEAN_CHANNEL_MAX_ATTEMPTS:
                    await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                        scheduled_launch_id, owner=owner, error_text=result.error_text or "Запуск слишком долго ждёт чистый канал")
                    continue
                next_retry_at = _campaign_schedule_clean_channel_next_retry_at()
                await run_db(self.repo.mark_campaign_scheduled_launch_waiting_clean_channel,
                    scheduled_launch_id, owner=owner,
                    next_retry_at=next_retry_at.isoformat(),
                    reason=result.error_text or "Чистый канал занят активной рекламой",
                    policy_snapshot={
                        "source": "launch_campaign_now",
                        "error_text": result.error_text,
                        "extra": result.extra,
                    },
                )
                self.logger.info(
                    "REPOST_CAMPAIGN_SCHEDULE_WAITING_CLEAN_CHANNEL_AFTER_LAUNCH_GUARD | scheduled_launch_id=%s | rule_id=%s | next_retry_at=%s | error=%s",
                    scheduled_launch_id,
                    rule_id,
                    next_retry_at.isoformat(),
                    result.error_text,
                )
            elif run_id:
                await run_db(self.repo.mark_campaign_scheduled_launch_needs_review,
                    scheduled_launch_id, owner=owner,
                    error_text=(result.error_text if result else None) or "Запуск прерван после создания campaign_run",
                    campaign_run_id=run_id,
                )
                self.logger.warning(
                    "CAMPAIGN_SCHEDULE_NEEDS_REVIEW | scheduled_launch_id=%s | campaign_run_id=%s | reason=launch_failed_with_campaign_run",
                    scheduled_launch_id,
                    run_id,
                )
            else:
                await run_db(self.repo.mark_campaign_scheduled_launch_failed, scheduled_launch_id, owner=owner, error_text=result.error_text if result else "Ошибка запуска")

        return {"claimed": claimed_count}


async def run_repost_campaign_scheduled_launch_loop(
    *,
    runtime: RepostCampaignScheduleService,
    stop_event: asyncio.Event | None = None,
    interval_seconds: int = CAMPAIGN_SCHEDULE_LOOP_INTERVAL_SECONDS,
    worker_id: str | None = None,
):
    logger = runtime.logger
    resolved_worker_id = worker_id or f"{os.uname().nodename}:{os.getpid()}"
    logger.info("REPOST_CAMPAIGN_SCHEDULE_LOOP_STARTED | worker_id=%s", resolved_worker_id)

    while not (stop_event and stop_event.is_set()):
        try:
            await runtime.process_due_scheduled_launches(worker_id=resolved_worker_id, stop_event=stop_event)
        except Exception:
            logger.exception("REPOST_CAMPAIGN_SCHEDULE_LOOP_FAILED | worker_id=%s", resolved_worker_id)
        if stop_event is None:
            await asyncio.sleep(interval_seconds)
        else:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=max(0.01, interval_seconds))
            except asyncio.TimeoutError:
                pass
