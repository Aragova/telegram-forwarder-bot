"""Concurrency regression tests for Codex findings in worker PR #505."""
import asyncio
from threading import Event
from types import SimpleNamespace

import pytest

import app.worker_runtime as runtime


def test_successful_own_sql_commit_must_not_cancel_post_finalize_cleanup():
    """DB CAS completes in thread, heartbeat sees status done, SQL thread returns later."""
    class Repo:
        def __init__(self):
            self.status = "processing"
            self.started = Event()
            self.release = Event()

        def heartbeat_job_processing(self, job_id, owner):
            return self.status == "processing"

        def finalize_owned_job(self, job_id, owner, action, *args):
            assert action == "complete"
            self.status = "done"
            self.started.set()
            assert self.release.wait(2), "Test stalled while waiting for CAS response"
            return True

    async def check():
        repo = Repo()
        finishing = Event()
        actions = []

        async def process():
            assert await runtime._finish_owned_job(
                repo, "complete", 919, "w:919", finalization_started=finishing,
            )
            actions.extend(["cleanup", "usage"])

        task = asyncio.create_task(process())
        monitor = asyncio.create_task(runtime._heartbeat_active_job(
            repo, 919, "w:919", "video_send", task,
            interval_seconds=0.01, finalization_started=finishing,
        ))
        try:
            assert await asyncio.to_thread(repo.started.wait, 1)
            await asyncio.wait_for(monitor, timeout=1)
            assert not task.done(), "Handler should still await DB thread"
        finally:
            repo.release.set()
        await asyncio.wait_for(task, timeout=2)
        assert actions == ["cleanup", "usage"]
        assert finishing.is_set()

    asyncio.run(check())


def test_rejected_cas_must_abort_old_worker_before_restart_download_cleanup(monkeypatch):
    """Lost lease cannot delete media while another invocation may be using it."""
    class Repo:
        def mark_job_processing(self, job_id, owner):
            return True

        def heartbeat_job_processing(self, job_id, owner):
            return True

        def finalize_owned_job(self, job_id, owner, action, *args):
            return False

    class Sender:
        async def execute_video_process_from_job(self, **kwargs):
            return {"ok": False, "restart_download": True, "invalid_file_attempts": 1}

    class Limits:
        def __init__(self, *args):
            pass

        def can_execute_admitted_job(self, tenant_id):
            return True, None

        def can_process_video(self, tenant_id):
            return True, None

    calls = []
    monkeypatch.setattr(runtime, "LimitService", Limits)
    monkeypatch.setattr(runtime, "SubscriptionService", lambda repo: object())
    monkeypatch.setattr(runtime, "UsageService", lambda repo: object())
    monkeypatch.setattr(runtime, "_can_start_job", lambda *args: (True, None))
    monkeypatch.setattr(runtime, "enqueue_video_download", lambda *args, **kwargs: calls.append("enqueue"))
    monkeypatch.setattr(runtime, "cleanup_video_artifacts", lambda *args, **kwargs: calls.append("cleanup"))

    async def check():
        return await runtime._process_job(
            Repo(), Sender(), "old:owner", "heavy",
            {"id": 919, "job_type": "video_process",
             "payload_json": {"rule_id": 12, "delivery_id": 1445723}, "attempts": 0},
            policy=runtime.WorkerResourcePolicy(), state=runtime._InFlightState(),
        )

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(check())
    assert "cleanup" not in calls


def test_rejected_terminal_cas_does_not_retry_or_continue():
    class Repo:
        def finalize_owned_job(self, job_id, owner, action, *args):
            return False

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(runtime._finish_owned_job(
            Repo(), "complete", 4, "lost", finalization_started=Event(),
        ))


def test_setup_failure_releases_slot_and_heartbeat(monkeypatch):
    class Repo:
        def __init__(self):
            self.actions = []

        def mark_job_processing(self, job_id, owner):
            return True

        def finalize_owned_job(self, job_id, owner, action, *args):
            self.actions.append(action)
            return True

        def get_delivery(self, delivery_id):
            return {"status": "processing"}

    class Limits:
        def __init__(self, *args):
            pass

        def can_execute_admitted_job(self, tenant_id):
            return True, None

        def can_process_video(self, tenant_id):
            return True, None

    def fail_scope(*args):
        raise RuntimeError("scope setup failed")

    async def check():
        monitor_tasks = []

        async def monitor(*args, **kwargs):
            monitor_tasks.append(asyncio.current_task())
            await asyncio.Event().wait()

        monkeypatch.setattr(runtime, "LimitService", Limits)
        monkeypatch.setattr(runtime, "SubscriptionService", lambda repo: object())
        monkeypatch.setattr(runtime, "UsageService", lambda repo: object())
        monkeypatch.setattr(runtime, "enter_delivery_job", fail_scope)
        monkeypatch.setattr(runtime, "_heartbeat_active_job", monitor)
        repo = Repo()
        state = runtime._InFlightState()
        assert await runtime._process_job(
            repo, object(), "w:setup", "heavy",
            {"id": 919, "job_type": "video_download",
             "payload_json": {"rule_id": 12, "delivery_id": 1445723}, "attempts": 0},
            policy=runtime.WorkerResourcePolicy(), state=state,
        )
        assert repo.actions == ["retry"]
        assert state.heavy_active == 0
        assert state.heavy_download_active == 0
        assert len(monitor_tasks) == 1
        assert monitor_tasks[0].done()

    asyncio.run(check())


def test_terminal_cleanup_persistence_recovery_never_downloads_again(monkeypatch):
    from app.parallel_video_download import VideoDownloadCleanupFailed

    class Repo:
        def __init__(self):
            self.actions = []
            self.persist_calls = 0

        def mark_job_processing(self, job_id, owner):
            return True

        def finalize_video_download_cleanup_failure(self, **kwargs):
            self.persist_calls += 1
            if self.persist_calls == 1:
                raise ConnectionError("database unavailable")
            return True

        def finalize_owned_job(self, job_id, owner, action, *args):
            self.actions.append((action, args))
            if action == "defer_video_cleanup":
                job["payload_json"]["terminal_video_cleanup_error"] = args[0]
            return True

        def get_delivery(self, delivery_id):
            return {"status": "processing"}

    class Limits:
        def __init__(self, *args):
            pass

        def can_execute_admitted_job(self, tenant_id):
            return True, None

        def can_process_video(self, tenant_id):
            return True, None

    class Sender:
        def __init__(self):
            self.downloads = 0

        async def execute_video_download_from_job(self, **kwargs):
            self.downloads += 1
            raise VideoDownloadCleanupFailed("cleanup failed")

    async def no_receipt(*args, **kwargs):
        return None

    monkeypatch.setattr(runtime, "LimitService", Limits)
    monkeypatch.setattr(runtime, "SubscriptionService", lambda repo: object())
    monkeypatch.setattr(runtime, "UsageService", lambda repo: object())
    monkeypatch.setattr(runtime, "existing_publication_key_for_job", no_receipt)
    job = {"id": 919, "job_type": "video_download", "attempts": 0,
           "payload_json": {"rule_id": 12, "delivery_id": 42, "message_id": 1,
                            "source_channel": "-1001", "target_id": "-1002"}}
    repo = Repo()
    sender = Sender()

    async def check():
        for owner in ("first", "recovery"):
            assert await runtime._process_job(
                repo, sender, owner, "heavy", job,
                policy=runtime.WorkerResourcePolicy(), state=runtime._InFlightState(),
            )

    asyncio.run(check())
    assert sender.downloads == 1
    assert repo.persist_calls == 2
    assert repo.actions == [("defer_video_cleanup", ("cleanup failed", 30)),
                            ("fail", ("cleanup failed",))]


def test_terminal_download_cleanup_defers_if_publication_appears_during_finalize(monkeypatch):
    class Repo:
        def __init__(self):
            self.actions = []
            self.receipt = False

        def finalize_video_download_cleanup_failure(self, **kwargs):
            self.receipt = True
            return False

        def get_delivery(self, delivery_id):
            return {"status": "processing"}

        def finalize_owned_job(self, job_id, owner, action, *args):
            self.actions.append(action)
            return True

    repo = Repo()

    async def lookup(repo, job_type, payload, tenant_id):
        assert job_type == "video_send"
        return "receipt" if repo.receipt else None

    monkeypatch.setattr(runtime, "existing_publication_key_for_job", lookup)
    asyncio.run(runtime._settle_terminal_video_cleanup(
        repo, job_id=1, worker_id="owner", job_type="video_download",
        payload={"delivery_id": 42, "rule_id": 12, "message_id": 1,
                 "source_channel": "-1001", "target_id": "-1002"},
        tenant_id=1, error_text="cleanup failed", finalization_started=Event(),
    ))
    assert repo.actions == ["defer_video_cleanup"]


@pytest.mark.parametrize("attempts,terminal", [(0, False), (2, True)])
def test_download_failure_settles_only_after_last_attempt(monkeypatch, attempts, terminal):
    class Repo:
        def __init__(self):
            self.actions = []
        def mark_job_processing(self, job_id, owner):
            return True
        def get_delivery(self, delivery_id):
            return {"status": "processing"}
        def finalize_video_download_cleanup_failure(self, **kwargs):
            self.actions.append("settle")
            return True
        def finalize_owned_job(self, job_id, owner, action, *args):
            self.actions.append(action)
            return True

    class Limits:
        def __init__(self, *args):
            pass
        def can_execute_admitted_job(self, tenant_id):
            return True, None
        def can_process_video(self, tenant_id):
            return True, None

    class Sender:
        async def execute_video_download_from_job(self, **kwargs):
            return {"ok": False, "retryable": True, "download_failed": True,
                    "error_text": "Не удалось скачать видео"}

    async def no_receipt(*args, **kwargs):
        return None

    monkeypatch.setattr(runtime, "LimitService", Limits)
    monkeypatch.setattr(runtime, "SubscriptionService", lambda repo: object())
    monkeypatch.setattr(runtime, "UsageService", lambda repo: object())
    monkeypatch.setattr(runtime, "existing_publication_key_for_job", no_receipt)
    repo = Repo()
    job = {"id": 919, "job_type": "video_download", "attempts": attempts, "max_attempts": 3,
           "payload_json": {"rule_id": 12, "delivery_id": 42, "message_id": 1,
                            "source_channel": "-1001", "target_id": "-1002"}}
    assert asyncio.run(runtime._process_job(
        repo, Sender(), "owner", "heavy", job, policy=runtime.WorkerResourcePolicy(),
        state=runtime._InFlightState(),
    ))
    assert repo.actions == (["settle", "fail"] if terminal else ["retry"])
