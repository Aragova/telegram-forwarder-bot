from datetime import datetime, timezone
from html import escape, unescape
import re

from app.live_status_repository import completion_candidate, completion_kind, preserve_open_baseline, rule_state
from app.live_status_ui import completed_view, home_view, notification_view, settings_view


def row(**overrides):
    return dict(id=214, mode="repost", is_active=True, rescan_owner_token=None,
                rescan_operation=None, next_run_at="2026-11-30T15:15:00+00:00",
                last_sent_at="2026-11-30T14:00:00+00:00", created_date="2026-01-01",
                source_id="-1001", target_id="-1002", source_title="<A>&",
                target_title="B", source_thread_id=12, target_thread_id=None,
                active_job=False, stage=None, has_pending=False, has_processing=False,
                faulty_count=0, uncertain=False, advertising_pause=False) | overrides


def summary(**overrides):
    return dict(total=10, completed=10, pending=0, processing=0, faulty=0) | overrides


def snapshot(*rows):
    return dict(rules=list(rows), counts={}, events=[], roles=[],
                read_at=datetime.now(timezone.utc))


def test_completion_requires_nonempty_confirmed_drained_queue():
    assert rule_state(row(), summary()) == "completed"
    assert rule_state(row(), summary(total=0, completed=0)) == "empty"
    assert rule_state(row(is_active=False), summary()) == "paused"
    assert rule_state(row(rescan_owner_token="scan"), summary()) == "rescan"
    assert rule_state(row(rescan_operation={"phase": "retry"}), summary()) == "rescan"
    assert rule_state(row(active_job=True), summary()) == "processing"
    assert rule_state(row(has_pending=True), summary(completed=9, pending=1)) == "waiting"
    assert rule_state(row(uncertain=True), summary()) == "uncertain"
    assert rule_state(row(faulty_count=1), summary(completed=9, faulty=1)) == "errors"


def test_old_terminal_queue_is_not_notified_on_deploy():
    started = datetime(2026, 11, 30, 15, tzinfo=timezone.utc)
    assert not completion_candidate(row(), None, started)
    old = {"last_sent_at": row()["last_sent_at"], "faulty_count": 0, "logical_faulty_count": 0}
    assert not completion_candidate(row(), old, started)
    assert completion_candidate(row(last_sent_at="2026-11-30T15:01:00+00:00"), old, started)
    assert completion_candidate(row(faulty_count=1), old, started)
    assert not completion_candidate(row(faulty_count=1, uncertain=True), old, started)
    assert not completion_candidate(row(faulty_count=1, active_job=True), old, started)
    assert not completion_candidate(row(faulty_count=1, rescan_owner_token="scan"), old, started)


def test_rich_and_classic_callbacks_match_and_escape_routes():
    r = row(has_pending=True, state="waiting", summary=summary(completed=7, pending=3))
    v = home_view(snapshot(r), running=False, forwarding_active=True)
    assert escape("<A>&") in v.rich_html
    assert "тема 12" in v.rich_html
    assert "<tg-button-row" not in v.rich_html
    assert "<p>&#160;</p>" in v.rich_html
    assert "№214" in v.rich_html
    callbacks = {b.callback_data for line in v.keyboard.inline_keyboard for b in line}
    assert "rule_card:214" in callbacks
    assert "dashboard_resume" in callbacks
    assert "dashboard_stop" not in callbacks
    rich_callbacks = [unescape(value) for value in re.findall(r'<tg-button\b[^>]*\bdata="([^"]+)"', v.rich_html)]
    footer_callbacks = [button.callback_data for line in v.footer.inline_keyboard for button in line]
    classic_callbacks = [button.callback_data for line in v.keyboard.inline_keyboard for button in line]
    assert rich_callbacks + footer_callbacks == classic_callbacks


def test_completed_and_notification_views_are_russian_and_safe():
    r = row(state="completed", summary=summary())
    assert "10 из 10" in completed_view(snapshot(r), 0).text
    event = dict(id=1, rule_id=214, kind="errors", created_at=datetime.now(timezone.utc),
                 payload=dict(source="<A>&", target="B", source_thread=12, target_thread=None,
                              total=10, completed=9, faulty=1))
    view = notification_view(event)
    assert escape("<A>&") in view.text
    assert "С ошибками: <b>1</b>" in view.text
    assert "failed_after_send" not in view.text
    assert "dashboard_notify:success:0" in settings_view(dict(success_enabled=True, errors_enabled=False)).rich_html


def test_health_allows_small_clock_skew_but_not_stale_heartbeat():
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    s = snapshot()
    s["roles"] = [{"role": role, "last_seen_at": now + timedelta(seconds=2)}
                  for role in ("bot", "scheduler", "worker")]
    assert "Все сервисы на связи" in home_view(s, running=False, forwarding_active=True).text
    s["roles"][0]["last_seen_at"] = now - timedelta(seconds=60)
    assert "Проверьте состояние сервисов" in home_view(s, running=False, forwarding_active=True).text
    s["roles"][0]["last_seen_at"] = now + timedelta(minutes=5)
    assert "Проверьте состояние сервисов" in home_view(s, running=False, forwarding_active=True).text


def test_dashboard_callback_lock_is_shared_by_message():
    import asyncio
    from app.ui_navigation import callback_locks

    async def scenario():
        lock = callback_locks.get(1, 2)
        assert lock is callback_locks.get(1, 2)
        async with lock:
            assert callback_locks.get(1, 2).locked()
            assert not callback_locks.get(1, 3).locked()

    asyncio.run(scenario())


def test_classic_buttons_fall_back_when_style_is_unsupported(monkeypatch):
    from aiogram.types import InlineKeyboardButton
    from app import user_ui
    from app.live_status_ui import View

    def legacy_button(**kwargs):
        if "style" in kwargs:
            raise TypeError("style unsupported")
        return InlineKeyboardButton(**kwargs)

    monkeypatch.setattr(user_ui, "InlineKeyboardButton", legacy_button)
    v = View()
    v.buttons(("Правило", "rule_card:214", "primary"))
    assert v.keyboard.inline_keyboard[0][0].callback_data == "rule_card:214"
    assert 'style="primary"' in v.rich_html


def test_video_completion_ignores_nonvideo_physical_rows_and_faults():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    old = {"last_sent_at": "2026-11-30T13:30:00+00:00",
           "faulty_count": 0, "logical_faulty_count": 0}
    mixed = row(mode="video", has_pending=True, faulty_count=1)
    assert completion_candidate(mixed, old, started)
    assert rule_state(mixed, summary()) == "completed"
    assert completion_kind(mixed, summary(), old, started) == "success"
    assert completion_kind(mixed, summary(completed=9, pending=1), old, started) is None
    assert completion_kind(mixed, summary(completed=9, processing=1), old, started) is None
    assert rule_state(row(mode="video", has_pending=True), summary(total=0, completed=0)) == "empty"
    # After recording completion, an irrelevant physical failure is not a
    # new logical failure and must not trigger the same success again.
    old["last_sent_at"] = mixed["last_sent_at"]
    assert completion_candidate(mixed, old, started)
    assert completion_kind(mixed, summary(), old, started) is None
    assert completion_kind(mixed, summary(completed=9, faulty=1), old, started) == "errors"
    old["logical_faulty_count"] = 1
    assert completion_kind(mixed, summary(completed=9, faulty=1), old, started) is None


def test_first_observation_preserves_new_completion_evidence_but_not_historical():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    recent = row(active_job=True, created_date="2026-11-30T13:30:00+00:00")
    assert preserve_open_baseline(recent, None, started)
    assert not completion_candidate(recent, None, started)
    assert completion_candidate(recent | {"active_job": False}, None, started)
    fault = recent | {"last_sent_at": None, "faulty_count": 1}
    assert preserve_open_baseline(fault, None, started)
    assert completion_candidate(fault | {"active_job": False}, None, started)
    historical = fault | {"created_date": "2026-01-01"}
    assert not preserve_open_baseline(historical, None, started)
    assert not completion_candidate(historical | {"active_job": False}, None, started)


def test_notification_failure_classifies_definitive_rejection():
    from app.live_status_repository import notification_failure_status

    for reason in ("forbidden", "chat_not_found", "telegram_bad_request_unknown", "message_id_invalid"):
        assert notification_failure_status(reason) == "failed"
    for reason in ("unexpected_error", "timeout", None):
        assert notification_failure_status(reason) == "uncertain"


def test_live_post_does_not_repeat_backlog_completion_or_old_error():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    old = {"last_sent_at": "2026-11-30T13:30:00+00:00",
           "faulty_count": 0, "logical_faulty_count": 0,
           "logical_total": 10, "logical_completed": 10}
    assert completion_kind(row(), summary(total=11, completed=11), old, started) is None
    assert completion_kind(row(), summary(total=12, completed=12), old, started) == "success"
    assert completion_kind(row(), summary(), old, started) == "success"  # replay
    old["logical_faulty_count"] = 1
    assert completion_kind(row(faulty_count=1), summary(total=11, completed=10, faulty=1), old, started) is None
    assert completion_kind(row(faulty_count=2), summary(total=12, completed=10, faulty=2), old, started) == "errors"


def test_count_neutral_fault_replacement_is_a_candidate():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    r = row(mode="video", faulty_count=1, fault_signature="video")
    old = {"last_sent_at": r["last_sent_at"], "faulty_count": 1,
           "fault_signature": "photo", "logical_faulty_count": 0}
    assert completion_candidate(r, old, started)
    assert completion_kind(r, summary(completed=9, faulty=1), old, started) == "errors"


def test_dashboard_refresh_staggers_expiry_and_prioritizes_dirty_rules():
    from datetime import timedelta
    from app.live_status_repository import _summary_plan, _summary_key, DASHBOARD_REFRESH_SECONDS

    now = datetime.now(timezone.utc)
    rows = [row(id=i, fault_signature="a") for i in range(40)]
    cache, selected, pending = _summary_plan(None, rows, now, 16)
    assert not cache and selected == list(range(16)) and pending == 24
    cache = {i: {"key": _summary_key(rows[i]), "at": now, "summary": summary()}
             for i in range(40)}
    previous = {"summary_cache": cache}
    changed = rows.copy()
    changed[39] = changed[39] | {"fault_signature": "b"}
    assert _summary_plan(previous, changed, now + timedelta(seconds=30), 16)[1:] == ([39], 0)
    old_at = now - timedelta(seconds=DASHBOARD_REFRESH_SECONDS)
    cache[3] = cache[3] | {"at": old_at}
    assert _summary_plan(previous, rows, now, 16)[1:] == ([3], 0)
    _, selected, pending = _summary_plan(previous, rows, now + timedelta(seconds=DASHBOARD_REFRESH_SECONDS), 16)
    assert len(selected) == 16 and pending == 24 and selected[0] == 3
    assert _summary_plan(previous, rows[:-1], now, 16)[0].keys() == set(range(39))


def test_dashboard_errors_match_uncleared_count_and_unknown_totals_are_explicit():
    r = row(state="waiting", summary=summary(faulty=8, pending=2))
    s = snapshot(r) | {"uncleared_faulty": 0}
    v = home_view(s, running=True, forwarding_active=True)
    assert "Ошибки доставки: <b>0</b>" in v.text
    assert "Посты с ошибками" not in v.text
    assert any(btn.text == "⚠️ Ошибки · 0" for line in v.footer.inline_keyboard for btn in line)
    partial = s | {"summary_missing": 1, "refresh_pending": 1}
    v = home_view(partial, running=True, forwarding_active=True)
    assert "Осталось отправить: <b>уточняется</b>" in v.text
    assert v.refresh_delay == 5
    assert rule_state(row(), None) == "checking"


def test_notification_loop_wakes_on_stop_and_does_not_admit_new_claim():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == "live_status_notification_loop")

    async def scenario(stop_during_observe):
        stop = asyncio.Event()
        observed = asyncio.Event()
        repo = SimpleNamespace(observe_completions=object(), claim_notification=object())

        async def run_db(fn, *args):
            if fn is repo.observe_completions:
                observed.set()
                if stop_during_observe:
                    stop.set()
            return None

        db_call = AsyncMock(side_effect=run_db)
        ns = {"asyncio": asyncio, "runtime_ownership": SimpleNamespace(can_poll=True),
              "run_db": db_call, "live_status_repo": repo, "db": object(), "logger": Mock()}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "bot.py", "exec"), ns)
        task = asyncio.create_task(ns["live_status_notification_loop"](stop))
        observation = asyncio.create_task(observed.wait())
        try:
            done, _ = await asyncio.wait((task, observation), timeout=1, return_when=asyncio.FIRST_COMPLETED)
            if task in done:
                task.result()
            assert observed.is_set(), "Live status observation did not start"
            stop.set()
            await asyncio.wait_for(task, timeout=1)
            assert db_call.await_count == (1 if stop_during_observe else 2)
        finally:
            for pending in (task, observation):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(task, observation, return_exceptions=True)

    asyncio.run(scenario(True))
    asyncio.run(scenario(False))


def test_new_logical_fault_is_reported_even_if_another_recovers():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    r = row(mode="video", faulty_count=1, fault_signature="changed")
    old = {"last_sent_at": r["last_sent_at"], "faulty_count": 1,
           "fault_signature": "old", "logical_faulty_count": 1,
           "logical_fault_keys": ["video::1"]}
    assert completion_candidate(r, old, started)
    assert completion_kind(r, summary(completed=9, faulty=1, fault_keys=["video::2"]), old, started) == "errors"
    assert completion_kind(r, summary(completed=9, faulty=1, fault_keys=["video::1"]), old, started) is None
    old["logical_fault_keys"] = ["video::1", "video::2"]
    assert completion_kind(r, summary(completed=9, faulty=1, fault_keys=["video::2"]), old, started) is None


def test_legacy_admin_alert_preserves_attempt_cooldown_for_rejected_and_unknown_sends():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from typing import Any
    from unittest.mock import AsyncMock, Mock

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == "notify_admin_once")

    async def scenario(reason, fallback=False):
        state = {"last_notified_at": None, "is_muted": 0}
        def mark(key):
            state["last_notified_at"] = datetime.now(timezone.utc).isoformat()

        async def run_db(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        mark_attempt = Mock(side_effect=mark)
        send = AsyncMock(return_value=SimpleNamespace(ok=reason is None, reason=reason))
        legacy = AsyncMock(return_value=None)
        ns = {"datetime": datetime, "timezone": timezone, "Any": Any,
              "db": SimpleNamespace(register_problem=lambda **kw: state, mark_problem_notified=mark_attempt),
              "run_db": run_db, "settings": SimpleNamespace(admin_id=1),
              "ui_policy": None if fallback else SimpleNamespace(send_message=send),
              "send_message_safe": legacy, "logger": Mock()}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "bot.py", "exec"), ns)
        for _ in range(2):
            await ns["notify_admin_once"]("role_down", "Сервис не отвечает")
        retry = reason in {"retry_after", "chat_retry_after_active"} and not fallback
        assert mark_attempt.call_count == (0 if retry else 1)
        assert (legacy if fallback else send).await_count == (2 if retry else 1)

    for reason in (None, "forbidden", "chat_not_found", "unexpected_error",
                   "retry_after", "chat_retry_after_active"):
        asyncio.run(scenario(reason))
    asyncio.run(scenario(None, fallback=True))


def test_completion_never_compares_logical_counts_across_modes():
    started = datetime(2026, 11, 30, 13, tzinfo=timezone.utc)
    old = {"mode":"repost","last_sent_at":None,"faulty_count":0,
           "logical_faulty_count":0,"logical_total":1,"logical_completed":1}
    r = row(mode="video")
    assert not completion_candidate(r, old, started)
    assert completion_kind(r, summary(total=3,completed=3), old, started) is None


def test_all_delivery_job_types_have_live_status_stage_labels():
    from app.delivery_job_fence import DELIVERY_JOB_TYPES
    from app.live_status_ui import STAGES

    assert DELIVERY_JOB_TYPES <= STAGES.keys()


def test_dashboard_worker_recovers_after_transient_refresh_failure():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == "dashboard_worker")

    async def scenario():
        tasks = {}
        lock = asyncio.Lock()
        view = AsyncMock(side_effect=[OSError("temporary database failure"), object()])
        edit = AsyncMock(return_value="gone")
        logger = Mock()
        runtime = SimpleNamespace(current_task=asyncio.current_task,
                                  sleep=AsyncMock(), CancelledError=asyncio.CancelledError)
        ns = {"asyncio": runtime, "Message": object, "dashboard_tasks": tasks,
              "callback_locks": SimpleNamespace(get=lambda *args: lock),
              "_dashboard_view": view, "_edit_live_status": edit,
              "edit_result_status": lambda result: result, "logger": logger}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "bot.py", "exec"), ns)
        message = SimpleNamespace(chat=SimpleNamespace(id=1), message_id=2)
        task = asyncio.create_task(ns["dashboard_worker"](1, message))
        tasks[1] = task
        await asyncio.wait_for(task, timeout=1)
        assert view.await_count == 2 and edit.await_count == 1
        assert logger.exception.call_count == 1
        assert tasks == {}

    asyncio.run(scenario())



def test_live_status_shutdown_cancels_stalled_send_and_records_uncertainty():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import Mock
    from app.runtime_utils import wait_for_db_task

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    nodes = [n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
             and n.name in {"_send_live_status_until_stop", "live_status_notification_loop"}]

    async def scenario():
        stop, started, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()
        repo = SimpleNamespace(observe_completions=object(), claim_notification=object(),
                               begin_notification=object(), finish_notification=object())
        finished = []

        async def run_db(fn, *args):
            if fn is repo.claim_notification:
                return {"id": 42, "claim_token": "claim-42"}
            if fn is repo.begin_notification:
                return True
            if fn is repo.finish_notification:
                assert cancelled.is_set()
                finished.append(args[-3:])

        async def deliver(event):
            started.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        ns = {"asyncio": asyncio, "runtime_ownership": SimpleNamespace(can_poll=True),
              "run_db": run_db, "live_status_repo": repo, "db": object(), "logger": Mock(),
              "wait_for_db_task": wait_for_db_task, "_deliver_live_status_notification": deliver}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "bot.py", "exec"), ns)
        task = asyncio.create_task(ns["live_status_notification_loop"](stop))
        await asyncio.wait_for(started.wait(), timeout=1)
        stop.set()
        await asyncio.wait_for(task, timeout=1)
        assert finished == [(42, "claim-42", "uncertain")]

    asyncio.run(scenario())


def test_dashboard_rich_fallback_is_scoped_to_automatic_view():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == "_edit_live_status")

    async def scenario():
        rich = AsyncMock(return_value=False)
        classic = AsyncMock(side_effect=["retry", "updated", "updated", "updated"])
        ns = {"_rich_live_status_enabled": lambda: True, "try_edit_rich_catalog": rich,
              "edit_message_text_safe_result": classic, "edit_result_status": lambda result: result,
              "bot": object(), "logger": Mock(), "invalidate_rule_rich_edit_cache": Mock(),
              "ui_policy": None}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "bot.py", "exec"), ns)
        edit = ns["_edit_live_status"]
        view = SimpleNamespace(rich_html="<p>rich</p>", text="plain", footer=None, keyboard=None)
        state = {}
        await edit(object(), view, rich_state=state)
        assert not state
        await edit(object(), view, rich_state=state)
        assert state["classic"]
        await edit(object(), view, rich_state=state)
        assert rich.await_count == 2
        await edit(object(), view)
        assert rich.await_count == 3 and classic.await_count == 4

    asyncio.run(scenario())


def test_dashboard_callbacks_require_private_admin_chat():
    import asyncio
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    tree = ast.parse((Path(__file__).resolve().parents[1] / "bot.py").read_text(encoding="utf-8"))
    node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name == "_is_private_dashboard_callback")
    handlers = [n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name in {"handle_dashboard_refresh", "handle_dashboard_stop",
                               "handle_dashboard_resume", "handle_dashboard_section", "handle_dashboard_back"}]
    assert len(handlers) == 5
    assert all(any(isinstance(child, ast.Name) and child.id == node.name
                   for child in ast.walk(handler.body[0])) for handler in handlers)

    async def scenario():
        admin = AsyncMock(return_value=True)
        answer = AsyncMock()
        ns = {"is_admin_callback": admin, "answer_callback_safe_once": answer}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "bot.py", "exec"), ns)
        authorize = ns[node.name]
        assert not await authorize(SimpleNamespace(message=SimpleNamespace(chat=SimpleNamespace(type="group"))))
        assert not await authorize(SimpleNamespace(message=None))
        private = SimpleNamespace(message=SimpleNamespace(chat=SimpleNamespace(type="private")))
        assert await authorize(private)
        admin.return_value = False
        assert not await authorize(private)
        assert answer.await_count == 2

    asyncio.run(scenario())



def test_completed_view_can_continue_bounded_loading_without_leaving_section():
    pending = snapshot() | {"summary_missing": 40, "refresh_pending": 40}
    view = completed_view(pending, 0)
    assert "Данные уточняются" in view.text
    assert any(b.text == "🔄 Обновить список" and b.callback_data == "dashboard_done:0"
               for line in view.footer.inline_keyboard for b in line)
    complete = snapshot(row(state="completed", summary=summary()))
    view = completed_view(complete, 0)
    assert "10 из 10" in view.text
    assert all(b.text != "🔄 Обновить список"
               for line in view.footer.inline_keyboard for b in line)



def test_open_scan_key_roundtrips_timestamp_and_legacy_text():
    import json
    from datetime import timedelta
    from app.live_status_repository import _open_scan_key

    stamp = datetime(2026, 11, 30, 18, 55, 47, 123456, tzinfo=timezone.utc)
    r = row(last_sent_at=stamp, fault_signature="fault", open_signature="open")
    key = _open_scan_key(r)
    assert key == json.loads(json.dumps(key))
    assert key == _open_scan_key(r | {"last_sent_at": stamp.isoformat()})
    assert key == _open_scan_key(r | {"last_sent_at": stamp.astimezone(timezone(timedelta(hours=3)))})
    assert key == _open_scan_key(r | {"last_sent_at": stamp.replace(tzinfo=None)})
    assert key != _open_scan_key(r | {"last_sent_at": stamp + timedelta(microseconds=1)})
    assert _open_scan_key(r | {"last_sent_at": None})[1] is None
