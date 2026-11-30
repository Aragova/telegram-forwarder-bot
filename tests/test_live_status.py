from datetime import datetime, timezone
from html import escape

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
    assert "<tg-button-row" in v.rich_html
    callbacks = {b.callback_data for line in v.keyboard.inline_keyboard for b in line}
    assert "rule_card:214" in callbacks
    assert "dashboard_resume" in callbacks
    assert "dashboard_stop" not in callbacks
    for b in v.footer.inline_keyboard:
        assert all(x.callback_data in callbacks for x in b)


def test_completed_and_notification_views_are_russian_and_safe():
    r = row(state="completed", summary=summary())
    assert "10 из 10" in completed_view(snapshot(r), 0).text
    event = dict(id=1, rule_id=214, kind="errors", created_at=datetime.now(timezone.utc),
                 payload=dict(source="<A>&", target="B", source_thread=12, target_thread=None,
                              total=10, completed=9, faulty=1))
    view = notification_view(event)
    assert escape("<A>&") in view.text
    assert "Не отправлено: <b>1</b>" in view.text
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
