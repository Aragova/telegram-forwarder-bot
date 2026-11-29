import asyncio
import json
import pytest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

from app.repost_campaign_runtime_service import RepostCampaignRuntimeService, build_telegram_message_url
from app.saved_post_renderer import SavedPostRenderResult


class _FakeRepo:
    def __init__(self, *, rule=None, saved_post=None, summary=None):
        self._rule = rule
        self._saved_post = saved_post
        self._summary = summary or {}
        self.create_campaign_run_calls = []
        self.update_campaign_run_status_calls = []
        self.create_campaign_run_message_calls = []
        self.mark_campaign_run_message_sending_calls = []
        self.mark_campaign_run_message_failed_before_send_calls = []
        self.mark_campaign_run_message_sent_calls = []
        self.mark_campaign_run_message_failed_calls = []
        self.next_run_id = 101
        self.next_run_message_id = 1001
        self.next_run_message_ids = None
        self._runs = []
        self._run = None
        self._messages = []
        self._message = None
        self._targets = []
        self._due_delete_rows = []
        self.claim_due_campaign_run_messages_for_delete_calls = []
        self.mark_campaign_run_message_deleted_calls = []
        self.mark_campaign_run_message_delete_failed_calls = []
        self.reset_stuck_campaign_delete_processing_calls = []
        self.mark_campaign_run_message_views_processing_calls = []
        self.mark_campaign_run_message_views_collected_calls = []
        self.mark_campaign_run_message_views_unavailable_calls = []
        self.mark_campaign_run_message_views_failed_calls = []
        self.set_target_active_calls = []
        self.remove_target_calls = []
        self.update_target_check_calls = []
        self.update_target_check_result = True
        self.set_target_active_result = True
        self.create_campaign_top_time_pause_calls = []
        self.create_campaign_top_time_pause_result = 501
        self.create_campaign_top_time_pause_raises = None

    def get_rule(self, rule_id):
        return self._rule

    def get_saved_post(self, saved_post_id):
        return self._saved_post

    def get_rule_repost_campaign_summary(self, rule_id):
        return self._summary

    def get_rule_repost_campaign_clean_channel_settings(self, rule_id):
        return {"ok": True, "rule_id": rule_id, "enabled": True}

    def list_active_campaign_placements_for_rule(self, rule_id, *, limit=20, basic_only=True):
        return []

    def get_active_campaign_placements_summary_for_rule(self, rule_id, *, basic_only=True):
        return {
            "placements_total": 0,
            "active_total": 0,
            "delete_problem_total": 0,
            "mixed_total": 0,
            "delete_pending_total": 0,
            "delete_processing_total": 0,
            "delete_failed_total": 0,
        }

    def list_basic_campaign_destination_blockers(self, **kwargs):
        return []

    def reserve_basic_campaign_run(self, *, targets, require_clean_channel, launch_owner=None, **kwargs):
        self.last_reservation_requires_clean = require_clean_channel
        run_id = self.create_campaign_run(status="sending", targets_total=len(targets), **kwargs)
        if run_id is None:
            return {}
        ids = [self.create_campaign_run_message(run_id=run_id, rule_id=kwargs["rule_id"],
                   saved_post_id=kwargs["saved_post_id"], show_seconds=kwargs["show_seconds"], **t)
               for t in targets]
        return {"run_id": run_id, "message_ids": ids}

    def create_campaign_run(self, **kwargs):
        self.create_campaign_run_calls.append(kwargs)
        return self.next_run_id

    def update_campaign_run_status(self, run_id, **kwargs):
        self.update_campaign_run_status_calls.append((run_id, kwargs))
        return True

    def create_campaign_run_message(self, **kwargs):
        self.create_campaign_run_message_calls.append(kwargs)
        if isinstance(self.next_run_message_ids, list):
            if not self.next_run_message_ids:
                return None
            return self.next_run_message_ids.pop(0)
        return self.next_run_message_id

    def mark_campaign_run_message_failed_before_send(self, message_id, *, error_text):
        self.mark_campaign_run_message_failed_before_send_calls.append((message_id, {"error_text": error_text}))
        return True

    def mark_campaign_run_message_sending(self, message_id, **kwargs):
        self.mark_campaign_run_message_sending_calls.append((message_id, kwargs))
        return True

    def mark_campaign_run_message_sent(self, message_id, **kwargs):
        self.mark_campaign_run_message_sent_calls.append((message_id, kwargs))
        return True

    def mark_campaign_run_message_failed(self, message_id, **kwargs):
        self.mark_campaign_run_message_failed_calls.append((message_id, kwargs))
        return True

    def create_campaign_top_time_pause(self, **kwargs):
        self.create_campaign_top_time_pause_calls.append(kwargs)
        if self.create_campaign_top_time_pause_raises is not None:
            raise self.create_campaign_top_time_pause_raises
        return self.create_campaign_top_time_pause_result

    def list_campaign_runs_for_rule(self, rule_id, limit=10):
        return self._runs[:limit]

    def get_campaign_run(self, run_id):
        return self._run

    def list_campaign_analytics_snapshot(self, rule_id, *, limit=500):
        runs = [r for r in self._runs if not (r.get("report_json") or {}).get("preview_only")][:limit]
        return runs, {int(r["id"]): [m for m in self.list_campaign_run_messages(int(r["id"]))
                                      if m.get("run_id", r["id"]) == r["id"]]
                      for r in runs if r.get("id")}

    def list_campaign_run_messages(self, run_id):
        return self._messages
    def get_campaign_run_message(self, message_id):
        for row in self._messages:
            if int(row.get("id") or 0) == int(message_id):
                return row
        return self._message

    def list_rule_repost_campaign_targets(self, rule_id, active_only=True):
        return list(self._targets)

    def claim_due_campaign_run_messages_for_delete(self, *, limit=50):
        self.claim_due_campaign_run_messages_for_delete_calls.append(limit)
        return list(self._due_delete_rows)

    def mark_campaign_run_message_deleted(self, message_id, *, expected_sent=True):
        self.mark_campaign_run_message_deleted_calls.append(message_id)
        for row in self._messages:
            if int(row.get("id") or 0) == int(message_id):
                row["delete_status"] = "deleted"
                break
        if self._message and int(self._message.get("id") or 0) == int(message_id):
            self._message["delete_status"] = "deleted"
        return True

    def mark_campaign_run_message_delete_failed(self, message_id, *, error_text):
        self.mark_campaign_run_message_delete_failed_calls.append((message_id, error_text))
        return True

    def reset_stuck_campaign_delete_processing(self, *, stuck_seconds=300):
        self.reset_stuck_campaign_delete_processing_calls.append(stuck_seconds)
        return 0
    def mark_campaign_run_message_views_processing(self, message_id):
        self.mark_campaign_run_message_views_processing_calls.append(message_id)
        return True
    def mark_campaign_run_message_views_collected(self, message_id, *, views_count, collected_at):
        self.mark_campaign_run_message_views_collected_calls.append((message_id, views_count, collected_at))
        return True
    def mark_campaign_run_message_views_unavailable(self, message_id, *, error_text, collected_at):
        self.mark_campaign_run_message_views_unavailable_calls.append((message_id, error_text, collected_at))
        return True
    def mark_campaign_run_message_views_failed(self, message_id, *, error_text, next_retry_at):
        self.mark_campaign_run_message_views_failed_calls.append((message_id, error_text, next_retry_at))
        return True

    def set_rule_repost_campaign_target_active(self, target_row_id, is_active):
        self.set_target_active_calls.append((target_row_id, is_active))
        return self.set_target_active_result

    def remove_rule_repost_campaign_target(self, target_row_id):
        self.remove_target_calls.append(target_row_id)
        return True

    def update_rule_repost_campaign_target_check_result(self, row_id, *, title=None, last_check_error=None, **kwargs):
        self.update_target_check_calls.append((row_id, title, last_check_error, kwargs))
        return self.update_target_check_result


class _FakeRenderer:
    def __init__(self, result):
        self.result = result
        self.calls = []

    async def send(self, **kwargs):
        self.calls.append(kwargs)
        if isinstance(self.result, list):
            return self.result[len(self.calls) - 1]
        return self.result


class _FakeDeleter:
    def __init__(self, *, result=None):
        self.delete_messages_calls = []
        self.delete_message_calls = []
        self.result = result if result is not None else SimpleNamespace(ok=True, error_text=None, to_dict=lambda: {"ok": True})

    async def delete_messages(self, **kwargs):
        self.delete_messages_calls.append(kwargs)
        return self.result

    async def delete_message(self, **kwargs):
        self.delete_message_calls.append(kwargs)
        return self.result


class _FakeTelethonClient:
    def __init__(self, views_map=None, fail_ids=None, fail_entities=None):
        self.views_map = views_map or {}
        self.fail_ids = set(fail_ids or [])
        self.fail_entities = set(fail_entities or [])
        self.get_messages_calls = []
        self.get_entity_calls = []

    async def get_messages(self, *, entity, ids):
        self.get_messages_calls.append({"entity": entity, "ids": ids})
        if entity in self.fail_entities:
            raise ValueError(f'Cannot find any entity corresponding to "{entity}"')
        if ids in self.fail_ids:
            raise RuntimeError("boom")
        if ids not in self.views_map:
            return None
        value = self.views_map[ids]
        if hasattr(value, "views") or hasattr(value, "id"):
            return value
        if isinstance(value, dict):
            return SimpleNamespace(**value)
        return SimpleNamespace(id=ids, views=value)

    async def get_entity(self, entity):
        self.get_entity_calls.append(entity)
        if entity in self.fail_entities:
            raise ValueError(f'Cannot find any entity corresponding to "{entity}"')
        return entity


def test_preview_fail_no_rule():
    repo = _FakeRepo(rule=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = asyncio.run(runtime.preview_saved_post(rule_id=1, admin_chat_id=123))
    assert result.ok is False
    assert result.error_text == "Правило не найдено"


def test_test_send_fail_no_saved_post():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=None, target_id="-1001")
    repo = _FakeRepo(rule=rule)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=2))
    assert result.ok is False
    assert result.error_text == "Рекламный пост не выбран"


def test_test_send_success():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001")
    saved_post = {"content_json": {"kind": "photo", "media": {"file_id": "x"}}}
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=rule, saved_post=saved_post), renderer=renderer)
    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=3))
    assert result.ok is True
    assert result.message_id == 123
    assert result.method == "bot_api"
    assert result.target_id == "-1001"


def test_send_creates_run_and_message_on_success():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "photo"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=33, admin_id=777))

    assert len(repo.create_campaign_run_calls) == 1
    assert len(repo.create_campaign_run_message_calls) == 1
    assert len(repo.mark_campaign_run_message_sending_calls) == 1
    assert len(repo.mark_campaign_run_message_sent_calls) == 1
    assert repo.update_campaign_run_status_calls[-1][1]["status"] == "sent"
    assert result.extra["campaign_run_id"] == repo.next_run_id


def test_send_marks_run_failed_on_renderer_error():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "photo"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=False, method="telethon_builder", kind="photo", error_text="Telethon error"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=34))
    assert len(repo.mark_campaign_run_message_failed_calls) == 1
    assert repo.mark_campaign_run_message_failed_calls[0][1].get("delete_status") == "failed"
    assert repo.update_campaign_run_status_calls[-1][1]["status"] == "failed"
    assert result.ok is False
    assert result.extra["campaign_run_id"] == repo.next_run_id


def test_test_send_marks_failed_when_renderer_failed_with_ids():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "album"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=False, method="telethon_source_unverified", kind="album", message_id=1039, message_ids=[1039, 1040], error_text="verify failed", premium_required=True))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=300))
    assert result.ok is False
    assert len(repo.mark_campaign_run_message_sent_calls) == 0
    assert len(repo.mark_campaign_run_message_failed_calls) == 1
    failed_kwargs = repo.mark_campaign_run_message_failed_calls[0][1]
    assert failed_kwargs.get("delete_status") == "failed"
    assert failed_kwargs.get("delete_status") is not None
    assert "требуется ручная проверка" in failed_kwargs.get("delete_error_text")


def test_launch_unverified_method_marks_failed_without_null_delete_status():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", target_thread_id=None, target_title="Main", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "album"}}
    summary = {"can_launch": True, "ready_extra_targets": []}
    repo = _FakeRepo(rule=rule, saved_post=saved_post, summary=summary)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=False, method="telethon_source_unverified", kind="album", error_text="Не удалось восстановить ID альбома"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.launch_campaign_now(rule_id=999))

    assert result.ok is False
    assert len(repo.mark_campaign_run_message_failed_calls) == 1
    failed_kwargs = repo.mark_campaign_run_message_failed_calls[0][1]
    assert failed_kwargs["render_mode"] == "telethon_source_unverified"
    assert failed_kwargs["delete_status"] == "failed"
    assert failed_kwargs["delete_status"] is not None
    assert "требуется ручная проверка" in failed_kwargs["delete_error_text"]


def test_launch_dedup_targets_stops_on_failed_main_target():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", target_thread_id=None, target_title="Main", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "album"}}
    summary = {"can_launch": True, "ready_extra_targets": [{"target_id": "-1001", "target_thread_id": None, "title": "Dup"}, {"target_id": "-1002", "target_thread_id": None, "title": "Extra"}]}
    repo = _FakeRepo(rule=rule, saved_post=saved_post, summary=summary)
    renderer = _FakeRenderer([
        SavedPostRenderResult(ok=False, method="telethon_source_unverified", kind="album", message_id=1039, message_ids=[1039, 1040], error_text="verify failed"),
        SavedPostRenderResult(ok=True, method="bot_api", kind="photo", message_id=2001, message_ids=[2001]),
    ])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=999))
    assert result.ok is False
    assert len(renderer.calls) == 1
    assert len(repo.create_campaign_run_message_calls) == 1
    assert len(repo.mark_campaign_run_message_sent_calls) == 0


def test_launch_does_not_send_when_run_message_not_created():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", target_thread_id=None, target_title="Main", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "album"}}
    summary = {"can_launch": True}
    repo = _FakeRepo(rule=rule, saved_post=saved_post, summary=summary)
    repo.next_run_message_id = None
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", message_id=2001, message_ids=[2001]))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1001))
    assert result.ok is False
    assert len(repo.create_campaign_run_message_calls) == 1
    assert len(repo.mark_campaign_run_message_sent_calls) == 0
    assert len(renderer.calls) == 0


def test_send_does_not_render_if_run_creation_failed():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001", repost_campaign_show_seconds=300)
    saved_post = {"content_json": {"kind": "photo"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    repo.next_run_id = None
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=35))
    assert len(renderer.calls) == 0
    assert result.ok is False


def test_test_send_premium_failure_propagated():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001")
    saved_post = {"content_json": {"kind": "photo", "media": {"file_id": "x"}}}
    renderer = _FakeRenderer(
        SavedPostRenderResult(
            ok=False,
            method="telethon_builder",
            kind="photo",
            error_text="Telethon error",
            premium_required=True,
        )
    )
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=rule, saved_post=saved_post), renderer=renderer)
    result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=4))
    assert result.ok is False
    assert result.premium_required is True
    assert result.error_text == "Telethon error"


def test_preview_saved_post_in_main_target_uses_rule_target():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1002451047809")
    saved_post = {"id": 55, "content_json": {"kind": "photo"}}
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1002451047809", message_id=1025))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=rule, saved_post=saved_post), renderer=renderer)
    result = asyncio.run(runtime.preview_saved_post_in_main_target(rule_id=3, admin_chat_id=123))
    assert renderer.calls[0]["chat_id"] == "-1002451047809"
    assert result.ok is True
    assert result.extra["target_id"] == "-1002451047809"


def test_preview_saved_post_in_main_target_album_ids_and_url():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1002451047809")
    saved_post = {"id": 55, "content_json": {"kind": "album"}}
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="telethon_builder", kind="album", chat_id="-1002451047809", message_id=1025, message_ids=[1025, 1026, 1027]))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=rule, saved_post=saved_post), renderer=renderer)
    result = asyncio.run(runtime.preview_saved_post_in_main_target(rule_id=3, admin_chat_id=123))
    assert result.extra["message_ids"] == [1025, 1026, 1027]
    assert result.extra["preview_url"] == "https://t.me/c/2451047809/1025"


def test_build_telegram_message_url_private_channel():
    assert build_telegram_message_url(target_id="-1002451047809", message_id=1025) == "https://t.me/c/2451047809/1025"


def test_delete_preview_uses_delete_messages_for_album():
    deleter = _FakeDeleter(result=SimpleNamespace(ok=True, error_text=None, method="bot_api"))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost"), saved_post={}), renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_preview_messages(target_id="-1001", message_ids=[1, 2, 3], render_mode="telethon_builder"))
    assert result.ok is True
    assert len(deleter.delete_messages_calls) == 1
    assert deleter.delete_messages_calls[0]["message_ids"] == [1, 2, 3]


def test_delete_preview_single_message():
    deleter = _FakeDeleter(result=SimpleNamespace(ok=True, error_text=None, method="bot_api"))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost"), saved_post={}), renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_preview_messages(target_id="-1001", message_id=10, render_mode="bot_api"))
    assert result.ok is True
    assert len(deleter.delete_message_calls) == 1
    assert deleter.delete_message_calls[0]["message_id"] == 10


def test_delete_preview_returns_fail_when_deleter_result_not_ok():
    deleter = _FakeDeleter(result=SimpleNamespace(ok=False, error_text="no rights", to_dict=lambda: {"ok": False, "error_text": "no rights"}))
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost"), saved_post={}), renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_preview_messages(target_id="-1001", message_id=10, render_mode="bot_api"))
    assert result.ok is False
    assert result.error_text == "no rights"


def test_build_views_report_all_available():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3, "saved_post_id": 22, "show_seconds": 3600}
    repo._messages = [
        {"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 100, "target_kind": "main"},
        {"send_status": "sent", "target_id": "-1002", "target_title": "B", "sent_message_id": 200, "target_kind": "extra"},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({100: 120, 200: 80}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["ok"] is True and report["status"] == "ready"
    assert report["views_total"] == 200 and report["views_available"] == 2 and report["views_unavailable"] == 0


def test_build_views_report_normalizes_negative_channel_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002451047809", "target_title": "A", "sent_message_id": 1062}]
    telethon = _FakeTelethonClient({1062: 77})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["status"] == "ready"
    assert report["views_total"] > 0
    assert report["views_available"] == 1 and report["views_unavailable"] == 0
    assert telethon.get_messages_calls[0]["entity"] == -1002451047809


def test_build_views_report_album_counts_first_message_only():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_ids": [100, 101, 102, 103, 104]}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({100: 500}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["views_total"] == 500
    assert report["items"][0]["is_album"] is True and report["items"][0]["album_items"] == 5


def test_build_views_report_partial_unavailable():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [
        {"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 100},
        {"send_status": "sent", "target_id": "-1002", "target_title": "B", "sent_message_id": 200},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({100: 10}, fail_ids={200}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["status"] == "partial" and report["views_available"] == 1 and report["views_unavailable"] == 1
    assert len(report["problem_items"]) == 1


def test_build_views_report_after_deleted_unavailable():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 100, "delete_status": "deleted"}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["items"][0]["views_status"] == "unavailable"
    assert "Публикация уже удалена" in report["items"][0]["error_text"]


def test_build_views_report_entity_failure_uses_human_error():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002451047809", "target_title": "A", "sent_message_id": 1062}]
    telethon = _FakeTelethonClient({1062: 77}, fail_entities={-1002451047809})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["status"] in {"unavailable", "partial"}
    assert "Cannot find any entity" not in report["items"][0]["error_text"]
    assert "Telegram не вернул просмотры" in report["items"][0]["error_text"]


def test_build_views_report_no_telethon():
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost")), renderer=_FakeRenderer(None), telethon_client=None)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["ok"] is False
    assert "Сервис сбора просмотров" in report["error_text"]


def test_readiness_ready_status():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=11, repost_campaign_show_seconds=43200)
    repo = _FakeRepo(rule=rule, summary={"targets_active": 2, "targets_with_errors": 0})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.get_campaign_readiness(rule_id=5)
    assert result["ready"] is True
    assert result["status"] == "ready"
    assert "✅ выбран" in result["post_status_text"]
    assert "✅ 12 часов" in result["show_seconds_status_text"]


def test_readiness_warning_status():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=None, repost_campaign_show_seconds=0)
    repo = _FakeRepo(rule=rule, summary={"targets_active": 0, "targets_with_errors": 2})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.get_campaign_readiness(rule_id=6)
    assert result["ready"] is False
    assert result["status"] == "warning"
    assert "Рекламный пост не выбран" in result["warnings"]
    assert "Срок показа не задан" in result["warnings"]
    assert "Активных каналов кампании пока нет" in result["warnings"]
    assert "Есть каналы, которые требуют проверки: 2" in result["warnings"]


def test_get_campaign_history_no_rule():
    repo = _FakeRepo(rule=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    history = runtime.get_campaign_history(rule_id=11)
    assert history["ok"] is False
    assert history["error_text"] == "Правило не найдено"


def test_get_campaign_history_summary_counts():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._runs = [{"status": "sent"}, {"status": "failed"}, {"status": "partial"}, {"status": "sending"}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    history = runtime.get_campaign_history(rule_id=11)
    assert history["summary"]["total"] == 4
    assert history["summary"]["sent"] == 1
    assert history["summary"]["failed"] == 1
    assert history["summary"]["partial"] == 1
    assert history["summary"]["sending"] == 1


def test_get_campaign_run_details_wrong_rule():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 10, "rule_id": 2}
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    details = runtime.get_campaign_run_details(rule_id=1, run_id=10)
    assert details["ok"] is False
    assert details["error_text"] == "Запуск не относится к этому правилу"


def test_get_campaign_run_details_success():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 10, "rule_id": 1}
    repo._messages = [
        {"send_status": "sent", "delete_status": "pending"},
        {"send_status": "failed", "delete_status": "deleted"},
        {"send_status": "sending", "delete_status": "failed"},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    details = runtime.get_campaign_run_details(rule_id=1, run_id=10)
    assert details["ok"] is True
    assert details["summary"]["total"] == 3
    assert details["summary"]["sent"] == 1
    assert details["summary"]["failed"] == 1


def test_set_campaign_target_active_success():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A", "is_active": True}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.set_campaign_target_active(rule_id=3, target_row_id=1, is_active=False)
    assert result["ok"] is True
    assert result["target_row_id"] == 1
    assert result["is_active"] is False
    assert repo.set_target_active_calls[-1] == (1, False)


def test_set_campaign_target_active_repo_returns_false():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A", "is_active": True}]
    repo.set_target_active_result = False
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.set_campaign_target_active(rule_id=3, target_row_id=1, is_active=False)
    assert result["ok"] is False
    assert result["error_text"]


def test_set_campaign_target_active_not_found():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.set_campaign_target_active(rule_id=3, target_row_id=1, is_active=False)
    assert result["ok"] is False
    assert result["error_text"] == "Канал/группа не найдены в кампании"


def test_remove_campaign_target_success():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A", "is_active": True}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.remove_campaign_target(rule_id=3, target_row_id=1)
    assert result["ok"] is True
    assert result["target_row_id"] == 1
    assert repo.remove_target_calls == [1]


def test_remove_campaign_target_not_found():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.remove_campaign_target(rule_id=3, target_row_id=1)
    assert result["ok"] is False


def test_launch_main_only_success():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, admin_id=1))
    assert result.ok is True
    assert result.extra["targets_total"] == 1
    assert result.extra["targets_success"] == 1
    assert result.extra["final_status"] == "sent"
    assert repo.create_campaign_run_message_calls[0]["target_kind"] == "main"


def test_process_due_deletions_no_deleter():
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(), renderer=_FakeRenderer(None), deleter=None)
    result = asyncio.run(runtime.process_due_deletions())
    assert result["ok"] is False
    assert result["error_text"] == "Delete service недоступен"


def test_process_due_deletions_no_due_rows():
    repo = _FakeRepo()
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=None))
    async def _noop(**kwargs):  # pragma: no cover
        return None
    runtime.deleter.delete_message = _noop
    result = asyncio.run(runtime.process_due_deletions())
    assert result["claimed"] == 0
    assert result["deleted"] == 0
    assert result["failed"] == 0


def test_process_due_deletions_success():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 3, "target_id": "-1002741117827", "sent_message_id": 2466, "render_mode": "telethon_builder"}]
    async def _ok(**kwargs):
        return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok))
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_deleted_calls == [3]
    assert result["deleted"] == 1
    assert result["failed"] == 0
    assert result["views_collected"] == 0


def test_process_due_deletions_failed():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 4, "target_id": "-1002741117827", "sent_message_id": 2467, "render_mode": None}]
    async def _fail(**kwargs):
        return SimpleNamespace(ok=False, method="failed", error_text="no rights")
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_fail))
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_delete_failed_calls[0][0] == 4
    assert result["failed"] == 1


def test_manual_delete_success():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "sent", "target_id": "-1001", "sent_message_id": 777, "render_mode": "telethon_builder", "delete_status": "failed"}
    async def _ok(**kwargs):
        return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok))
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is True
    assert repo.mark_campaign_run_message_deleted_calls == [33]
    assert result.extra["campaign_run_message_id"] == 33


def test_manual_delete_already_deleted():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "sent", "target_id": "-1001", "sent_message_id": 777, "delete_status": "deleted"}
    deleter = SimpleNamespace(delete_message=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is True
    assert result.method == "already_deleted"
    assert result.extra["already_deleted"] is True


def test_manual_delete_send_status_not_sent():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "failed", "target_id": "-1001", "sent_message_id": 777, "delete_status": "failed"}
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=lambda **kwargs: None))
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is True
    assert result.method == "skipped_not_sent"
    assert repo.mark_campaign_run_message_deleted_calls == [33]


def test_manual_delete_failed():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "sent", "target_id": "-1001", "sent_message_id": 777, "delete_status": "failed"}
    async def _fail(**kwargs):
        return SimpleNamespace(ok=False, method="failed", error_text="no rights")
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_fail))
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is False
    assert result.error_text == "no rights"
    assert repo.mark_campaign_run_message_delete_failed_calls[0][0] == 33


def test_manual_delete_wrong_message_ownership():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 11, "rule_id": 3}
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=lambda **kwargs: None))
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is False
    assert result.error_text == "Публикация не относится к этому запуску"


def test_delete_campaign_run_now_retries_failed_and_deletes_processing_pending():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._messages = [
        {"id": 1, "run_id": 10, "rule_id": 3, "target_id": "-1001", "sent_message_id": 101, "send_status": "sent", "delete_status": "failed"},
        {"id": 2, "run_id": 10, "rule_id": 3, "target_id": "-1002", "sent_message_id": 102, "send_status": "sent", "delete_status": "pending"},
        {"id": 3, "run_id": 10, "rule_id": 3, "target_id": "-1003", "sent_message_id": 103, "send_status": "sent", "delete_status": "processing"},
        {"id": 4, "run_id": 10, "rule_id": 3, "target_id": "-1004", "sent_message_id": 104, "send_status": "sent", "delete_status": "deleted"},
    ]
    deleter = _FakeDeleter(result=SimpleNamespace(ok=True, method="bot_api", error_text=None))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_campaign_run_now(rule_id=3, run_id=10))
    assert result.ok is True
    assert repo.mark_campaign_run_message_deleted_calls == [1, 2, 3]
    assert result.extra["skipped"] == 1


def test_delete_campaign_run_now_skips_deleted_and_handles_delete_error():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._messages = [
        {"id": 11, "run_id": 10, "rule_id": 3, "target_id": "-1001", "sent_message_id": 201, "send_status": "sent", "delete_status": "deleted"},
        {"id": 12, "run_id": 10, "rule_id": 3, "target_id": "-1002", "sent_message_id": 202, "send_status": "sent", "delete_status": "failed"},
    ]
    deleter = _FakeDeleter(result=SimpleNamespace(ok=False, method="bot_api", error_text="boom"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_campaign_run_now(rule_id=3, run_id=10))
    assert result.ok is False
    assert repo.mark_campaign_run_message_deleted_calls == []
    assert repo.mark_campaign_run_message_delete_failed_calls[0][0] == 12
    assert repo.update_campaign_run_status_calls[-1] == (10, {"status": "partial", "error_text": "Не все публикации удалось удалить"})


def test_delete_campaign_run_now_closes_not_sent_messages_as_noop():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._messages = [
        {"id": 31, "run_id": 10, "rule_id": 3, "target_id": "-1001", "sent_message_id": 201, "send_status": "failed", "delete_status": "failed"},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=_FakeDeleter())
    result = asyncio.run(runtime.delete_campaign_run_now(rule_id=3, run_id=10))
    assert result.ok is True
    assert repo.mark_campaign_run_message_deleted_calls == [31]
    assert repo.update_campaign_run_status_calls[-1] == (10, {"status": "sent", "error_text": None})


def test_delete_campaign_run_now_calls_delete_campaign_run_message_now():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._messages = [
        {"id": 21, "delete_status": "pending"},
        {"id": 22, "delete_status": "processing"},
        {"id": 23, "delete_status": "failed"},
        {"id": 24, "delete_status": "deleted"},
    ]

    class _Runtime(RepostCampaignRuntimeService):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.calls = []

        async def delete_campaign_run_message_now(self, *, rule_id: int, run_id: int, run_message_id: int, admin_id: int | None = None):
            self.calls.append((rule_id, run_id, run_message_id, admin_id))
            return SimpleNamespace(ok=True)

    runtime = _Runtime(repo=repo, renderer=_FakeRenderer(None), deleter=_FakeDeleter())
    result = asyncio.run(runtime.delete_campaign_run_now(rule_id=3, run_id=10, admin_id=999))
    assert result.ok is True
    assert runtime.calls == [(3, 10, 21, 999), (3, 10, 22, 999), (3, 10, 23, 999)]


def test_launch_main_plus_extras_success():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo._targets = [{"target_id": "-1002", "title": "A"}, {"target_id": "-1003", "title": "B"}]
    renderer = _FakeRenderer([
        SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1),
        SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1002", message_id=2),
        SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1003", message_id=3),
    ])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.extra["targets_total"] == 3
    assert result.extra["targets_success"] == 3
    assert len(repo.create_campaign_run_message_calls) == 3


def test_launch_partial():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo._targets = [{"target_id": "-1002", "title": "A"}]
    renderer = _FakeRenderer([
        SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1),
        SavedPostRenderResult(ok=False, method="telethon_builder", kind="text", error_text="x"),
    ])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.extra["final_status"] == "partial"
    assert result.extra["targets_success"] == 1
    assert result.extra["targets_failed"] == 1
    assert result.ok is True


def test_launch_all_failed():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo._targets = [{"target_id": "-1002", "title": "A"}]
    renderer = _FakeRenderer([
        SavedPostRenderResult(ok=False, method="bot_api", kind="text", error_text="e1"),
        SavedPostRenderResult(ok=False, method="telethon_builder", kind="text", error_text="e2"),
    ])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.extra["final_status"] == "failed"
    assert result.ok is False
    assert result.extra["targets_success"] == 0
    assert result.extra["targets_failed"] == 2


def test_launch_dedupe_main_and_extra():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo._targets = [{"target_id": "-1001", "title": "dup"}]
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.extra["targets_total"] == 1
    assert len(repo.create_campaign_run_message_calls) == 1
    assert len(repo.mark_campaign_run_message_sent_calls) == 1


def test_launch_no_show_seconds():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=0, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.ok is False
    assert result.error_text == "Кампания не готова к запуску"
    assert len(renderer.calls) == 0


def test_launch_campaign_album_not_marked_sent_without_message_ids():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "album"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="telethon_source", kind="album", chat_id="-1001", message_id=1, message_ids=[]))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert len(repo.mark_campaign_run_message_sent_calls) == 0
    assert len(repo.mark_campaign_run_message_failed_calls) == 1
    assert result.ok is False
    assert result.extra["targets_failed"] == 1


def test_launch_campaign_album_marked_sent_with_verified_ids():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "album"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="telethon_source", kind="album", chat_id="-1001", message_id=200, message_ids=[200, 201]))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert len(repo.mark_campaign_run_message_sent_calls) == 1
    sent_kwargs = repo.mark_campaign_run_message_sent_calls[0][1]
    assert sent_kwargs["sent_message_ids"] == [200, 201]
    assert result.ok is True

def test_get_campaign_control_center_no_history():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=None, repost_campaign_show_seconds=0)
    repo = _FakeRepo(rule=rule, summary={"targets_active": 0, "targets_with_errors": 0})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.get_campaign_control_center(rule_id=42)
    assert result["ok"] is True
    assert result["last_run"] is None
    assert "Рекламный пост не выбран" in result["issues"]


def test_get_campaign_control_center_with_last_run_details():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=11, repost_campaign_show_seconds=60), summary={"targets_active": 2, "targets_with_errors": 0})
    repo._runs = [{"id": 4, "status": "sent", "rule_id": 1}]
    repo._run = {"id": 4, "rule_id": 1}
    repo._messages = [
        {"send_status": "sent", "delete_status": "failed"},
        {"send_status": "sent", "delete_status": "pending"},
        {"send_status": "sent", "delete_status": "pending"},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.get_campaign_control_center(rule_id=1)
    assert "Ошибок удаления в последнем запуске: 1" in result["issues"]
    assert "Ожидают автоудаления: 2" in result["issues"]


def test_get_campaign_control_center_handles_exception():
    class _FailRepo(_FakeRepo):
        def get_rule(self, rule_id):
            raise RuntimeError("boom")

    runtime = RepostCampaignRuntimeService(repo=_FailRepo(), renderer=_FakeRenderer(None))
    result = runtime.get_campaign_control_center(rule_id=9)
    assert result["ok"] is False
    assert "Не удалось загрузить центр управления кампанией" in result["error_text"]


class _FakeChecker:
    def __init__(self, result):
        self.result = result

    async def check_target(self, **kwargs):
        return self.result


def test_check_one_success_saves_result():
    repo=_FakeRepo(rule=SimpleNamespace(mode="repost")); repo._targets=[{"id":1,"target_id":"-1001","title":"A"}]
    checker=_FakeChecker(SimpleNamespace(ok=True,target_id="-1001",title="A",error_text=None,can_view=True,can_publish=True,can_delete=True))
    rt=RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), target_checker=checker)
    result=asyncio.run(rt.check_campaign_target(rule_id=1,target_row_id=1))
    assert result["ok"] is True
    assert result["target_row_id"] == 1
    assert result["saved"] is True
    row_id, title, err, extra = repo.update_target_check_calls[0]
    assert (row_id, title, err) == (1, "A", None)
    assert extra.get("can_post") is True
    assert extra.get("publish_status") == "confirmed"


def test_set_campaign_target_active_result_contains_target_row_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A", "is_active": True}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.set_campaign_target_active(rule_id=3, target_row_id=1, is_active=False)
    assert result["target_row_id"] == 1


def test_check_campaign_target_result_contains_target_row_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A"}]
    checker = _FakeChecker(SimpleNamespace(ok=True, target_id="-1001", title="A", error_text=None, can_view=True, can_publish=True, can_delete=True))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), target_checker=checker)
    result = asyncio.run(runtime.check_campaign_target(rule_id=1, target_row_id=1))
    assert result["target_row_id"] == 1


def test_remove_campaign_target_result_contains_target_row_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._targets = [{"id": 1, "target_id": "-1001", "title": "A", "is_active": True}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = runtime.remove_campaign_target(rule_id=3, target_row_id=1)
    assert result["target_row_id"] == 1


def test_check_one_failed_saves_error():
    repo=_FakeRepo(rule=SimpleNamespace(mode="repost")); repo._targets=[{"id":1,"target_id":"-1001","title":"A"}]
    checker=_FakeChecker(SimpleNamespace(ok=False,target_id="-1001",title="A",error_text="err",can_view=True,can_publish=False,can_delete=None))
    rt=RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), target_checker=checker)
    result=asyncio.run(rt.check_campaign_target(rule_id=1,target_row_id=1))
    assert result["ok"] is False
    assert result["check_ok"] is False
    row_id, title, err, extra = repo.update_target_check_calls[0]
    assert (row_id, title) == (1, "A")
    assert err
    assert extra.get("publish_status") == "denied"


def test_check_one_ok_but_save_failed():
    repo=_FakeRepo(rule=SimpleNamespace(mode="repost")); repo._targets=[{"id":1,"target_id":"-1001","title":"A"}]
    repo.update_target_check_result = False
    checker=_FakeChecker(SimpleNamespace(ok=True,target_id="-1001",title="A",error_text=None,can_view=True,can_publish=True,can_delete=True))
    rt=RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), target_checker=checker)
    result=asyncio.run(rt.check_campaign_target(rule_id=1,target_row_id=1))
    assert result["ok"] is False
    assert result["check_ok"] is True
    assert result["saved"] is False
    assert "не удалось сохранить результат" in result["error_text"]


def test_checker_unavailable():
    rt=RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost")), renderer=_FakeRenderer(None), target_checker=None)
    result=asyncio.run(rt.check_campaign_target(rule_id=1,target_row_id=1))
    assert result["error_text"] == "Сервис проверки прав недоступен"


def test_batch_check_summary():
    repo=_FakeRepo(rule=SimpleNamespace(mode="repost")); repo._targets=[{"id":1,"target_id":"-1"},{"id":2,"target_id":"-2"}]
    class C:
        async def check_target(self, **kwargs):
            tid=kwargs["target_id"]; ok=tid=="-1"
            return SimpleNamespace(ok=ok,target_id=tid,title=tid,error_text=None if ok else "err",can_view=True,can_publish=ok,can_delete=None)
    rt=RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), target_checker=C())
    result=asyncio.run(rt.check_campaign_targets(rule_id=1))
    assert result["checked"] == 2
    assert result["passed"] == 1
    assert result["failed"] == 1


def test_test_send_saves_sent_message_ids():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001")
    saved_post = {"content_json": {"kind": "album", "media_items": [{"kind": "photo", "file_id": "x"}]}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="album", chat_id="-1001", message_id=101, message_ids=[101, 102, 103]))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=1))
    assert repo.mark_campaign_run_message_sent_calls[-1][1]["sent_message_ids"] == [101, 102, 103]


def test_process_due_deletions_uses_sent_message_ids_json():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 1, "target_id": "-100", "sent_message_id": 101, "sent_message_ids_json": "[101,102]", "render_mode": "bot_api"}]
    seen = {}
    async def _del_many(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace(ok=True, method="bot_api", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_messages=_del_many, delete_message=None))
    asyncio.run(runtime.process_due_deletions())
    assert seen["message_ids"] == [101, 102]


def test_process_due_deletions_collects_final_views_before_delete():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 3, "run_id": 10, "rule_id": 1, "target_id": "-1001", "sent_message_id": 2466, "views_final_status": "pending", "views_final_attempt_count": 0}]
    telethon = _FakeTelethonClient({2466: {"id": 2466, "views": 123, "peer_id": SimpleNamespace(channel_id=1)}})
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=telethon)
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_views_processing_calls == [3]
    assert repo.mark_campaign_run_message_views_collected_calls[0][0] == 3
    assert repo.mark_campaign_run_message_views_collected_calls[0][1] == 123
    assert repo.mark_campaign_run_message_deleted_calls == [3]
    assert result["views_collected"] == 1
    assert result["deleted"] == 1


def test_process_due_deletions_unavailable_snapshot_still_deletes():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 4, "run_id": 10, "rule_id": 1, "target_id": "-1001", "sent_message_id": 2467, "views_final_status": "pending", "views_final_attempt_count": 0}]
    telethon = _FakeTelethonClient({})
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=telethon)
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_views_unavailable_calls
    assert repo.mark_campaign_run_message_deleted_calls == [4]
    assert result["views_unavailable"] == 1
    assert result["deleted"] == 1


def test_process_due_deletions_temporary_snapshot_failure_does_not_delete():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 5, "run_id": 10, "rule_id": 1, "target_id": "-1001", "sent_message_id": 2468, "views_final_status": "pending", "views_final_attempt_count": 0}]
    telethon = _FakeTelethonClient(fail_ids=[2468])
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=telethon)
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_views_failed_calls
    assert repo.mark_campaign_run_message_deleted_calls == []
    assert result["views_failed"] == 1
    assert result["deleted"] == 0


def test_process_due_deletions_max_attempts_converts_to_unavailable_and_deletes():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 6, "run_id": 10, "rule_id": 1, "target_id": "-1001", "sent_message_id": 2469, "views_final_status": "failed", "views_final_attempt_count": RepostCampaignRuntimeService.FINAL_VIEWS_MAX_ATTEMPTS - 1}]
    telethon = _FakeTelethonClient(fail_ids=[2469])
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=telethon)
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_views_unavailable_calls
    assert repo.mark_campaign_run_message_deleted_calls == [6]
    assert result["deleted"] == 1


def test_process_due_deletions_already_collected_skips_snapshot_and_deletes():
    repo = _FakeRepo()
    repo._due_delete_rows = [{"id": 7, "run_id": 10, "rule_id": 1, "target_id": "-1001", "sent_message_id": 2470, "views_final_status": "collected", "views_final_attempt_count": 2}]
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=_FakeTelethonClient({}))
    result = asyncio.run(runtime.process_due_deletions())
    assert repo.mark_campaign_run_message_views_processing_calls == []
    assert repo.mark_campaign_run_message_views_collected_calls == []
    assert repo.mark_campaign_run_message_deleted_calls == [7]
    assert result["deleted"] == 1


def test_manual_delete_collects_final_views_before_delete():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "sent", "target_id": "-1001", "sent_message_id": 777, "delete_status": "failed", "views_final_status": "pending", "views_final_attempt_count": 0}
    telethon = _FakeTelethonClient({777: {"id": 777, "views": 123, "peer_id": SimpleNamespace(channel_id=1)}})
    async def _ok(**kwargs): return SimpleNamespace(ok=True, method="telethon", error_text=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=SimpleNamespace(delete_message=_ok), telethon_client=telethon)
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert result.ok is True
    assert repo.mark_campaign_run_message_views_processing_calls == [33]
    assert repo.mark_campaign_run_message_views_collected_calls[0][1] == 123
    assert repo.mark_campaign_run_message_deleted_calls == [33]


def test_build_views_report_uses_final_snapshot_after_deleted():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "delete_status": "deleted", "target_id": "-1001", "target_title": "A", "sent_message_id": 2484, "views_final_status": "collected", "views_final_count": 555}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["items"][0]["views"] == 555
    assert report["items"][0]["views_status"] == "ok"
    assert report["items"][0]["views_source"] == "final_snapshot"


def test_build_views_report_uses_unavailable_snapshot():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 2484, "views_final_status": "unavailable", "views_final_error_text": "snapshot error"}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient({}))
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["items"][0]["views_status"] == "unavailable"
    assert report["items"][0]["views_source"] == "final_snapshot"
    assert report["items"][0]["error_text"] == "snapshot error"


def test_build_launch_readiness_ready():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id":55})
    repo._targets = [{"id":1,"target_id":"-1002","is_active":True,"last_check_error":None},{"id":2,"target_id":"-1003","is_active":False,"last_check_error":None}]
    readiness = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None)).build_campaign_launch_readiness(rule_id=1)
    assert readiness["can_launch"] is True
    assert readiness["will_send_total"] == 2
    assert readiness["extra_ready"] == 1
    assert readiness["extra_paused"] == 1
    assert readiness["extra_problem"] == 0

def test_build_launch_readiness_deduplicates_ready_targets_like_launch():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001", target_thread_id=None)
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._targets = [
        {"id": 1, "target_id": "-1001", "target_thread_id": None, "is_active": True, "last_check_error": None},
        {"id": 2, "target_id": "-1002", "target_thread_id": None, "is_active": True, "last_check_error": None},
        {"id": 3, "target_id": "-1002", "target_thread_id": None, "is_active": True, "last_check_error": None},
    ]

    readiness = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None)).build_campaign_launch_readiness(rule_id=1)

    assert readiness["can_launch"] is True
    assert readiness["will_send_total"] == 2
    assert readiness["extra_ready"] == 1
    assert readiness["extra_ready_raw"] == 3
    assert readiness["extra_ready_duplicates"] == 2
    assert [row["target_id"] for row in readiness["ready_extra_targets"]] == ["-1002"]


def test_build_launch_readiness_blocks_active_problem():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id":55})
    repo._targets = [{"id":1,"target_id":"-1002","is_active":True,"last_check_error":"err"}]
    readiness = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None)).build_campaign_launch_readiness(rule_id=1)
    assert readiness["can_launch"] is False
    assert readiness["extra_active_problem"] == 1
    assert any("требуют настройки" in x for x in readiness["block_reasons"])


def test_build_campaign_launch_readiness_default_blocks_active_placement():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {"delete_pending": 1},
        "messages": [{"send_status": "sent", "delete_status": "pending", "delete_after_at": "2026-05-09T20:49:00+00:00"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1)

    assert readiness["active_placement"] is True
    assert readiness["can_launch"] is False
    assert any("Предыдущая кампания ещё активна" in reason for reason in readiness["block_reasons"])


def test_build_campaign_launch_readiness_can_ignore_active_placement_block():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {"delete_pending": 1},
        "messages": [{"send_status": "sent", "delete_status": "pending", "delete_after_at": "2026-05-09T20:49:00+00:00"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1, include_active_placement_block=False)

    assert readiness["active_placement"] is True
    assert readiness["delete_pending"] == 1
    assert readiness["can_launch"] is True
    assert not any("Предыдущая кампания ещё активна" in reason for reason in readiness["block_reasons"])


def test_build_campaign_launch_readiness_can_ignore_delete_failed_block():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {"delete_failed": 2},
        "messages": [{"send_status": "sent", "delete_status": "failed", "delete_after_at": "2026-05-09T20:49:00+00:00"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1, include_active_placement_block=False)

    assert readiness["delete_failed"] == 1
    assert readiness["can_launch"] is True
    assert not any("Есть проблемы удаления" in reason for reason in readiness["block_reasons"])


def test_launch_readiness_ignores_delete_failed_for_not_sent_messages():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {"delete_failed": 1},
        "messages": [{"send_status": "failed", "delete_status": "failed"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1)

    assert readiness["can_launch"] is True
    assert readiness["delete_failed"] == 0
    assert not any("Есть проблемы удаления в предыдущем запуске." == reason for reason in readiness["block_reasons"])


def test_launch_readiness_blocks_delete_failed_for_sent_messages():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {},
        "messages": [{"send_status": "sent", "delete_status": "failed"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1)

    assert readiness["can_launch"] is False
    assert readiness["delete_failed"] == 1
    assert any("Есть проблемы удаления в предыдущем запуске." == reason for reason in readiness["block_reasons"])


def test_launch_readiness_blocks_pending_for_sent_messages():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id": 55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {
        "summary": {},
        "messages": [{"send_status": "sent", "delete_status": "pending"}],
    }

    readiness = runtime.build_campaign_launch_readiness(rule_id=1)

    assert readiness["active_placement"] is True
    assert readiness["delete_pending"] == 1
    assert readiness["can_launch"] is False

def test_build_launch_readiness_exposes_active_placement_details():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"id":55})
    repo._runs = [{"id": 22, "rule_id": 1}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.get_campaign_run_details = lambda **kwargs: {"summary": {"delete_pending": 1}, "messages": [{"send_status": "sent", "delete_status": "pending", "delete_after_at": "2026-05-09T20:49:00+00:00"}]}
    readiness = runtime.build_campaign_launch_readiness(rule_id=1)
    assert readiness["active_run_id"] == 22
    assert readiness["active_delete_after_at"] is not None
    assert readiness["next_available_at"] is not None

def test_launch_campaign_now_does_not_create_run_when_blocked():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind":"text"}})
    repo._targets = [{"id":1,"target_id":"-1002","is_active":True,"last_check_error":"err"}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1)))
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.ok is False
    assert result.extra.get("launch_readiness")
    assert not repo.create_campaign_run_calls

def test_launch_campaign_now_uses_only_ready_targets():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=300, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind":"text"}})
    repo._targets = [{"id":1,"target_id":"-1002","is_active":True,"last_check_error":None},{"id":2,"target_id":"-1003","is_active":False,"last_check_error":None},{"id":3,"target_id":"-1004","is_active":False,"last_check_error":"err"}]
    renderer = _FakeRenderer([SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1), SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1002", message_id=2)])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.ok is True
    assert repo.create_campaign_run_calls[0]["targets_total"] == 2
    assert len(repo.create_campaign_run_message_calls) == 2

def test_launch_campaign_missing_show_seconds_blocked():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=0, target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind":"text"}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert result.ok is False
    assert not repo.create_campaign_run_calls


def test_build_views_report_counts_only_matching_message_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002741117827", "target_title": "A", "sent_message_id": 2484}]
    telethon = _FakeTelethonClient({2484: {"id": 9999, "views": 9023, "peer_id": SimpleNamespace(channel_id=2741117827)}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["views_total"] == 0
    assert report["views_available"] == 0
    assert report["views_unavailable"] == 1
    assert report["items"][0]["views_status"] == "failed"
    assert "не подтвердил нужное сообщение" in report["items"][0]["error_text"]


def test_build_views_report_counts_only_matching_peer():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002741117827", "target_title": "A", "sent_message_id": 2484}]
    telethon = _FakeTelethonClient({2484: {"id": 2484, "views": 9023, "peer_id": SimpleNamespace(channel_id=2535740454)}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["views_total"] == 0
    assert report["items"][0]["views_status"] == "failed"
    assert "другого канала" in report["items"][0]["error_text"]


def test_build_views_report_counts_matching_peer_and_id():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002741117827", "target_title": "A", "sent_message_id": 2484}]
    telethon = _FakeTelethonClient({2484: {"id": 2484, "views": 129, "peer_id": SimpleNamespace(channel_id=2741117827)}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["views_total"] == 129
    assert report["views_available"] == 1
    assert report["items"][0]["views_status"] == "ok"


def test_normalize_telegram_channel_id_for_compare():
    runtime = RepostCampaignRuntimeService(repo=_FakeRepo(rule=SimpleNamespace(mode="repost")), renderer=_FakeRenderer(None))
    assert runtime._normalize_telegram_channel_id_for_compare("-1002741117827") == "2741117827"
    assert runtime._normalize_telegram_channel_id_for_compare(-1002741117827) == "2741117827"
    assert runtime._normalize_telegram_channel_id_for_compare("2741117827") == "2741117827"


def test_album_first_message_peer_validated():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"))
    repo._run = {"id": 8, "rule_id": 3}
    repo._messages = [{"send_status": "sent", "target_id": "-1002741117827", "target_title": "A", "sent_message_ids": [2484, 2485, 2486]}]
    telethon = _FakeTelethonClient({2484: {"id": 2484, "views": 129, "peer_id": SimpleNamespace(channel_id=2741117827)}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    report = asyncio.run(runtime.build_campaign_views_report(rule_id=3, run_id=8))
    assert report["views_total"] == 129
    assert report["views_available"] == 1
    assert report["items"][0]["is_album"] is True


def test_build_posts_library_does_not_collect_live_views():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [{"id": 8, "saved_post_id": 55, "started_at": "2026-05-07T12:04:00+00:00"}]
    repo._run = {"id": 8, "rule_id": 1, "saved_post_id": 55}
    repo._messages = [{"send_status": "sent", "target_id": "-1001", "sent_message_id": 101}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    runtime.build_campaign_views_report = lambda **kwargs: (_ for _ in ()).throw(AssertionError("must not call"))
    library = asyncio.run(runtime.build_campaign_posts_library(rule_id=1))
    assert library["ok"] is True
    assert library["summary"]["views_mode"] == "lazy"
    assert library["summary"]["views_total"] is None


def test_build_post_stats_collects_live_views_only_when_requested():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [{"id": 8, "saved_post_id": 55, "started_at": "2026-05-07T12:04:00+00:00"}]
    repo._run = {"id": 8, "rule_id": 1, "saved_post_id": 55}
    repo._messages = [{"send_status": "sent", "target_id": "-1001", "sent_message_id": 101}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    calls = {"n": 0}

    async def _fake_report(**kwargs):
        calls["n"] += 1
        return {"ok": True, "views_total": 10, "views_available": 1, "views_unavailable": 0, "top_items": [], "problem_items": []}
    runtime.build_campaign_views_report = _fake_report
    asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=55, include_live_views=True))
    assert calls["n"] == 0
    asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=55, include_live_views=False))
    assert calls["n"] == 0


def test_build_campaign_post_stats_uses_final_snapshot_after_delete():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=26)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [{"id": 8, "saved_post_id": 26, "started_at": "2026-05-07T12:04:00+00:00"}]
    repo._run = {"id": 8, "rule_id": 1, "saved_post_id": 26}
    repo._messages = [
        {"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 101, "delete_status": "deleted", "views_final_status": "collected", "views_final_count": 120},
        {"send_status": "sent", "target_id": "-1002", "target_title": "B", "sent_message_id": 102, "delete_status": "deleted", "views_final_status": "collected", "views_final_count": 80},
    ]
    telethon = _FakeTelethonClient({101: 999, 102: 999})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    stats = asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=26, include_live_views=True))
    assert stats["views_total"] == 200
    assert stats["views_available"] == 2
    assert telethon.get_messages_calls == []
    assert all(item.get("views_source") == "final_snapshot" for item in stats["channels_stats"])


def test_build_campaign_post_stats_marks_unavailable_snapshot_as_no_data():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=26)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [{"id": 8, "saved_post_id": 26, "started_at": "2026-05-07T12:04:00+00:00"}]
    repo._run = {"id": 8, "rule_id": 1, "saved_post_id": 26}
    repo._messages = [
        {"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 101, "delete_status": "deleted", "views_final_status": "unavailable", "views_final_error_text": "Telegram не вернул просмотры перед удалением"},
    ]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient())
    stats = asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=26, include_live_views=True))
    assert stats["views_total"] == 0
    assert stats["views_unavailable"] == 1
    assert stats["channels_stats"][0]["views_status"] == "unavailable"


def test_build_campaign_post_stats_aggregates_same_channel_across_runs():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=26)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [
        {"id": 8, "saved_post_id": 26, "started_at": "2026-05-07T12:04:00+00:00"},
        {"id": 9, "saved_post_id": 26, "started_at": "2026-05-07T13:04:00+00:00"},
    ]
    run_messages = {
        8: [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 101, "delete_status": "deleted", "views_final_status": "collected", "views_final_count": 100}],
        9: [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 201, "delete_status": "deleted", "views_final_status": "collected", "views_final_count": 150}],
    }
    repo.get_campaign_run = lambda run_id: {"id": run_id, "rule_id": 1, "saved_post_id": 26}
    repo.list_campaign_run_messages = lambda run_id: run_messages.get(run_id, [])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient())
    stats = asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=26, include_live_views=True))
    assert stats["views_total"] == 250
    assert stats["channels_stats"][0]["views_total"] == 250
    assert stats["channels_stats"][0]["runs_count"] == 2


def test_build_campaign_post_stats_same_channel_mixed_collected_and_unavailable_keeps_collected_views():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=26)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [
        {"id": 8, "saved_post_id": 26, "started_at": "2026-05-07T12:04:00+00:00"},
        {"id": 9, "saved_post_id": 26, "started_at": "2026-05-07T13:04:00+00:00"},
    ]
    run_messages = {
        8: [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 101, "delete_status": "deleted", "views_final_status": "collected", "views_final_count": 100}],
        9: [{"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 201, "delete_status": "deleted", "views_final_status": "unavailable", "views_final_error_text": "Telegram не вернул просмотры перед удалением"}],
    }
    repo.get_campaign_run = lambda run_id: {"id": run_id, "rule_id": 1, "saved_post_id": 26}
    repo.list_campaign_run_messages = lambda run_id: run_messages.get(run_id, [])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_FakeTelethonClient())
    stats = asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=26, include_live_views=True))
    assert stats["views_total"] == 100
    assert stats["views_unavailable"] == 1
    assert stats["channels_stats"][0]["views_total"] == 100
    assert stats["channels_stats"][0]["views_status"] != "unavailable"
    assert stats["channels_stats"][0]["unavailable_count"] == 1


def test_build_campaign_post_stats_deleted_without_snapshot_does_not_use_live_views():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=26)
    repo = _FakeRepo(rule=rule, saved_post={"content": {"kind": "text"}})
    repo._runs = [{"id": 8, "saved_post_id": 26, "started_at": "2026-05-07T12:04:00+00:00"}]
    repo._run = {"id": 8, "rule_id": 1, "saved_post_id": 26}
    repo._messages = [
        {"send_status": "sent", "target_id": "-1001", "target_title": "A", "sent_message_id": 101, "delete_status": "deleted", "views_final_status": "pending"},
    ]
    telethon = _FakeTelethonClient({101: 777})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=telethon)
    stats = asyncio.run(runtime.build_campaign_post_stats(rule_id=1, saved_post_id=26, include_live_views=True))
    assert telethon.get_messages_calls == []
    assert stats["views_unavailable"] == 1
    assert stats["channels_stats"][0]["views_status"] == "unavailable"


def test_launch_from_snapshot_does_not_use_current_rule_campaign_settings():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=999, repost_campaign_show_seconds=111, target_id="-1")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=1)))
    out = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, show_seconds=300, targets_snapshot=[{"target_id": "-1001", "target_kind": "main"}], scheduled_post_id=42))
    assert out.ok
    assert repo.create_campaign_run_calls[0]["saved_post_id"] == 55
    assert repo.create_campaign_run_calls[0]["show_seconds"] == 300
    assert repo.create_campaign_run_calls[0]["scheduled_post_id"] == 42

def test_launch_from_snapshot_marks_failed_when_renderer_failed_even_with_ids():
    rule = SimpleNamespace(mode="repost", target_id="-1")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "album"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=False, method="telethon_source_unverified", kind="album", message_id=1039, message_ids=[1039, 1040], error_text="verify failed"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    out = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, show_seconds=300, targets_snapshot=[{"target_id": "-1001", "target_kind": "main"}], scheduled_post_id=3))
    assert not out.ok
    assert not repo.mark_campaign_run_message_sent_calls
    assert repo.mark_campaign_run_message_failed_calls


def test_launch_from_snapshot_deduplicates_targets_with_main_priority():
    rule = SimpleNamespace(mode="repost", target_id="-1")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=1)))
    out = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, show_seconds=300, targets_snapshot=[{"target_kind":"main","target_id":"-1001"},{"target_kind":"extra","target_id":"-1001"},{"target_kind":"extra","target_id":"-1002"}]))
    assert out.ok
    assert len(runtime.renderer.calls) == 2
    assert repo.create_campaign_run_message_calls[0]["target_kind"] == "main"


def test_launch_from_snapshot_partial_status():
    rule = SimpleNamespace(mode="repost", target_id="-1")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    renderer = _FakeRenderer([SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=1), SavedPostRenderResult(ok=False, method="bot_api", kind="text", error_text="x")])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    out = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, show_seconds=300, targets_snapshot=[{"target_id":"-1001"},{"target_id":"-1002"}]))
    assert out.ok
    assert repo.update_campaign_run_status_calls[-1][1]["status"] == "partial"


def test_launch_from_snapshot_no_targets_fails_before_run_creation():
    rule = SimpleNamespace(mode="repost", target_id="-1")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    out = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, show_seconds=300, targets_snapshot=[]))
    assert not out.ok
    assert not repo.create_campaign_run_calls


def test_collect_final_views_for_album_uses_max_value():
    repo = _FakeRepo()
    message = {"id": 77, "rule_id": 1, "run_id": 2, "target_id": "-1001", "sent_message_ids_json": "[11,12,13,14]", "views_final_status": "pending", "views_final_attempt_count": 0}

    class _Telethon:
        async def get_messages(self, entity=None, ids=None):
            return [SimpleNamespace(id=11, views=856), SimpleNamespace(id=12, views=846), SimpleNamespace(id=13, views=847), SimpleNamespace(id=14, views=844)]

    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), telethon_client=_Telethon())
    result = asyncio.run(runtime.collect_final_views_for_campaign_run_message(message))
    assert result["ok"] is True
    assert result["views_count"] == 856
    assert repo.mark_campaign_run_message_views_collected_calls[-1][1] == 856

def test_launch_campaign_now_calls_on_campaign_run_created_after_reservation_before_rpc():
    events = []

    class _Repo(_FakeRepo):
        def create_campaign_run(self, **kwargs):
            events.append("create_run")
            return super().create_campaign_run(**kwargs)

        def create_campaign_run_message(self, **kwargs):
            events.append("create_message")
            return super().create_campaign_run_message(**kwargs)

    class _Renderer(_FakeRenderer):
        async def send(self, **kwargs):
            events.append("send")
            return await super().send(**kwargs)

    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, repost_campaign_show_seconds=43200, target_id="-1001")
    repo = _Repo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    renderer = _Renderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    seen_run_ids = []
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, on_campaign_run_created=lambda run_id: (events.append("callback"), seen_run_ids.append(run_id))))

    assert result.ok is True
    assert seen_run_ids == [repo.next_run_id]
    assert events[:4] == ["create_run", "create_message", "callback", "send"]


def test_launch_campaign_from_snapshot_calls_run_created_callback_before_messages():
    rule = SimpleNamespace(mode="repost", target_id="-1001")
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", chat_id="-1001", message_id=1))
    order = []
    original_create_message = repo.create_campaign_run_message
    def create_message_with_order(**kwargs):
        order.append("message")
        return original_create_message(**kwargs)
    repo.create_campaign_run_message = create_message_with_order
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_from_snapshot(
        rule_id=1,
        saved_post_id=55,
        show_seconds=3600,
        targets_snapshot=[{"target_kind": "main", "target_id": "-1001"}],
        scheduled_post_id=10,
        on_campaign_run_created=lambda run_id: order.append(("callback", run_id)),
    ))
    assert result.ok
    assert order[0] == ("callback", repo.next_run_id)
    assert order[1] == "message"


def test_process_due_deletions_deletes_only_claimed_due_run_messages():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost"), saved_post={"content_json": {"kind": "text"}})
    repo._messages = [
        {"id": 21, "run_id": 100, "rule_id": 1, "target_id": "-1", "sent_message_id": 501, "send_status": "sent", "delete_status": "pending", "views_final_status": "unavailable"},
        {"id": 22, "run_id": 200, "rule_id": 1, "target_id": "-2", "sent_message_id": 502, "send_status": "sent", "delete_status": "pending", "views_final_status": "unavailable"},
    ]
    repo._due_delete_rows = [repo._messages[0]]
    deleter = _FakeDeleter(result=SimpleNamespace(ok=True, error_text=None, method="bot_api"))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.process_due_deletions(limit=50))
    assert result["deleted"] == 1
    assert repo.mark_campaign_run_message_deleted_calls == [21]
    assert repo._messages[0]["delete_status"] == "deleted"
    assert repo._messages[1]["delete_status"] == "pending"
    assert deleter.delete_message_calls[0]["target_id"] == "-1"


def test_scheduled_overlap_ignore_active_placement_block_source_guard():
    source = Path("app/repost_campaign_runtime_service.py").read_text(encoding="utf-8")
    launch_source = source.split("    async def launch_campaign_now", 1)[1].split("\n    def build_manual_launch_policy_state", 1)[0]

    assert "ignore_active_placement_block: bool = False" in launch_source
    assert "not ignore_active_placement_block" in launch_source
    assert "force_ignore_clean_channel" in launch_source


def test_launch_campaign_now_stores_rule_top_time_snapshot():
    rule = SimpleNamespace(
        mode="repost",
        repost_campaign_saved_post_id=55,
        target_id="-1001",
        target_thread_id=None,
        target_title="Main",
        repost_campaign_show_seconds=300,
        repost_campaign_top_time_enabled=True,
        repost_campaign_top_time_seconds=7200,
    )
    saved_post = {"content_json": {"kind": "photo"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))

    assert result.ok is True
    assert repo.create_campaign_run_calls[0]["top_time_enabled_snapshot"] is True
    assert repo.create_campaign_run_calls[0]["top_time_seconds_snapshot"] == 7200
    assert result.extra["top_time_snapshot"] == {"enabled": True, "seconds": 7200}


def test_launch_campaign_now_uses_provided_top_time_snapshot_for_scheduled():
    rule = SimpleNamespace(
        mode="repost",
        repost_campaign_saved_post_id=55,
        target_id="-1001",
        target_thread_id=None,
        target_title="Main",
        repost_campaign_show_seconds=300,
        repost_campaign_top_time_enabled=True,
        repost_campaign_top_time_seconds=7200,
    )
    saved_post = {"content_json": {"kind": "photo"}}
    repo = _FakeRepo(rule=rule, saved_post=saved_post)
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="photo", chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, run_type="scheduled", top_time_snapshot={"enabled": True, "seconds": 3600}))

    assert result.ok is True
    assert repo.create_campaign_run_calls[0]["top_time_enabled_snapshot"] is True
    assert repo.create_campaign_run_calls[0]["top_time_seconds_snapshot"] == 3600
    assert result.extra["top_time_snapshot"] == {"enabled": True, "seconds": 3600}


def test_launch_campaign_from_snapshot_does_not_add_top_time_pause_guard():
    source = Path("app/repost_campaign_runtime_service.py").read_text(encoding="utf-8")
    launch_from_snapshot_source = source.split("    async def launch_campaign_from_snapshot", 1)[1].split("\n    async def launch_campaign_now", 1)[0]
    assert "target_top_pause" not in launch_from_snapshot_source
    assert "top_time_pause" not in launch_from_snapshot_source


def _top_time_rule(*, enabled=True, seconds=7200):
    return SimpleNamespace(
        mode="repost",
        repost_campaign_saved_post_id=55,
        target_id="-1001",
        target_thread_id=None,
        target_title="Main",
        repost_campaign_show_seconds=300,
        repost_campaign_top_time_enabled=enabled,
        repost_campaign_top_time_seconds=seconds,
    )


def test_launch_campaign_now_creates_top_time_pause_for_successful_send():
    repo = _FakeRepo(rule=_top_time_rule(), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123)))

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))

    assert result.ok is True
    assert len(repo.create_campaign_top_time_pause_calls) == 1
    call = repo.create_campaign_top_time_pause_calls[0]
    assert call["campaign_run_message_id"] == repo.next_run_message_id
    assert call["target_id"] == "-1001"
    starts_at = datetime.fromisoformat(call["starts_at"])
    ends_at = datetime.fromisoformat(call["ends_at"])
    assert int((ends_at - starts_at).total_seconds()) == 7200
    assert len(result.extra["top_time_pauses_created"]) == 1
    assert repo.update_campaign_run_status_calls[-1][1]["report"]["top_time_pauses_created"] == 1


def test_launch_campaign_now_does_not_create_pause_when_snapshot_disabled():
    repo = _FakeRepo(rule=_top_time_rule(enabled=False, seconds=0), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123)))

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, top_time_snapshot={"enabled": False, "seconds": 0}))

    assert result.ok is True
    assert repo.create_campaign_top_time_pause_calls == []
    assert result.extra["top_time_pauses_created"] == []


def test_launch_campaign_now_does_not_create_pause_for_failed_send():
    repo = _FakeRepo(rule=_top_time_rule(), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=False, method="bot_api", kind="text", error_text="x")))

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))

    assert result.ok is False
    assert repo.create_campaign_top_time_pause_calls == []


def test_launch_campaign_now_partial_success_creates_pause_only_for_successful_targets():
    repo = _FakeRepo(rule=_top_time_rule(), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    repo._targets = [{"target_id": "-1002", "target_thread_id": None, "title": "Extra", "is_active": True, "can_post": True}]
    repo.next_run_message_ids = [1001, 1002]
    renderer = _FakeRenderer([
        SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=1),
        SavedPostRenderResult(ok=False, method="bot_api", kind="text", error_text="x"),
    ])
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))

    assert result.ok is True
    assert result.extra["final_status"] == "partial"
    assert len(repo.create_campaign_top_time_pause_calls) == 1
    assert repo.create_campaign_top_time_pause_calls[0]["target_id"] == "-1001"


def test_launch_campaign_now_continues_if_pause_creation_fails():
    repo = _FakeRepo(rule=_top_time_rule(), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    repo.create_campaign_top_time_pause_raises = RuntimeError("pause boom")
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123)))

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))

    assert result.ok is True
    assert result.extra["final_status"] == "sent"
    assert result.extra["top_time_pauses_created"] == []


def test_scheduled_launch_now_uses_passed_snapshot_for_pause():
    repo = _FakeRepo(rule=_top_time_rule(enabled=False, seconds=0), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123)))

    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, run_type="scheduled", top_time_snapshot={"enabled": True, "seconds": 3600}))

    assert result.ok is True
    call = repo.create_campaign_top_time_pause_calls[0]
    starts_at = datetime.fromisoformat(call["starts_at"])
    ends_at = datetime.fromisoformat(call["ends_at"])
    assert int((ends_at - starts_at).total_seconds()) == 3600


def test_launch_campaign_from_snapshot_does_not_create_top_time_pause_runtime():
    repo = _FakeRepo(rule=_top_time_rule(), saved_post={"content_json": {"kind": "text"}}, summary={"can_launch": True})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123)))

    result = asyncio.run(runtime.launch_campaign_from_snapshot(rule_id=1, saved_post_id=55, targets_snapshot=[{"target_id": "-1001", "target_thread_id": None, "target_title": "Main"}], scheduled_post_id=77, show_seconds=300))

    assert result.ok is True
    assert repo.create_campaign_top_time_pause_calls == []


def test_top_time_pause_stage_seven_six_does_not_add_worker_guard():
    forbidden_paths = [
        "app/repost_worker.py",
        "app/video_worker.py",
        "app/scheduler.py",
        "app/job_service.py",
    ]
    forbidden_markers = [
        "get_active_campaign_top_time_pause_for_target",
        "campaign_top_time_pauses",
        "top_time_pause",
        "target_top_pause",
    ]
    for path in forbidden_paths:
        if not Path(path).exists():
            continue
        source = Path(path).read_text(encoding="utf-8")
        for marker in forbidden_markers:
            assert marker not in source


def test_resolve_delete_failures_success():
    repo = _FakeRepo()
    repo._run = {"id": 130, "rule_id": 4}
    repo._messages = [{"id": 1, "send_status": "sent", "delete_status": "failed"}]
    repo.resolve_campaign_run_delete_failures_calls = []
    def _resolve(**kwargs):
        repo.resolve_campaign_run_delete_failures_calls.append(kwargs)
        return {"resolved": 1, "remaining_pending": 0, "remaining_processing": 0, "remaining_failed": 0}
    repo.resolve_campaign_run_delete_failures = _resolve
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))

    result = asyncio.run(runtime.resolve_campaign_run_delete_failures(rule_id=4, run_id=130, admin_id=7))

    assert result.ok is True
    assert repo.resolve_campaign_run_delete_failures_calls
    assert result.extra["resolved"] == 1


def test_resolve_delete_failures_wrong_rule_blocked():
    repo = _FakeRepo()
    repo._run = {"id": 130, "rule_id": 5}
    repo.resolve_campaign_run_delete_failures_calls = []
    repo.resolve_campaign_run_delete_failures = lambda **kwargs: repo.resolve_campaign_run_delete_failures_calls.append(kwargs)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))

    result = asyncio.run(runtime.resolve_campaign_run_delete_failures(rule_id=4, run_id=130))

    assert result.ok is False
    assert repo.resolve_campaign_run_delete_failures_calls == []


def test_resolve_delete_failures_noop_when_no_failed():
    repo = _FakeRepo()
    repo._run = {"id": 130, "rule_id": 4}
    repo._messages = [{"id": 1, "send_status": "sent", "delete_status": "pending"}]
    repo.resolve_campaign_run_delete_failures_calls = []
    repo.resolve_campaign_run_delete_failures = lambda **kwargs: repo.resolve_campaign_run_delete_failures_calls.append(kwargs)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))

    result = asyncio.run(runtime.resolve_campaign_run_delete_failures(rule_id=4, run_id=130))

    assert result.ok is True
    assert result.extra["noop"] is True
    assert repo.resolve_campaign_run_delete_failures_calls == []


def test_resolve_delete_failures_keeps_still_active_when_pending_left():
    repo = _FakeRepo()
    repo._run = {"id": 130, "rule_id": 4}
    repo._messages = [{"id": 1, "send_status": "sent", "delete_status": "failed"}]
    repo.resolve_campaign_run_delete_failures = lambda **kwargs: {"resolved": 1, "remaining_pending": 1, "remaining_processing": 0, "remaining_failed": 0}
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))

    result = asyncio.run(runtime.resolve_campaign_run_delete_failures(rule_id=4, run_id=130))

    assert result.ok is True
    assert result.extra["still_active"] is True


def test_campaign_resolves_username_before_claiming_and_sending():
    repo = _FakeRepo()
    renderer = _FakeRenderer(SavedPostRenderResult(True,"bot_api","text",message_id=17))
    renderer.detect_render_method = lambda content: "bot_api"

    class Bot:
        async def get_chat(self, target):
            assert target == "@campaign"
            return SimpleNamespace(id=-100123)

    renderer.bot = Bot()
    runtime = RepostCampaignRuntimeService(repo=repo,renderer=renderer)
    result = asyncio.run(runtime._send_claimed(7,"@campaign",None,{"kind":"text"}))
    assert result.ok
    assert repo.mark_campaign_run_message_sending_calls[-1][1]["canonical_target_id"] == -100123
    assert renderer.calls[-1]["chat_id"] == -100123


@pytest.mark.parametrize("method", ["bot_api", "telethon_builder"])
@pytest.mark.parametrize("entrypoint", ["test", "snapshot", "manual"])
def test_unresolvable_campaign_username_fails_placement_before_rpc(method, entrypoint):
    rule = SimpleNamespace(
        mode="repost", repost_campaign_saved_post_id=55,
        repost_campaign_show_seconds=300, target_id="@missing_channel",
        target_thread_id=None, target_title="Missing",
    )
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}},
                     summary={"can_launch": True, "ready_extra_targets": []})
    renderer = _FakeRenderer(SavedPostRenderResult(True, "bot_api", "text", message_id=1))
    renderer.detect_render_method = lambda _content: method

    class UnreachableBot:
        async def get_chat(self, _target):
            raise LookupError("Bot API cannot resolve the username")

    class UnreachableTelethon:
        async def get_entity(self, _target):
            raise LookupError("MTProto cannot resolve the username")

    renderer.bot = UnreachableBot()
    runtime = RepostCampaignRuntimeService(
        repo=repo, renderer=renderer, telethon_client=UnreachableTelethon(),
    )
    if entrypoint == "test":
        result = asyncio.run(runtime.test_send_saved_post_to_main_target(rule_id=8))
    elif entrypoint == "snapshot":
        result = asyncio.run(runtime.launch_campaign_from_snapshot(
            rule_id=8, saved_post_id=55, show_seconds=300,
            targets_snapshot=[{"target_id": "@missing_channel", "target_kind": "main"}],
        ))
    else:
        result = asyncio.run(runtime.launch_campaign_now(rule_id=8))

    error_text = "Не удалось установить точный ID получателя до отправки"
    assert not result.ok
    if entrypoint == "manual":
        assert result.error_text == error_text
        assert not repo.create_campaign_run_calls
        assert not repo.mark_campaign_run_message_failed_before_send_calls
        assert not repo.update_campaign_run_status_calls
    else:
        assert repo.mark_campaign_run_message_failed_before_send_calls == [
            (1001, {"error_text": error_text})
        ]
        assert repo.update_campaign_run_status_calls[-1][1]["status"] == "failed"
    assert not repo.mark_campaign_run_message_sending_calls
    assert not repo.mark_campaign_run_message_failed_calls
    assert not repo.mark_campaign_run_message_sent_calls
    assert renderer.calls == []


@pytest.mark.parametrize("bad_id", [0, True, "123"])
def test_invalid_canonical_campaign_target_fails_before_claim(bad_id):
    repo = _FakeRepo()
    renderer = _FakeRenderer(SavedPostRenderResult(True, "bot_api", "text", message_id=1))
    renderer.detect_render_method = lambda _content: "bot_api"

    class InvalidTargetBot:
        async def get_chat(self, _target):
            return SimpleNamespace(id=bad_id)

    renderer.bot = InvalidTargetBot()
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime._send_claimed(7, "@invalid", None, {"kind": "text"}))

    assert not result.ok and result.method == "blocked"
    assert repo.mark_campaign_run_message_failed_before_send_calls == [
        (7, {"error_text": "Не удалось установить точный ID получателя до отправки"})
    ]
    assert not repo.mark_campaign_run_message_sending_calls
    assert not renderer.calls



def test_manual_delete_rejects_concurrent_send_after_unsent_snapshot():
    repo = _FakeRepo()
    repo._run = {"id": 10, "rule_id": 3}
    repo._message = {"id": 33, "run_id": 10, "rule_id": 3, "send_status": "pending"}
    def raced_delete(message_id, *, expected_sent=True):
        assert message_id == 33 and expected_sent is False
        repo._message["send_status"] = "sent"
        return False
    repo.mark_campaign_run_message_deleted = raced_delete
    deleter = _FakeDeleter(result=None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_campaign_run_message_now(rule_id=3, run_id=10, run_message_id=33))
    assert not result.ok
    assert repo._message["send_status"] == "sent"
    assert not deleter.delete_message_calls



def test_due_campaign_snapshot_rejects_changed_post_before_creating_run():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55,
                           target_id="-1001", target_thread_id=None, target_title="Main",
                           repost_campaign_show_seconds=300)
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = asyncio.run(runtime.launch_campaign_now(
        rule_id=1, run_type="scheduled",
        expected_schedule={"saved_post_id": 56, "show_seconds": 300,
                           "preview_json": {"main_target_id": "-1001", "main_target_thread_id": None, "ready_extra_targets": []}},
    ))
    assert not result.ok
    assert result.extra["scheduled_snapshot_changed"]
    assert not repo.create_campaign_run_calls
    assert not repo.create_campaign_run_message_calls


def test_scheduled_snapshot_detects_changed_content_duration_and_topic():
    from app.repost_campaign_runtime_service import _scheduled_snapshot_matches, campaign_content_fingerprint

    post = {"content_json": {"kind": "text", "text": "original"}}
    targets = [{"target_id": "-1001", "target_thread_id": 42}]
    expected = {"saved_post_id": 1, "show_seconds": 60,
                "preview_json": {"main_target_id": "-1001", "main_target_thread_id": 42,
                                 "ready_extra_targets": [], "content_sha256": campaign_content_fingerprint(post)}}
    def matches(**changes):
        return _scheduled_snapshot_matches(expected, **{
            "saved_post_id": 1, "show_seconds": 60, "saved_post": post, "targets": targets, **changes})
    assert matches()
    assert not matches(show_seconds=61)
    assert not matches(saved_post={"content_json": {"kind": "text", "text": "edited"}})
    assert not matches(targets=[{"target_id": "-1001", "target_thread_id": 43}])



@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_clean_channel_off_is_used_even_when_own_placements_are_clean(run_type):
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55,
                         repost_campaign_show_seconds=300, target_id="-1001"),
                     saved_post={"content_json": {"kind": "text"}})
    repo.get_rule_repost_campaign_clean_channel_settings = lambda _: {"ok": True, "enabled": False}
    renderer = _FakeRenderer(SavedPostRenderResult(True, "bot_api", "text", message_id=1))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, run_type=run_type))
    assert result.ok
    assert repo.last_reservation_requires_clean is False


def test_atomic_batch_blocker_does_not_send_to_free_main_target():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55,
                         repost_campaign_show_seconds=300, target_id="-1001"),
                     saved_post={"content_json": {"kind": "text"}})
    repo._targets = [{"target_id": "-1002", "title": "Extra"}]
    def reserve(**kwargs):
        assert len(kwargs["targets"]) == 2
        assert kwargs["require_clean_channel"]
        return {"blocker": {"target_id": "-1002", "rule_id": 9, "run_id": 77},
                "clean_channel_blocked": True}
    repo.reserve_basic_campaign_run = reserve
    renderer = _FakeRenderer(None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, run_type="scheduled"))
    assert not result.ok
    assert result.extra["clean_channel_blocked"]
    assert result.extra["blocking_placement"] == {"target_id": "-1002", "target_thread_id": None}
    assert "№9" not in result.error_text and "№77" not in result.error_text
    assert not renderer.calls
    assert not repo.create_campaign_run_calls



def test_legacy_topic_schedule_requires_review_instead_of_guessing_original_topic():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55,
                         repost_campaign_show_seconds=300, target_id="-1001", target_thread_id=42),
                     saved_post={"content_json": {"kind": "text"}})
    renderer = _FakeRenderer(None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(
        rule_id=1, run_type="scheduled",
        expected_schedule={"saved_post_id": 55, "show_seconds": 300,
                           "preview_json": {"main_target_id": "-1001", "ready_extra_targets": []}},
    ))
    assert not result.ok
    assert result.extra["legacy_topic_missing"]
    assert "ID темы" in result.error_text
    assert not renderer.calls
    assert not repo.create_campaign_run_calls


def test_manual_policy_reports_foreign_run_before_reservation():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55,
                         repost_campaign_show_seconds=300, target_id="-1001"),
                     saved_post={"content_json": {"kind": "text"}})
    repo.list_basic_campaign_destination_blockers = lambda **kw: [
        {"target_id": "-1001", "target_thread_id": None, "rule_id": 9, "run_id": 77}
    ]
    renderer = _FakeRenderer(None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1))
    assert not result.ok
    assert result.extra["clean_channel_blocked"]
    assert "№9" not in result.error_text and "№77" not in result.error_text
    assert result.extra["manual_launch_policy"]["base_readiness"]["destination_blockers"] == [
        {"target_id": "-1001", "target_thread_id": None}
    ]
    assert not repo.create_campaign_run_calls
    assert not renderer.calls


@pytest.mark.parametrize("serialize", [False, True])
def test_immutable_schedule_uses_original_content_duration_and_destination(serialize):
    from app.repost_campaign_runtime_service import campaign_content_fingerprint

    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=999,
                           target_id="-1009", target_thread_id=None,
                           repost_campaign_show_seconds=900)
    original = {"kind": "text", "text": "approved advertisement"}
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text", "text": "edited"}})
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text",
                                                   chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    expected = {
        "rule_id": 1, "saved_post_id": 55, "show_seconds": 300,
        "preview_json": {
            "main_target_id": "-1001", "main_target_thread_id": 10,
            "ready_extra_targets": [],
            "content_sha256": campaign_content_fingerprint({"content_json": original}),
            "launch_snapshot": {"version": 1, "content": original,
                                "targets": [{"target_kind": "main", "target_id": "-1001",
                                             "target_thread_id": 10, "target_title": "Approved"}]},
        },
    }
    if serialize:
        expected["preview_json"] = json.dumps(expected["preview_json"])
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, run_type="scheduled", expected_schedule=expected))
    assert result.ok
    assert repo.create_campaign_run_calls[0]["saved_post_id"] == 55
    assert repo.create_campaign_run_calls[0]["show_seconds"] == 300
    assert str(renderer.calls[0]["chat_id"]) == "-1001"
    assert renderer.calls[0]["content"] == original
    assert repo.create_campaign_run_message_calls[0]["target_thread_id"] == 10


def test_persisted_preview_deletion_is_bound_to_owner_and_message_ids():
    repo = _FakeRepo()
    repo._run = {"id": 101, "rule_id": 7, "run_type": "test", "started_by": 99}
    repo._messages = [{
        "id": 12, "run_id": 101, "rule_id": 7, "target_id": "-1001",
        "send_status": "sent", "delete_status": "none",
        "sent_message_id": 123, "sent_message_ids_json": [123, 124], "render_mode": "bot_api",
    }]
    deleter = _FakeDeleter()
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    denied = asyncio.run(runtime.delete_persisted_preview(rule_id=7, run_message_id=12, admin_id=88))
    assert not denied.ok
    assert not deleter.delete_message_calls and not deleter.delete_messages_calls
    deleted = asyncio.run(runtime.delete_persisted_preview(rule_id=7, run_message_id=12, admin_id=99))
    assert deleted.ok
    assert repo.mark_campaign_run_message_deleted_calls == [12]
    assert deleter.delete_messages_calls == [{"target_id": "-1001", "message_ids": [123, 124], "render_mode": "bot_api"}]
    assert not deleter.delete_message_calls
    repeated = asyncio.run(runtime.delete_persisted_preview(rule_id=7, run_message_id=12, admin_id=99))
    assert repeated.ok and repeated.extra["already_deleted"]
    assert deleter.delete_messages_calls == [{"target_id": "-1001", "message_ids": [123, 124], "render_mode": "bot_api"}]
    assert not deleter.delete_message_calls


def test_lost_launch_lease_stops_before_rpc():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001",
                           repost_campaign_show_seconds=300)
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo.renew_basic_campaign_run_owner = lambda **kw: False
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text",
                                                   chat_id="-1001", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, launch_owner={
        "id": 1, "worker_id": "worker", "attempts": 1,
    }))
    assert not result.ok and result.extra["owner_lost"]
    assert not renderer.calls
    assert not repo.update_campaign_run_status_calls


def test_persisted_preview_retry_checks_each_album_id_before_marking_deleted():
    repo = _FakeRepo()
    repo._run = {"id": 101, "rule_id": 7, "run_type": "test", "started_by": 99}
    repo._messages = [{"id": 12, "run_id": 101, "rule_id": 7, "target_id": "-1001",
                       "send_status": "sent", "delete_status": "none",
                       "sent_message_ids_json": [123, 124], "render_mode": "bot_api"}]

    class RetryDeleter(_FakeDeleter):
        async def delete_messages(self, **kwargs):
            self.delete_messages_calls.append(kwargs)
            return SimpleNamespace(ok=False, error_text="message to delete not found")

        async def delete_message(self, **kwargs):
            self.delete_message_calls.append(kwargs)
            return SimpleNamespace(ok=False, error_text=(
                "message to delete not found" if kwargs["message_id"] == 123 else "not enough rights"
            ))

    deleter = RetryDeleter()
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None), deleter=deleter)
    result = asyncio.run(runtime.delete_persisted_preview(rule_id=7, run_message_id=12, admin_id=99))
    assert not result.ok
    assert [call["message_id"] for call in deleter.delete_message_calls] == [123, 124]
    assert not repo.mark_campaign_run_message_deleted_calls


def test_owner_lost_at_final_claim_never_calls_renderer():
    rule = SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55, target_id="-1001",
                           repost_campaign_show_seconds=300)
    repo = _FakeRepo(rule=rule, saved_post={"content_json": {"kind": "text"}})
    repo.renew_basic_campaign_run_owner = lambda **kw: True
    repo.mark_campaign_run_message_sending = lambda *args, **kw: "owner_lost"
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1, launch_owner={"id": 1, "worker_id": "worker", "attempts": 1}))
    assert not result.ok and result.extra["owner_lost"]
    assert not renderer.calls
    assert not repo.update_campaign_run_status_calls


@pytest.mark.parametrize("preview", ["{broken", "[]", "null", "42"])
def test_invalid_schedule_preview_never_falls_back_to_live_rule(preview):
    repo = _FakeRepo()
    renderer = _FakeRenderer(None)
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(
        rule_id=1, run_type="scheduled",
        expected_schedule={"saved_post_id": 55, "show_seconds": 300, "preview_json": preview},
    ))
    assert not result.ok and result.extra["scheduled_snapshot_changed"]
    assert not repo.create_campaign_run_calls
    assert not renderer.calls


def test_legacy_schedule_preview_accepts_json_string():
    from app.repost_campaign_runtime_service import _scheduled_snapshot_matches

    expected = {"saved_post_id": 55, "show_seconds": 300, "preview_json": json.dumps({
        "main_target_id": "-1001", "main_target_thread_id": None, "ready_extra_targets": [],
    })}
    assert _scheduled_snapshot_matches(expected, saved_post_id=55, show_seconds=300,
        saved_post={"content_json": {"kind": "text"}},
        targets=[{"target_id": "-1001", "target_thread_id": None}])


def test_legacy_missing_topic_is_not_equivalent_to_explicit_null():
    from app.repost_campaign_runtime_service import _scheduled_snapshot_matches

    expected = {"saved_post_id": 55, "show_seconds": 60, "preview_json": {
        "main_target_id": "-1001", "ready_extra_targets": [],
    }}
    kwargs = dict(saved_post_id=55, show_seconds=60, saved_post={"content_json": {"kind": "text"}},
                  targets=[{"target_id": "-1001", "target_thread_id": None}])
    assert not _scheduled_snapshot_matches(expected, **kwargs)
    expected["preview_json"]["main_target_thread_id"] = None
    assert _scheduled_snapshot_matches(expected, **kwargs)


def test_owner_lost_during_claim_prevents_renderer():
    async def scenario():
        repo = _FakeRepo()
        event = asyncio.Event()
        cancelled = []
        def claim(*args, **kwargs):
            event.set()
            return True
        repo.mark_campaign_run_message_sending = claim
        repo.cancel_claimed_campaign_before_rpc = lambda mid: cancelled.append(mid) or True
        renderer = _FakeRenderer(None)
        runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
        result = await runtime._send_claimed(12, "-1001", None, {"kind": "text"}, owner_lost_event=event)
        assert result.method == "owner_lost"
        assert cancelled == [12]
        assert not renderer.calls
    asyncio.run(scenario())


def test_campaign_owner_guard_runs_at_publication_boundary():
    from app.send_intent import PublicationIntent, PublicationOwnerLost, observe_publication, publication_scope

    async def scenario():
        calls = []
        async def check():
            raise PublicationOwnerLost("lease expired")
        async def publish():
            calls.append("rpc")
        intent = PublicationIntent(None, "12", kind="campaign", before_publish=check)
        with publication_scope(intent):
            with pytest.raises(PublicationOwnerLost):
                await observe_publication(publish)
        assert calls == []
        assert not intent.possible_write
    asyncio.run(scenario())


def test_preview_runs_excluded_from_library_analytics():
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost", repost_campaign_saved_post_id=55),
                     saved_post={"content": {"kind":"text","text":"ad"}})
    repo._runs = [{"id":1,"saved_post_id":55,"report_json":{"preview_only":True}},
                  {"id":2,"saved_post_id":55,"run_type":"manual"}]
    repo._messages = [{"run_id":1,"send_status":"sent"},{"run_id":2,"send_status":"sent"}]
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=_FakeRenderer(None))
    result = asyncio.run(runtime.build_campaign_posts_library(rule_id=1))
    assert result["ok"]
    assert result["summary"]["runs_total"] == 1
    assert result["summary"]["placements_total"] == 1


def test_durable_resume_skips_confirmed_target_and_uses_approved_content():
    from app.repost_campaign_runtime_service import campaign_content_fingerprint

    content = {"kind":"text","text":"approved"}
    targets = [{"target_id":"-1001","target_kind":"main","target_thread_id":None},
               {"target_id":"-1002","target_kind":"extra","target_thread_id":42}]
    repo = _FakeRepo(rule=SimpleNamespace(mode="repost",repost_campaign_saved_post_id=999),
                     saved_post={"content_json":{"kind":"text","text":"edited"}})
    repo._run = {"id":101,"rule_id":1,"saved_post_id":55,"run_type":"scheduled","status":"sending",
                 "show_seconds":60,"targets_total":2,"report_json":{"execution_snapshot":{
                     "version":1,"content":content,"content_sha256":campaign_content_fingerprint({"content_json":content}),
                     "targets":targets}}}
    repo._messages = [{"id":12,**targets[0],"send_status":"sent","sent_message_id":123,"render_mode":"bot_api"},
                      {"id":13,**targets[1],"send_status":"pending","render_mode":"reserved"}]
    repo.renew_basic_campaign_run_owner = lambda **kw: True
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True,method="bot_api",kind="text",message_id=124))
    runtime = RepostCampaignRuntimeService(repo=repo,renderer=renderer)
    result = asyncio.run(runtime.launch_campaign_now(rule_id=1,run_type="scheduled",resume_run_id=101,
        launch_owner={"id":1,"worker_id":"new","locked_at":None}))
    assert result.ok and result.extra["campaign_run_id"]==101
    assert result.extra["targets_success"]==2
    assert not repo.create_campaign_run_calls
    assert len(renderer.calls)==1
    assert str(renderer.calls[0]["chat_id"])=="-1002"
    assert renderer.calls[0]["content"]==content
    assert [call[0] for call in repo.mark_campaign_run_message_sending_calls]==[13]
    assert repo.update_campaign_run_status_calls[-1][1]["status"]=="sent"


def test_reserved_run_avoids_redundant_per_target_lease_renewals():
    repo = _FakeRepo()
    renewals = []
    def renew(**kwargs):
        renewals.append(kwargs)
        return True
    repo.renew_basic_campaign_run_owner = renew
    renderer = _FakeRenderer(SavedPostRenderResult(ok=True, method="bot_api", kind="text", message_id=123))
    runtime = RepostCampaignRuntimeService(repo=repo, renderer=renderer)
    targets = [
        {"target_id": str(-1001-i), "target_kind": "main" if i == 0 else "extra", "target_thread_id": None}
        for i in range(3)
    ]
    result = asyncio.run(runtime._execute_reserved_campaign_run(
        rule_id=1, saved_post_id=55, run_id=101, run_type="manual", show_seconds=60,
        targets=targets, message_ids=[12, 13, 14], content={"kind": "text"},
        top_time_snapshot={"enabled": False, "seconds": 0},
        readiness={"will_send_total": 3, "will_skip_total": 0, "extra_ready": 2},
        manual_launch_policy=None, launch_owner={"id": 1, "worker_id": "w", "attempts": 1},
    ))
    assert result.ok
    assert len(renderer.calls) == 3
    assert len(repo.mark_campaign_run_message_sending_calls) == 3
    # Fake renderer does not enter the real publication fence. Only initial and
    # final synchronous renewals remain here; real RPCs retain their own fence.
    assert len(renewals) == 2
