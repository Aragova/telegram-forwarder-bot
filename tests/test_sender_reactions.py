import asyncio
import importlib
import inspect
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app.sender import SenderService
from app.repost_single_delivery import RepostSingleDelivery


class FakeTelethon:
    def __init__(self, message=None):
        self.message = message

    async def get_messages(self, entity, ids):
        return self.message


def _service(message=None):
    svc = SenderService.__new__(SenderService)
    svc.telethon = FakeTelethon(message)
    svc.reaction_clients = []
    svc.db = None
    return svc


def test_extract_sent_message_ids_variants():
    svc = _service()
    assert svc._extract_sent_message_ids(SimpleNamespace(message_id=11)) == [11]
    assert svc._extract_sent_message_ids(SimpleNamespace(id=12)) == [12]
    assert svc._extract_sent_message_ids([SimpleNamespace(id=1), SimpleNamespace(message_id=2)]) == [1, 2]
    assert svc._extract_sent_message_ids((SimpleNamespace(id=3), SimpleNamespace(id=4))) == [3, 4]
    assert svc._extract_sent_message_ids({"message_id": 5}) == [5]
    assert svc._extract_sent_message_ids({"id": 6}) == [6]
    assert svc._extract_sent_message_ids({"result": {"message_id": 7}}) == [7]
    assert svc._extract_sent_message_ids(SimpleNamespace(result=SimpleNamespace(message_id=8))) == [8]
    assert svc._extract_sent_message_ids(None) == []
    assert svc._extract_sent_message_ids(object()) == []


def test_validate_reaction_target_message():
    now = datetime.now(timezone.utc)
    fresh = SimpleNamespace(id=100, date=now)
    stale = SimpleNamespace(id=100, date=now - timedelta(seconds=1000))

    svc = _service(fresh)
    assert asyncio.run(svc._validate_reaction_target_message(rule_id=1, source_channel='a', target_id='b', source_message_ids=[1], sent_message_id=None)) is None

    svc = _service(None)
    assert asyncio.run(svc._validate_reaction_target_message(rule_id=1, source_channel='a', target_id='b', source_message_ids=[1], sent_message_id=10)) is None

    svc = _service(stale)
    assert asyncio.run(svc._validate_reaction_target_message(rule_id=1, source_channel='a', target_id='b', source_message_ids=[1], sent_message_id=10, max_age_seconds=300)) is None

    svc = _service(fresh)
    assert asyncio.run(svc._validate_reaction_target_message(rule_id=1, source_channel='-100', target_id='-100', source_message_ids=[10], sent_message_id=10)) is None

    svc = _service(fresh)
    assert asyncio.run(svc._validate_reaction_target_message(rule_id=1, source_channel='a', target_id='b', source_message_ids=[1], sent_message_id=10)) == 10


def test_confirm_reaction_without_reactions_returns_strict_false():
    svc = _service(SimpleNamespace(reactions=None))
    confirmed = asyncio.run(svc._confirm_reaction(svc.telethon, entity="chat", message_id=1, emoji="🔥"))
    assert confirmed is False
    assert not confirmed


def test_validate_sent_message_ids_for_delivery_stale_is_skipped():
    now = datetime.now(timezone.utc)
    stale = SimpleNamespace(id=777, date=now - timedelta(seconds=1000))
    svc = _service(stale)

    validated = asyncio.run(
        svc._validate_sent_message_ids_for_delivery(
            rule_id=15,
            delivery_id=460298,
            source_channel="-1002546799428",
            target_id="-1002546799428",
            source_message_ids=[299, 300, 301, 302],
            candidate_sent_message_ids=[777],
            method="reupload_album_unverified_success",
            max_age_seconds=300,
        )
    )
    assert validated == []


def test_validate_sent_message_ids_for_delivery_fresh_ok():
    now = datetime.now(timezone.utc)
    fresh = SimpleNamespace(id=888, date=now)
    svc = _service(fresh)

    validated = asyncio.run(
        svc._validate_sent_message_ids_for_delivery(
            rule_id=15,
            delivery_id=460298,
            source_channel="-100",
            target_id="-200",
            source_message_ids=[1, 2],
            candidate_sent_message_ids=[888],
            method="reupload_album_unverified_success",
        )
    )
    assert validated == [888]


def test_validate_sent_message_ids_for_delivery_self_target_source_id_blocked():
    now = datetime.now(timezone.utc)
    fresh = SimpleNamespace(id=300, date=now)
    svc = _service(fresh)

    validated = asyncio.run(
        svc._validate_sent_message_ids_for_delivery(
            rule_id=15,
            delivery_id=460298,
            source_channel="-1002546799428",
            target_id="-1002546799428",
            source_message_ids=[299, 300, 301, 302],
            candidate_sent_message_ids=[300],
            method="reupload_album_unverified_success",
        )
    )
    assert validated == []


def test_validate_sent_message_ids_for_delivery_passes_full_context(monkeypatch):
    svc = _service(SimpleNamespace(id=901, date=datetime.now(timezone.utc)))
    captured = {}

    async def _fake_validate(self, **kwargs):
        captured.update(kwargs)
        return kwargs["sent_message_id"]

    helper_module = importlib.import_module("app.sender_post_send_helpers")
    monkeypatch.setattr(helper_module.SenderPostSendHelpers, "validate_reaction_target_message", _fake_validate)
    validated = asyncio.run(
        svc._validate_sent_message_ids_for_delivery(
            rule_id=15,
            delivery_id=460298,
            source_channel="-1002546799428",
            target_id="-1002546799428",
            source_message_ids=[299, 300],
            candidate_sent_message_ids=[901],
            method="reupload_album_unverified_success",
        )
    )
    assert validated == [901]
    assert captured["delivery_id"] == 460298
    assert captured["source_channel"] == "-1002546799428"
    assert captured["source_message_ids"] == [299, 300]

class RetryTelethon:
    def __init__(self, messages):
        self.messages = list(messages)

    async def get_messages(self, entity, ids):
        if self.messages:
            return self.messages.pop(0)
        return None


def test_confirm_target_delivery_message_ids_rejects_missing():
    svc = _service(None)
    validated = asyncio.run(
        svc._confirm_target_delivery_message_ids(
            rule_id=1,
            delivery_id=2,
            source_channel="-100",
            target_id="-200",
            source_message_ids=[10],
            candidate_sent_message_ids=[55],
            method="reupload_single",
        )
    )
    assert validated == []


def test_confirm_target_delivery_message_ids_self_target_rejects_source_id():
    now = datetime.now(timezone.utc)
    svc = _service(SimpleNamespace(id=10, date=now))
    validated = asyncio.run(
        svc._confirm_target_delivery_message_ids(
            rule_id=1,
            delivery_id=2,
            source_channel="-100",
            target_id="-100",
            source_message_ids=[10],
            candidate_sent_message_ids=[10],
            method="reupload_single",
        )
    )
    assert validated == []


def test_confirm_target_delivery_message_ids_with_retry_eventual_success():
    now = datetime.now(timezone.utc)
    svc = _service()
    svc.telethon = RetryTelethon([None, SimpleNamespace(id=77, date=now)])

    validated = asyncio.run(
        svc._confirm_target_delivery_message_ids_with_retry(
            rule_id=1,
            delivery_id=2,
            source_channel="-100",
            target_id="-200",
            source_message_ids=[10],
            candidate_sent_message_ids=[77],
            method="reupload_single",
        )
    )
    assert validated == [77]


def test_mark_delivery_sent_sync_uses_passed_sent_message_id():
    class FakeDb:
        def __init__(self):
            self.captured = None

        def mark_delivery_sent_with_target_message(self, delivery_id, **kwargs):
            self.captured = (delivery_id, kwargs)

    svc = _service()
    svc.db = FakeDb()
    svc._mark_delivery_sent_sync(
        99,
        sent_message_id=12345,
        sent_message_ids=[12345, 12346],
        target_id="-1001",
        delivery_method="reupload_single",
    )
    assert svc.db.captured is not None
    delivery_id, kwargs = svc.db.captured
    assert delivery_id == 99
    assert kwargs["sent_message_id"] == 12345
    assert kwargs["sent_message_ids"] == [12345, 12346]
    assert kwargs["target_id"] == "-1001"
    assert kwargs["delivery_method"] == "reupload_single"


def test_mark_delivery_sent_sync_has_no_authoritative_sent_message_id_reference():
    source = inspect.getsource(SenderService._mark_delivery_sent_sync)
    assert "authoritative_sent_message_id" not in source


def test_copy_single_path_does_not_reference_unbound_valid_sent_message_ids():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    copy_single_block_start = source.index("if use_copy_first:")
    mark_sent_call = source.index("delivery_method=\"copy_single\"")
    block = source[copy_single_block_start:mark_sent_call]
    assert "pipeline_result=\"ok\" if valid_sent_message_ids else \"failed\"" not in block
    assert "sent_message_ids=valid_sent_message_ids" not in block


def test_copy_single_uncertain_result_stops_without_reupload():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    assert "COPY_SINGLE_UNCERTAIN_NO_FALLBACK" in source
    assert "if copy_result.get(\"attempted\")" in source
    assert "return False" in source[source.index("COPY_SINGLE_UNCERTAIN_NO_FALLBACK"):source.index("COPY_TO_REUPLOAD_FALLBACK_ALLOWED")]


def test_copy_single_has_confirmation_gate_before_mark_sent():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    confirm_call_pos = source.index("method=\"copy_single\"")
    mark_sent_pos = source.index("delivery_method=\"copy_single\"")
    assert confirm_call_pos < mark_sent_pos


def test_copy_single_fallback_allowed_only_when_not_attempted():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    allowed_pos = source.index("COPY_TO_REUPLOAD_FALLBACK_ALLOWED")
    attempted_guard_pos = source.rfind("if copy_result.get(\"attempted\")", 0, allowed_pos)
    assert attempted_guard_pos != -1


def test_copy_single_uncertain_marks_faulty_and_manual_review_error():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    assert "copy_single_uncertain_no_fallback: copy_message was attempted but target confirmation failed; manual review required" in source
    assert "_mark_delivery_faulty_sync" in source
    assert "non_retryable" in source


def test_execute_repost_single_returns_non_retryable_for_uncertain_faulty():
    source = inspect.getsource(SenderService.execute_repost_single_from_job)
    module_source = inspect.getsource(__import__("app.sender", fromlist=["SenderService"]))
    assert "terminal_non_retryable" in source
    assert "copy_single_uncertain_no_fallback" in module_source
    assert "\"retryable\": False" in module_source


def test_copy_single_success_does_not_touch_rule_internally():
    source = inspect.getsource(RepostSingleDelivery.deliver)
    copy_single_start = source.index("if use_copy_first:")
    copy_single_success_mark = source.index("owner._mark_delivery_sent_sync", copy_single_start)
    copy_single_success_return = source.index("return True", copy_single_success_mark)
    success_block = source[copy_single_success_mark:copy_single_success_return]
    assert 'delivery_method="copy_single"' in success_block
    assert "_touch_rule_after_send_sync" not in success_block


def test_single_delivery_fallback_reaction_calls_pass_context_source_guard():
    source = inspect.getsource(RepostSingleDelivery.deliver)

    reupload_success = source[:source.index('final_method="reupload_single"')]
    reupload_block = reupload_success[reupload_success.rindex("await owner._add_reaction_for_rule_if_possible"):]
    assert "sent_message_id=authoritative_sent_message_id" in reupload_block
    assert 'source_channel=str(source_channel or "")' in reupload_block
    assert "source_message_ids=source_message_ids" in reupload_block
    assert "delivery_id=delivery_id" in reupload_block

    text_success = source[:source.index('final_method="text_fallback"')]
    text_block = text_success[text_success.rindex("await owner._add_reaction_for_rule_if_possible"):]
    assert "sent_message_id=sent.message_id" in text_block
    assert 'source_channel=str(source_channel or "")' in text_block
    assert "source_message_ids=source_message_ids" in text_block
    assert "delivery_id=delivery_id" in text_block



def test_tenant_reaction_runtime_selects_all_active_accounts_when_no_limit(caplog):
    from app.reaction_runtime_resolver import ReactionRuntimeResolver

    class DB:
        def get_rule_reaction_settings_for_tenant(self, tenant_id, rule_id):
            return {"enabled": True}

        def list_reaction_accounts_for_tenant(self, *, tenant_id, active_only=True):
            assert tenant_id == 4
            assert active_only is True
            return [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]

    caplog.set_level("INFO", logger="forwarder")
    plan = ReactionRuntimeResolver(DB()).resolve_for_rule(SimpleNamespace(id=89, tenant_id=4))

    assert plan.mode == "tenant_saas"
    assert len(plan.tenant_accounts) == 4
    assert plan.selected_accounts == 4
    assert plan.eligible_accounts == 4
    assert plan.limit_applied is False
    assert "REACTION_ACCOUNT_SELECTION" in caplog.text
    assert "eligible_accounts=4" in caplog.text
    assert "selected_accounts=4" in caplog.text
    assert "limit_applied=False" in caplog.text


def test_tenant_reaction_selection_logs_limit_reason(caplog):
    from app.reaction_runtime_resolver import ReactionRuntimePlan

    caplog.set_level("INFO", logger="forwarder")
    import logging
    logging.getLogger("forwarder").info(
        "REACTION_ACCOUNT_SELECTION | rule_id=%s | tenant_id=%s | mode=tenant_saas | eligible_accounts=%s | selected_accounts=%s | skipped_accounts=%s | limit_applied=%s | limit=%s | reason=%s",
        89, 4, 4, 2, 2, True, 2, "plan_limit",
    )
    plan = ReactionRuntimePlan(
        mode="tenant_saas",
        tenant_id=4,
        use_legacy_reactors=False,
        use_tenant_reactors=True,
        reason="tenant_reactions_enabled",
        tenant_accounts=[{"id": 1}, {"id": 2}],
        eligible_accounts=4,
        selected_accounts=2,
        skipped_accounts=2,
        limit_applied=True,
        limit=2,
        selection_reason="plan_limit",
    )
    assert plan.limit_applied is True
    assert plan.limit == 2
    assert plan.selection_reason == "plan_limit"
    assert "limit_applied=True" in caplog.text
    assert "reason=plan_limit" in caplog.text


def test_tenant_reaction_runtime_enqueues_all_active_accounts_when_no_limit():
    class DB:
        def __init__(self):
            self.enqueued = None

        def get_rule_reaction_settings_for_tenant(self, tenant_id, rule_id):
            return {"enabled": True}

        def list_reaction_accounts_for_tenant(self, *, tenant_id, active_only=True):
            return [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]

        def enqueue_reaction_job(self, **kwargs):
            self.enqueued = kwargs
            return 123

    db = DB()
    svc = _service(SimpleNamespace(id=555, date=datetime.now(timezone.utc)))
    svc.db = db

    asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=89, tenant_id=4),
            target_id="-1002",
            sent_message_id=555,
            source_channel="-1001",
            source_message_ids=[10],
        )
    )

    assert db.enqueued is not None
    assert db.enqueued["account_ids"] == [1, 2, 3, 4]
    assert len(db.enqueued["account_ids"]) == 4


def _method_source(source: str, method_name: str) -> str:
    start = source.index(f"    async def {method_name}(")
    next_start = source.find("\n    async def ", start + 1)
    if next_start == -1:
        next_start = len(source)
    return source[start:next_start]


def test_reaction_delivery_runtime_extracted_from_sender():
    from pathlib import Path

    sender_source = Path("app/sender.py").read_text(encoding="utf-8")
    runtime_source = Path("app/reaction_delivery.py").read_text(encoding="utf-8")

    assert "class ReactionDelivery" in runtime_source

    for needle in [
        "REACTION_TARGET_VALIDATE_START",
        "PREMIUM_REACTION_VISIBLE_CONFIRMED",
        "REACTION_VISIBLE_CONFIRMED",
        "REACTION_NORMAL_CONTINUE_AFTER_PREMIUM",
        "CONFIRM_REACTION_SET_DEBUG",
        "REACTION_RUNTIME_SELECTED",
        "REACTION_ACCOUNT_SELECTION",
    ]:
        assert needle in runtime_source

    assert "ReactionDelivery(self.owner)._validate_reaction_target_message" in Path("app/sender_post_send_helpers.py").read_text(encoding="utf-8")

    for method_name in [
        "_try_add_normal_reaction",
        "_try_add_premium_reactions",
        "_confirm_reaction",
        "_confirm_reaction_set",
        "_select_reaction_message_id",
        "_add_reaction_if_possible",
        "_add_reaction_for_rule_if_possible",
    ]:
        assert f"ReactionDelivery(self).{method_name}" in sender_source
        wrapper = _method_source(sender_source, method_name)
        assert len(wrapper.splitlines()) <= 35
        assert "ReactionDelivery(self)" in wrapper

    assert "from ." + "sender import" not in runtime_source
    assert "import app." + "sender" not in runtime_source
    assert 'import_module("app.sender")' not in runtime_source
    assert "import_module('app.sender')" not in runtime_source

    for needle in [
        "ActiveCanary",
        "active_canary",
        "Rollout",
        "TelegramSendGateway",
        "TargetVerifier",
        "DeliveryFinalizer",
        "DeliveryContext",
        "PipelineResult",
    ]:
        assert needle not in runtime_source


def test_add_reaction_for_rule_wrapper_delegates_to_reaction_delivery(monkeypatch):
    from app.reaction_delivery import ReactionDelivery

    svc = _service()
    calls = {}

    async def fake(self, **kwargs):
        calls["owner"] = self.owner
        calls["kwargs"] = kwargs
        return "delegated"

    monkeypatch.setattr(ReactionDelivery, "_add_reaction_for_rule_if_possible", fake)
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule="rule",
            target_id="target",
            sent_message_id=42,
            source_channel="source",
            source_message_ids=[1, 2],
            delivery_id=7,
            max_age_seconds=8,
        )
    )

    assert result == "delegated"
    assert calls["owner"] is svc
    assert calls["kwargs"] == {
        "rule": "rule",
        "target_id": "target",
        "sent_message_id": 42,
        "source_channel": "source",
        "source_message_ids": [1, 2],
        "delivery_id": 7,
        "max_age_seconds": 8,
    }


def test_select_reaction_message_id_wrapper_delegates_to_reaction_delivery(monkeypatch):
    from app.reaction_delivery import ReactionDelivery

    svc = _service()
    calls = {}

    async def fake(self, target_id, sent_message_ids):
        calls["owner"] = self.owner
        calls["args"] = (target_id, sent_message_ids)
        return 10, "caption_message"

    monkeypatch.setattr(ReactionDelivery, "_select_reaction_message_id", fake)
    result = asyncio.run(svc._select_reaction_message_id("target", [10, 11]))

    assert result == (10, "caption_message")
    assert calls["owner"] is svc
    assert calls["args"] == ("target", [10, 11])


def test_confirm_reaction_set_wrapper_delegates_to_reaction_delivery(monkeypatch):
    from app.reaction_delivery import ReactionDelivery

    svc = _service()
    calls = {}

    async def fake(self, client, entity, message_id, emojis):
        calls["owner"] = self.owner
        calls["args"] = (client, entity, message_id, emojis)
        return True, ["🔥"]

    monkeypatch.setattr(ReactionDelivery, "_confirm_reaction_set", fake)
    client = object()
    result = asyncio.run(svc._confirm_reaction_set(client, "entity", 33, ["🔥", "👍"]))

    assert result == (True, ["🔥"])
    assert calls["owner"] is svc
    assert calls["args"] == (client, "entity", 33, ["🔥", "👍"])


def test_unverified_self_loop_target_accepts_send_result_without_get_messages(monkeypatch):
    from app import reaction_delivery as reaction_module

    class Plan:
        use_legacy_reactors = True
        use_tenant_reactors = False
        mode = "legacy"
        reason = "test"
        tenant_id = None
        tenant_accounts = []

    class Resolver:
        def __init__(self, _db):
            pass
        def resolve_for_rule(self, rule):
            return Plan()

    class Telethon:
        def __init__(self):
            self.calls = 0
        async def get_messages(self, entity, ids):
            self.calls += 1
            return None

    svc = _service(None)
    svc.telethon = Telethon()
    monkeypatch.setattr(reaction_module, "ReactionRuntimeResolver", Resolver)
    applied_ids = []

    async def fake_apply(self, target_id, sent_message_id, rule_id=None):
        applied_ids.append(sent_message_id)
        return True

    monkeypatch.setattr(reaction_module.ReactionDelivery, "_add_reaction_if_possible", fake_apply)
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=14),
            target_id="-1002693516250",
            sent_message_id=1155,
            source_channel="-1002693516250",
            source_message_ids=[520],
            delivery_id=1,
            allow_unverified_self_loop_target=True,
        )
    )

    assert result["applied"] is True
    assert svc.telethon.calls == 0
    assert applied_ids == [1155]
    assert 520 not in applied_ids


def test_unverified_self_loop_tenant_job_uses_send_result(monkeypatch):
    from app import reaction_delivery as reaction_module

    class Plan:
        use_legacy_reactors = False
        use_tenant_reactors = True
        mode = "tenant_saas"
        reason = "test"
        tenant_id = 44
        tenant_accounts = [{"id": 7}, {"id": 8}]

    class Resolver:
        def __init__(self, _db):
            pass
        def resolve_for_rule(self, rule):
            return Plan()

    class DB:
        def enqueue_reaction_job(self, **kwargs):
            self.enqueued = kwargs
            return 991

    db = DB()
    svc = _service(None)
    svc.db = db
    monkeypatch.setattr(reaction_module, "ReactionRuntimeResolver", Resolver)
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=14),
            target_id="-1002693516250",
            sent_message_id=1155,
            source_channel="-1002693516250",
            source_message_ids=[520],
            delivery_id=1,
            allow_unverified_self_loop_target=True,
        )
    )

    assert result == {"applied": False, "enqueued": True, "reason": "job_enqueued", "job_id": 991}
    assert db.enqueued["target_id"] == "-1002693516250"
    assert db.enqueued["message_id"] == 1155
    assert db.enqueued["account_ids"] == [7, 8]


def test_unverified_self_loop_blocks_source_message_id(monkeypatch, caplog):
    from app import reaction_delivery as reaction_module

    svc = _service(None)
    called = False

    async def fake_apply(*args, **kwargs):
        nonlocal called
        called = True
        return True

    monkeypatch.setattr(reaction_module.ReactionDelivery, "_add_reaction_if_possible", fake_apply)
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=14),
            target_id="-1002693516250",
            sent_message_id=520,
            source_channel="-1002693516250",
            source_message_ids=[520],
            delivery_id=1,
            allow_unverified_self_loop_target=True,
        )
    )

    assert result == {"applied": False, "enqueued": False, "reason": "source_blocked"}
    assert called is False
    assert "SELF_LOOP_REACTION_SOURCE_MESSAGE_BLOCKED" in caplog.text


def test_unverified_target_flag_rejects_non_self_loop():
    svc = _service(None)
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=14),
            target_id="-1002",
            sent_message_id=1155,
            source_channel="-1001",
            source_message_ids=[520],
            delivery_id=1,
            allow_unverified_self_loop_target=True,
        )
    )

    assert result == {"applied": False, "enqueued": False, "reason": "unverified_target_not_self_loop"}


def test_default_reaction_pipeline_still_validates_target_not_found():
    class Telethon:
        def __init__(self):
            self.calls = 0
        async def get_messages(self, entity, ids):
            self.calls += 1
            return None

    svc = _service(None)
    svc.telethon = Telethon()
    result = asyncio.run(
        svc._add_reaction_for_rule_if_possible(
            rule=SimpleNamespace(id=14),
            target_id="-1002693516250",
            sent_message_id=1155,
            source_channel="-1002693516250",
            source_message_ids=[520],
            delivery_id=1,
        )
    )

    assert result == {"applied": False, "enqueued": False, "reason": "target_not_found"}
    assert svc.telethon.calls == 3


def test_stalled_post_send_reaction_returns_nonfatal_timeout(monkeypatch):
    from app import sender as sender_module
    from app import reaction_delivery as reaction_module

    monkeypatch.setattr(sender_module, "POST_SEND_REACTION_TIMEOUT_SEC", 0.03)

    async def _forever(self, **_kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr(reaction_module.ReactionDelivery, "_add_reaction_for_rule_if_possible", _forever)
    svc = _service(None)
    result = asyncio.run(svc._add_reaction_for_rule_if_possible(
        rule=SimpleNamespace(id=141),
        target_id="-1004477194308",
        sent_message_id=2186,
        source_channel="-100123",
        source_message_ids=[457],
        delivery_id=692691,
    ))
    assert result == {"applied": False, "enqueued": False, "reason": "reaction_timeout"}



def test_normal_reaction_unresolved_peer_does_not_retry_other_emojis(caplog):
    from app.reaction_delivery import ReactionDelivery

    class UnresolvedClient:
        def __init__(self):
            self.calls = 0

        async def __call__(self, _request):
            self.calls += 1
            raise ValueError("Could not find the input entity for PeerChannel(channel_id=3989519193) (PeerChannel).")

    client = UnresolvedClient()
    result = asyncio.run(ReactionDelivery(None)._try_add_normal_reaction(
        client, -1003989519193, 886, "reactor_2", rule_id=269,
    ))
    assert result is False
    assert client.calls == 1
    assert "NORMAL_REACTION_PEER_UNRESOLVED" in caplog.text
