import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from app.repost_album_delivery import RepostAlbumDelivery
from app.repost_single_delivery import RepostSingleDelivery


class _Repo:
    def __init__(self):
        self.accepted = []

    def log_delivery_event(self, **_kwargs):
        return None

    def mark_delivery_attempt_accepted(self, key, **kwargs):
        self.accepted.append((key, kwargs))

    def mark_delivery_attempt_failed(self, key, **kwargs):
        return True


class _Bot:
    def __init__(self):
        self.send_message = AsyncMock(return_value=SimpleNamespace(message_id=999))


class _SingleOwner:
    def __init__(self, *, self_loop=True, use_copy_first=False, verify_ids=None, reupload_id=777, copy_result=None):
        self.db = _Repo()
        self.bot = _Bot()
        self.self_loop = self_loop
        self.strategy = {"configured_mode": "auto", "requires_builder": not use_copy_first, "use_copy_first": use_copy_first}
        self.verify_ids = verify_ids if verify_ids is not None else [777]
        self.copy_single = AsyncMock(return_value=copy_result or {"raw_result": None, "sent_ids": [], "attempted": False})
        self.fetch_message = AsyncMock(return_value=SimpleNamespace(raw_text="caption", text="caption", message="caption", entities=[], media=object(), date=None))
        self.reupload_message = AsyncMock(return_value=reupload_id)
        self.mark_delivery_sent = Mock()
        self.mark_faulty = Mock()
        self.final_success = AsyncMock()
        self.final_failure = AsyncMock()
        self.pipeline_step = AsyncMock()
        self.reaction = AsyncMock(return_value=True)

    def _get_post_id_by_delivery_sync(self, delivery_id): return int(delivery_id) + 100
    def _resolve_repost_caption_delivery_strategy_sync(self, **_kwargs): return dict(self.strategy)
    def _is_self_loop_rule(self, _rule): return self.self_loop
    async def _copy_single_via_bot(self, *args, **kwargs): return await self.copy_single(*args, **kwargs)
    async def _fetch_message(self, *args, **kwargs): return await self.fetch_message(*args, **kwargs)
    async def _reupload_message(self, *args, **kwargs): return await self.reupload_message(*args, **kwargs)
    async def _confirm_target_delivery_message_ids_with_retry(self, **_kwargs): return self.verify_ids
    async def _log_delivery_pipeline_step(self, **kwargs): await self.pipeline_step(**kwargs)
    async def _log_delivery_final_success(self, **kwargs): await self.final_success(**kwargs)
    async def _log_delivery_final_failure(self, **kwargs): await self.final_failure(**kwargs)
    async def _add_reaction_for_rule_if_possible(self, **kwargs): return await self.reaction(**kwargs)
    async def _run_post_send_step_safe(self, *, coro_factory, **_kwargs):
        return {"ok": True, "result": await coro_factory()}
    def _get_post_row_for_rule_message_sync(self, *_args): return {"content_json": {"text": "caption", "entities": [], "has_media": True}}
    def _content_from_message_or_post(self, **_kwargs): return {"text": "caption", "entities": [], "has_media": True}
    def _content_requires_builder(self, _content): return False
    def _build_text_and_entities_from_content(self, content): return content.get("text") or "", []
    def _mark_delivery_sent_sync(self, *args, **kwargs): self.mark_delivery_sent(*args, **kwargs)
    def _mark_delivery_faulty_sync(self, *args, **kwargs): self.mark_faulty(*args, **kwargs)


def _deliver_single(owner):
    return asyncio.run(RepostSingleDelivery(owner).deliver(SimpleNamespace(id=14), 123, 469, "-1001", "-1001", None, idempotency_key="k1"))


def test_builder_first_self_loop_reuploads_new_post():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[777])
    assert _deliver_single(owner) is True
    owner.reupload_message.assert_called_once()
    owner.bot.send_message.assert_not_called()
    assert owner.mark_delivery_sent.call_args.kwargs["sent_message_id"] == 777
    assert owner.mark_delivery_sent.call_args.kwargs["delivery_method"] == "reupload_single"
    assert owner.final_success.call_args.kwargs["final_method"] == "reupload_single"


def test_copy_first_self_loop_copies_new_post_without_reupload():
    owner = _SingleOwner(self_loop=True, use_copy_first=True, verify_ids=[700], copy_result={"raw_result": None, "sent_ids": [700], "attempted": True})
    assert _deliver_single(owner) is True
    owner.copy_single.assert_called_once()
    owner.reupload_message.assert_not_called()
    assert owner.mark_delivery_sent.call_args.kwargs["sent_message_id"] == 700


def test_self_loop_copy_explicit_failure_allows_one_reupload():
    owner = _SingleOwner(self_loop=True, use_copy_first=True, verify_ids=[777], copy_result={"raw_result": None, "sent_ids": [], "attempted": True, "definitely_rejected": True, "error_text": "boom"})
    assert _deliver_single(owner) is True
    owner.copy_single.assert_called_once()
    owner.reupload_message.assert_called_once()
    owner.bot.send_message.assert_not_called()
    assert owner.mark_delivery_sent.call_args.kwargs["sent_message_id"] == 777



def test_self_loop_ambiguous_copy_does_not_trigger_second_send():
    owner = _SingleOwner(
        self_loop=True,
        use_copy_first=True,
        copy_result={
            "raw_result": None,
            "sent_ids": [],
            "attempted": True,
            "error_text": "ConnectionResetError after copyMessage",
        },
    )
    assert _deliver_single(owner) is False
    owner.copy_single.assert_called_once()
    owner.reupload_message.assert_not_called()
    owner.bot.send_message.assert_not_called()
    owner.mark_faulty.assert_called_once()


def test_non_self_loop_attempted_copy_with_error_does_not_reupload():
    owner = _SingleOwner(
        self_loop=False,
        use_copy_first=True,
        copy_result={
            "raw_result": None,
            "sent_ids": [],
            "attempted": True,
            "error_text": "network error",
        },
    )

    assert _deliver_single(owner) is False

    owner.copy_single.assert_called_once()
    owner.reupload_message.assert_not_called()
    owner.bot.send_message.assert_not_called()
    owner.mark_faulty.assert_called_once()
    owner.final_failure.assert_called_once()
    assert owner.final_failure.call_args.kwargs["final_method"] == "copy_single_uncertain_no_fallback"

def test_reupload_returned_id_verification_failed_never_marks_self_loop_sent():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[], reupload_id=1147)
    assert _deliver_single(owner) is False
    owner.reupload_message.assert_called_once()
    owner.bot.send_message.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()
    owner.final_success.assert_not_called()
    owner.reaction.assert_not_called()
    owner.mark_faulty.assert_called_once()
    assert "accepted_unverified_no_resend" in owner.mark_faulty.call_args.args[1]
    assert owner.db.accepted[-1][1]["sent_message_ids"] == [1147]


def test_reupload_fully_failed_self_loop_no_text_fallback_no_mark_sent():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[], reupload_id=None)
    assert _deliver_single(owner) is False
    owner.bot.send_message.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()


def test_reaction_uses_new_id():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[777])
    assert _deliver_single(owner) is True
    assert owner.reaction.call_args.kwargs["sent_message_id"] == 777


class _AlbumOwner:
    def __init__(self, *, verify_ok=True):
        self.db = _Repo()
        self.verify_ok = verify_ok
        self.copy_album = AsyncMock(return_value={"ok": False, "sent_count": 0, "error_text": "copy failed"})
        self.reupload_album = AsyncMock(return_value={"ok": True, "sent_message_id": 100, "sent_message_ids": [100, 101, 102], "sent_count": 3})
        self.fetch_album = AsyncMock(return_value=[SimpleNamespace(id=10), SimpleNamespace(id=11), SimpleNamespace(id=12)])
        self.mark_album = Mock()
        self.mark_faulty = Mock()
        self.mark_many = Mock()
        self.final_success = AsyncMock()
        self.pipeline_step = AsyncMock()
        self.reaction = AsyncMock(return_value=True)

    def _resolve_repost_caption_delivery_strategy_sync(self, **_kwargs): return {"configured_mode": "auto", "requires_builder": True, "use_copy_first": False}
    def _is_self_loop_rule(self, _rule): return True
    async def _copy_album_via_bot(self, *args, **kwargs): return await self.copy_album(*args, **kwargs)
    async def _reupload_album(self, *args, **kwargs): return await self.reupload_album(*args, **kwargs)
    async def _fetch_album_messages(self, *args, **kwargs): return await self.fetch_album(*args, **kwargs)
    async def _verify_album_delivery(self, **_kwargs): return {"ok": self.verify_ok, "sent_message_ids": [100, 101, 102], "first_message_id": 100}
    async def _add_reaction_for_rule_if_possible(self, **kwargs): return await self.reaction(**kwargs)
    async def _log_delivery_final_success(self, **kwargs): await self.final_success(**kwargs)
    async def _log_delivery_final_failure(self, **kwargs): await self.final_failure(**kwargs)
    async def _log_delivery_pipeline_step(self, **kwargs): await self.pipeline_step(**kwargs)
    def _content_from_message_or_post(self, **_kwargs): return {"text": "", "entities": []}
    def _get_album_primary_text(self, *_args, **_kwargs): return ""
    def _caption_entity_counts(self, _entities): return {}
    def _log_caption_entity_inventory(self, **_kwargs): return None
    def _serialize_pipeline_verify_result(self, value): return value
    async def _select_reaction_message_id(self, target_id, sent_message_ids): return (sent_message_ids[0] if sent_message_ids else None), "first"
    def _mark_album_deliveries_sent_sync(self, *args, **kwargs): self.mark_album(*args, **kwargs)
    def _mark_many_deliveries_sent_sync(self, *args, **kwargs): self.mark_many(*args, **kwargs)
    def _mark_delivery_faulty_sync(self, *args, **kwargs): self.mark_faulty(*args, **kwargs)


def _deliver_album(owner):
    rows = [{"delivery_id": 100, "message_id": 10}, {"delivery_id": 101, "message_id": 11}, {"delivery_id": 102, "message_id": 12}]
    return asyncio.run(RepostAlbumDelivery(owner).deliver(SimpleNamespace(id=14), rows, "-1001", "-1001", None, idempotency_key="ka"))


def test_album_self_loop_sends_exactly_one_new_album():
    owner = _AlbumOwner(verify_ok=True)
    assert _deliver_album(owner) is True
    owner.reupload_album.assert_called_once()
    owner.mark_album.assert_called_once()
    assert owner.mark_album.call_args.kwargs["sent_message_ids"] == [100, 101, 102]
    assert owner.mark_album.call_args.kwargs["delivery_method"] == "reupload_album_verified"
    assert owner.final_success.call_args.kwargs["sent_message_ids"] == [100, 101, 102]


def test_album_self_loop_unverified_never_marks_sent_or_reacts():
    owner = _AlbumOwner(verify_ok=False)
    assert _deliver_album(owner) is False
    owner.reupload_album.assert_called_once()
    owner.mark_album.assert_not_called()
    owner.final_success.assert_not_called()
    owner.reaction.assert_not_called()
    assert owner.mark_faulty.call_count == 3
    assert all(
        "accepted_unverified" in call.args[1]
        for call in owner.mark_faulty.call_args_list
    )


def test_no_runtime_self_loop_noop_strings_in_app():
    from pathlib import Path
    runtime_sources = "\n".join(p.read_text() for p in Path("app").rglob("*.py"))
    assert "self_loop_noop_single" not in runtime_sources
    assert "self_loop_noop_album" not in runtime_sources
    assert "action=noop_mark_sent" not in runtime_sources


def test_verified_self_loop_reaction_goes_to_new_id_not_source():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[777], reupload_id=777)
    assert _deliver_single(owner) is True
    assert owner.reaction.call_args.kwargs["sent_message_id"] == 777
    assert all(call.kwargs.get("sent_message_id") != 469 for call in owner.reaction.call_args_list)


def test_accepted_unverified_self_loop_has_no_reaction_and_no_second_send():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[], reupload_id=1147)
    assert _deliver_single(owner) is False
    assert owner.reupload_message.call_count == 1
    owner.bot.send_message.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()
    owner.reaction.assert_not_called()
    owner.mark_faulty.assert_called_once()


def test_copy_first_reaction_goes_to_copy_result_new_id():
    owner = _SingleOwner(self_loop=True, use_copy_first=True, verify_ids=[700], copy_result={"raw_result": None, "sent_ids": [700], "attempted": True})
    assert _deliver_single(owner) is True
    assert owner.reaction.call_args.kwargs["sent_message_id"] == 700


def test_self_loop_source_target_id_collision_blocks_mark_sent_and_reaction(caplog):
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[469], reupload_id=469)
    assert _deliver_single(owner) is False
    owner.reaction.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()
    owner.mark_faulty.assert_called_once()
    assert "SELF_LOOP_SENT_ID_COLLISION" in caplog.text


def test_album_reaction_uses_new_target_id_not_source():
    owner = _AlbumOwner(verify_ok=True)
    assert _deliver_album(owner) is True
    assert owner.reaction.call_args.kwargs["sent_message_id"] in [100, 101, 102]
    assert owner.reaction.call_args.kwargs["sent_message_id"] not in [10, 11, 12]
    if owner.mark_album.call_args.kwargs["delivery_method"] == "reupload_album_self_loop_unverified":
        assert owner.reaction.call_args.kwargs["allow_unverified_self_loop_target"] is True


def test_self_loop_reaction_failure_is_non_fatal_no_fallback():
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[777], reupload_id=777)
    owner.reaction = AsyncMock(side_effect=RuntimeError("reaction api down"))
    assert _deliver_single(owner) is True
    owner.reupload_message.assert_called_once()
    owner.bot.send_message.assert_not_called()
    assert owner.mark_delivery_sent.call_args.kwargs["sent_message_id"] == 777


def test_unverified_self_loop_skips_reaction_even_when_reactor_available(caplog):
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[], reupload_id=1147)
    owner.reaction = AsyncMock(return_value={"applied": True})

    assert _deliver_single(owner) is False

    owner.reupload_message.assert_called_once()
    owner.bot.send_message.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()
    owner.reaction.assert_not_called()
    assert "SELF_LOOP_SINGLE_UNVERIFIED" in caplog.text


def test_reaction_target_not_found_retries_then_applies_to_new_id(monkeypatch):
    import datetime
    from app import reaction_delivery as reaction_module
    from app.reaction_delivery import ReactionDelivery

    class _Plan:
        use_legacy_reactors = True
        use_tenant_reactors = False
        mode = "legacy"
        reason = "test"
        tenant_id = None
        tenant_accounts = []

    class _Resolver:
        def __init__(self, _db): pass
        def resolve_for_rule(self, _rule): return _Plan()

    class _Telethon:
        def __init__(self): self.calls = []
        async def get_messages(self, entity, ids):
            self.calls.append((entity, ids))
            if len(self.calls) == 1:
                return None
            return SimpleNamespace(id=ids, date=datetime.datetime.now(datetime.UTC))

    owner = SimpleNamespace(db=SimpleNamespace(), telethon=_Telethon(), reaction_clients=[])
    delivery = ReactionDelivery(owner)
    applied = AsyncMock(return_value=True)
    monkeypatch.setattr(reaction_module, "ReactionRuntimeResolver", _Resolver)
    monkeypatch.setattr(delivery, "_add_reaction_if_possible", applied)

    result = asyncio.run(delivery._add_reaction_for_rule_if_possible(
        rule=SimpleNamespace(id=14),
        target_id="-1001",
        sent_message_id=777,
        source_channel="-1001",
        source_message_ids=[469],
        delivery_id=123,
    ))

    assert result["applied"] is True
    assert len(owner.telethon.calls) == 2
    assert all(call[1] == 777 for call in owner.telethon.calls)
    applied.assert_awaited_once_with("-1001", 777, rule_id=14)


def test_validation_none_does_not_log_self_loop_applied_or_react_to_source(caplog):
    owner = _SingleOwner(self_loop=True, use_copy_first=False, verify_ids=[777], reupload_id=777)
    owner.reaction = AsyncMock(return_value={"applied": False, "enqueued": False, "reason": "target_not_found"})

    assert _deliver_single(owner) is True

    assert owner.reaction.call_args.kwargs["sent_message_id"] == 777
    assert all(call.kwargs.get("sent_message_id") != 469 for call in owner.reaction.call_args_list)
    assert "SELF_LOOP_REACTION_APPLIED" not in caplog.text



def test_repost_document_invalid_keeps_primary_error_without_verification_or_text_fallback():
    from app.telethon_authoritative_resolver import telethon_not_attempted

    reason = "repost_original_document_invalid_non_retryable"
    owner = _SingleOwner(self_loop=False, reupload_id=telethon_not_attempted(reason))
    owner._confirm_target_delivery_message_ids_with_retry = AsyncMock(side_effect=AssertionError("no publication to verify"))
    assert _deliver_single(owner) is False
    owner.mark_faulty.assert_called_once_with(123, reason)
    owner.mark_delivery_sent.assert_not_called()
    owner.bot.send_message.assert_not_called()
    owner.reaction.assert_not_called()
    owner._confirm_target_delivery_message_ids_with_retry.assert_not_called()



def test_document_rejection_survives_diagnostic_failure():
    from app.telethon_authoritative_resolver import telethon_not_attempted

    reason = "repost_original_document_invalid_non_retryable"
    owner = _SingleOwner(self_loop=False, reupload_id=telethon_not_attempted(reason))

    async def audit(**kwargs):
        if kwargs.get("pipeline_stage") == "reupload_single_original_media_rejected":
            owner.mark_faulty.assert_called_once_with(123, reason)
            raise RuntimeError("audit unavailable")

    owner._log_delivery_pipeline_step = audit
    assert _deliver_single(owner) is False
    owner.mark_faulty.assert_called_once_with(123, reason)
    owner.reupload_message.assert_awaited_once()
    owner.bot.send_message.assert_not_called()



def test_album_terminal_fence_survives_second_delivery_write_failure():
    import pytest
    from app.sender import SenderService

    reason = "repost_original_document_invalid_non_retryable"
    ids = [100, 101, 102]

    class Repo(_Repo):
        def __init__(self):
            super().__init__()
            self.attempts = {}
            self.rows = {i: {"status": "processing"} for i in ids}

        def get_delivery_attempt_by_idempotency_key(self, key):
            return self.attempts.get(key)

        def create_delivery_attempt(self, **kwargs):
            self.attempts.setdefault(kwargs["idempotency_key"], {
                "status": kwargs["status"],
                "source_message_ids_json": kwargs["source_message_ids"],
            })
            return 1

        def mark_delivery_attempt_sending(self, key, **kwargs):
            assert self.attempts[key]["status"] == "created"
            self.attempts[key]["status"] = "sending"
            return True

        def mark_delivery_attempt_failed(self, key, *, status, error_text):
            attempt = self.attempts[key]
            if attempt.get("error_text") == reason:
                return False
            attempt.update(status=status, error_text=error_text)
            return True

        def get_rule(self, rule_id):
            return SimpleNamespace(id=rule_id)

        def get_processing_album_for_rule(self, *args):
            return [{"delivery_id": i, "message_id": i - 90} for i in ids
                    if self.rows[i]["status"] == "processing"]

        def get_delivery(self, delivery_id):
            return self.rows[delivery_id]

        def mark_delivery_faulty_if_attempt_unverified(self, delivery_id, key, error_text):
            assert self.attempts[key]["error_text"] == reason
            self.rows[delivery_id].update(status="faulty", error_text=error_text)
            return True

    repo = Repo()
    owner = _AlbumOwner()
    owner.db = repo
    owner._is_self_loop_rule = lambda rule: False
    owner.reupload_album.return_value = {"ok": False, "sent_count": 0, "error_text": "rejected"}
    owner._send_album_one_by_one = AsyncMock(return_value={
        "ok": False, "sent_count": 0, "error_text": reason,
        "transport_attempted": False, "transport_accepted": False,
    })

    def mark_faulty(delivery_id, error_text):
        attempt = next(iter(repo.attempts.values()))
        assert attempt["status"] == "failed_before_send"
        assert attempt["error_text"] == reason
        if delivery_id == 101:
            raise RuntimeError("second delivery write failed")
        repo.rows[delivery_id].update(status="faulty", error_text=error_text)

    owner._mark_delivery_faulty_sync = mark_faulty
    service = SenderService.__new__(SenderService)
    service.db = repo
    service._deliver_album = RepostAlbumDelivery(owner).deliver

    def execute():
        return asyncio.run(service.execute_repost_album_from_job(
            rule_id=14, delivery_id=100, message_id=10, source_channel="src",
            source_thread_id=None, media_group_id="g", target_id="dst",
            target_thread_id=None, delivery_ids=ids,
        ))

    with pytest.raises(RuntimeError, match="second delivery write failed"):
        execute()
    assert repo.rows[100]["status"] == "faulty"
    assert repo.rows[101]["status"] == "processing"
    assert next(iter(repo.attempts.values()))["error_text"] == reason

    result = execute()
    assert result["retryable"] is False
    assert result["accepted"] is False
    assert all(row["status"] == "faulty" for row in repo.rows.values())
    owner._send_album_one_by_one.assert_awaited_once()


def test_builder_album_caption_extraction_uses_real_sender_contract():
    """Empty captions return None and exercise the second extraction call."""
    from app.sender import SenderService

    sender = SenderService.__new__(SenderService)
    rows = [
        {"delivery_id": 100 + i, "message_id": 10 + i}
        for i in range(3)
    ]
    for self_loop in (False, True):
        for caption in ("", "Original caption"):
            owner = _AlbumOwner(verify_ok=True)
            owner._is_self_loop_rule = lambda _rule: self_loop
            owner._get_album_primary_text = sender._get_album_primary_text
            messages = [
                SimpleNamespace(id=10 + i, raw_text=caption if i == 1 else "", entities=[])
                for i in range(3)
            ]
            owner.fetch_album.return_value = messages
            target = "-1001" if self_loop else "-1002"

            assert sender._get_album_primary_text(messages, rows) == (caption or None)
            assert asyncio.run(RepostAlbumDelivery(owner).deliver(
                SimpleNamespace(id=14), rows, "-1001", target, None,
                idempotency_key="ka",
            )) is True
            owner.copy_album.assert_not_awaited()
            owner.reupload_album.assert_awaited_once()
            assert owner.reupload_album.call_args.kwargs["is_self_loop"] is self_loop
            assert owner.reupload_album.call_args.kwargs["messages"] == messages
            owner.mark_album.assert_called_once()
            assert owner.mark_album.call_args.kwargs["sent_message_ids"] == [100, 101, 102]


def _deliver_custom_caption(owner, mode="copy_first"):
    from telethon import types

    photo = types.Photo(id=1, access_hash=2, file_reference=b"x", date=None, sizes=[], dc_id=1)
    owner.fetch_message.return_value.media = types.MessageMediaPhoto(photo=photo)
    rule = SimpleNamespace(
        id=14, mode="repost", repost_caption_enabled=True,
        repost_caption="Literal <b> & 🔥", repost_caption_delivery_mode=mode,
    )
    return asyncio.run(RepostSingleDelivery(owner).deliver(
        rule, 123, 469, "-1001", "-1002", None, idempotency_key="k1",
    ))


def test_ordinary_caption_copy_reuses_media_without_reupload():
    owner = _SingleOwner(self_loop=False, verify_ids=[700],
                         copy_result={"sent_ids": [700], "attempted": True})
    assert _deliver_custom_caption(owner) is True
    owner.copy_single.assert_awaited_once_with("-1001", "-1002", 469, None, caption="Literal <b> & 🔥")
    owner.reupload_message.assert_not_called()
    owner.bot.send_message.assert_not_called()
    assert owner.mark_delivery_sent.call_args.kwargs["sent_message_id"] == 700


def test_ordinary_caption_definite_rejection_allows_builder():
    owner = _SingleOwner(self_loop=False, verify_ids=[777],
                         copy_result={"sent_ids": [], "attempted": True, "definitely_rejected": True})
    assert _deliver_custom_caption(owner) is True
    owner.copy_single.assert_awaited_once()
    owner.fetch_message.assert_awaited_once()
    assert owner.reupload_message.call_args.kwargs["caption_override"]["text"] == "Literal <b> & 🔥"


def test_ordinary_caption_uncertain_copy_never_sends_again():
    owner = _SingleOwner(self_loop=False, copy_result={"sent_ids": [], "attempted": True})
    assert _deliver_custom_caption(owner) is False
    owner.copy_single.assert_awaited_once()
    owner.reupload_message.assert_not_called()
    owner.bot.send_message.assert_not_called()


def test_ordinary_caption_unverified_id_never_sends_again():
    owner = _SingleOwner(self_loop=False, verify_ids=[],
                         copy_result={"sent_ids": [700], "attempted": True})
    assert _deliver_custom_caption(owner) is False
    owner.reupload_message.assert_not_called()
    owner.mark_delivery_sent.assert_not_called()


def test_premium_caption_keeps_builder():
    owner = _SingleOwner(self_loop=False, verify_ids=[777])
    assert _deliver_custom_caption(owner, "builder_first") is True
    owner.copy_single.assert_not_called()
    owner.reupload_message.assert_awaited_once()
