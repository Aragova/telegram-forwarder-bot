from __future__ import annotations

import asyncio
import errno
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

from aiogram import Bot
from aiogram.exceptions import TelegramRetryAfter
from aiogram.methods import DeleteMessage, ForwardMessage, GetChat, GetFile
from app import local_bot_api_video_download as local
from app import parallel_video_download as parallel
from app.bot_api_session import create_bot_api_session
from app.postgres_repository import PostgresRepository
from app.transport import BotTransportProxy
from app.transport_policy import TransportRateLimited, build_sender_bot_policy
from telethon.errors import FloodWaitError


class FakeBot:
    id = 5
    session = NS(api=NS(is_local=True, base="http://127.0.0.1:8081/bot{token}/{method}"))

    def __init__(self, cache):
        self.cache = cache
        self.calls = []
        self.member_count = 2
        self.media_size = 3

    async def get_chat(self, *args, **kwargs):
        return NS(type="channel", username=None, has_protected_content=True,
                  message_auto_delete_time=86400)

    async def get_chat_member_count(self, *args, **kwargs):
        return self.member_count

    async def get_chat_member(self, chat, user, **kwargs):
        if user == 10:
            return NS(status="creator")
        return NS(status="administrator", can_post_messages=True, can_delete_messages=True)

    async def forward_message(self, **kwargs):
        self.calls.append(("forward", kwargs))
        return NS(message_id=8, video=NS(file_id="id", file_size=self.media_size), document=None)

    async def get_file(self, *args, **kwargs):
        self.calls.append(("get_file", args))
        return NS(file_path=str(self.cache))

    async def delete_message(self, *args, **kwargs):
        self.calls.append(("delete", args))
        return True


class FakeReader:
    document_id = 42

    async def get_me(self):
        return NS(id=10)

    async def get_input_entity(self, chat):
        return chat

    async def get_messages(self, chat, ids):
        return NS(document=NS(id=self.document_id))


class FakeDb:
    def __init__(self):
        self.rule = NS(id=2, created_by=10)
        self.rule_tenant_id = 1
        self.campaign_targets = set()
        self.eligibility_calls = []

    def is_local_video_staging_eligible(self, rule_id, admin_id, chat_id):
        self.eligibility_calls.append((rule_id, admin_id, chat_id))
        return (
            self.rule.id == rule_id and self.rule.created_by == admin_id
            and self.rule_tenant_id == 1 and chat_id not in self.campaign_targets
        )


@pytest.fixture
def setup(monkeypatch, tmp_path):
    monkeypatch.setattr(local.settings, "video_download_bot_api_staging_chat_id", "-100222")
    monkeypatch.setattr(local.settings, "admin_id", 10)
    cache = tmp_path / "bot-cache.mp4"
    cache.write_bytes(b"abc")
    target = tmp_path / "owned.mp4"
    bot = FakeBot(cache)
    reader = FakeReader()
    owner = NS(bot=bot, db=FakeDb())
    message = NS(id=9, chat_id=-100111, document=NS(id=42, size=3))
    return owner, reader, message, target


def execute(setup, **kwargs):
    owner, reader, message, target = setup
    return asyncio.run(local.try_local_bot_api_video(
        owner, reader, message, target,
        rule_id=2, source_channel=kwargs.get("source_channel", "-100111"), source_message_id=9,
        delivery_id=1, progress_callback=kwargs.get("progress"),
    ))


def test_uses_owned_copy_and_deletes_only_intermediate_message(setup):
    owner, _, _, target = setup
    progress = []
    assert execute(setup, progress=lambda *args: progress.append(args)) == str(target)
    assert target.read_bytes() == b"abc"
    assert progress == [(3, 3)]
    assert owner.db.eligibility_calls == [(2, 10, "-100222")]
    assert [call[0] for call in owner.bot.calls] == ["forward", "get_file", "delete"]
    target.unlink()
    assert owner.bot.cache.read_bytes() == b"abc"


@pytest.mark.parametrize("size", [0, 2_000_000_001, None])
def test_ineligible_size_never_calls_bot(setup, size):
    owner, _, message, target = setup
    message.document.size = size
    assert execute(setup) is None
    assert owner.bot.calls == []
    assert not target.exists()


def test_unsafe_staging_never_forwards(setup):
    owner, _, _, target = setup
    owner.bot.member_count = 3
    assert execute(setup) is None
    assert owner.bot.calls == []
    assert not target.exists()


def test_cross_tenant_rule_never_forwards(setup):
    owner, _, _, _ = setup
    owner.db.rule_tenant_id = 7
    assert execute(setup) is None
    assert not owner.bot.calls


def test_wrong_document_identity_cleans_intermediate(setup):
    owner, reader, _, target = setup
    reader.document_id = 43
    assert execute(setup) is None
    assert [call[0] for call in owner.bot.calls] == ["forward", "delete"]
    assert not target.exists()


def test_wrong_size_cleans_intermediate(setup):
    owner, _, _, target = setup
    owner.bot.media_size = 4
    assert execute(setup) is None
    assert [call[0] for call in owner.bot.calls] == ["forward", "delete"]
    assert not target.exists()


def test_disabled_staging_never_forwards(setup, monkeypatch):
    owner, _, _, _ = setup
    monkeypatch.setattr(local.settings, "video_download_bot_api_staging_chat_id", "")
    assert execute(setup) is None
    assert owner.bot.calls == []


def test_failed_owned_copy_preserves_existing_destination_and_cache(setup):
    owner, _, _, target = setup
    target.write_bytes(b"other")
    with pytest.raises(FileExistsError):
        execute(setup)
    assert target.read_bytes() == b"other"
    assert owner.bot.cache.read_bytes() == b"abc"

def test_real_aiogram_proxy_session_is_local():
    async def run():
        session = create_bot_api_session("http://127.0.0.1:8081")
        bot = Bot("123456:fake-token", session=session)
        try:
            proxy = BotTransportProxy(bot, label="test", policy=build_sender_bot_policy())
            assert local._local_endpoint(proxy)
        finally:
            await session.close()

    asyncio.run(run())


def test_non_loopback_is_rejected():
    bot = NS(session=NS(api=NS(is_local=True, base="http://remote.invalid")))
    assert not local._local_endpoint(bot)


def test_username_source_uses_verified_numeric_peer(setup):
    owner, _, message, target = setup
    message.chat = NS(username="Source")
    assert execute(setup, source_channel="@source") == str(target)
    assert owner.bot.calls[0][1]["from_chat_id"] == -100111


def test_username_mismatch_never_forwards(setup):
    owner, _, message, _ = setup
    message.chat = NS(username="different")
    assert execute(setup, source_channel="@source") is None
    assert owner.bot.calls == []


def test_cold_staging_entity_cache_warmed_before_forward(setup):
    owner, reader, _, target = setup
    warmed = []

    async def get_entity(chat):
        if not warmed:
            raise ValueError("entity not cached")
        return chat

    async def get_dialogs(*, limit):
        assert limit == 100
        assert not owner.bot.calls
        warmed.append(True)

    reader.get_input_entity = get_entity
    reader.get_dialogs = get_dialogs
    assert execute(setup) == str(target)
    assert warmed == [True]


@pytest.mark.parametrize("error_number", [errno.EACCES, errno.EIO])
def test_cache_stat_error_is_not_a_fallback_and_does_not_expose_path(setup, monkeypatch, error_number):
    owner, _, _, target = setup
    cache = owner.bot.cache
    original = Path.stat

    def fail_cache_stat(path, *args, **kwargs):
        if path == cache:
            raise OSError(error_number, "private-token", str(cache))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", fail_cache_stat)
    with pytest.raises(OSError) as caught:
        execute(setup)
    assert caught.value.errno == error_number
    assert caught.value.filename is None
    assert "private-token" not in str(caught.value)
    assert str(cache) not in str(caught.value)
    assert [call[0] for call in owner.bot.calls] == ["forward", "get_file", "delete"]
    assert not target.exists()


@pytest.mark.parametrize("cache_state", ["missing", "wrong_size", "directory"])
def test_unverified_cache_allows_fallback(setup, cache_state):
    owner, _, _, target = setup
    cache = owner.bot.cache
    if cache_state == "missing":
        cache.unlink()
    elif cache_state == "wrong_size":
        cache.write_bytes(b"abcd")
    else:
        cache.unlink()
        cache.mkdir()
    assert execute(setup) is None
    assert [call[0] for call in owner.bot.calls] == ["forward", "get_file", "delete"]
    assert not target.exists()


def test_cache_copy_error_is_sanitized_and_cleans_partial(setup, monkeypatch):
    owner, _, _, target = setup
    cache = owner.bot.cache
    before = set(target.parent.iterdir())

    def fail_copy(source, partial, expected_size, metadata):
        assert source == cache
        Path(partial).write_bytes(b"a")
        raise PermissionError(errno.EACCES, "private-token", str(source))

    monkeypatch.setattr(parallel, "_copy_verified_cache", fail_copy)
    with pytest.raises(PermissionError) as caught:
        execute(setup)
    assert caught.value.errno == errno.EACCES
    assert caught.value.filename is None
    assert "private-token" not in str(caught.value)
    assert str(cache) not in str(caught.value)
    assert cache.read_bytes() == b"abc"
    assert set(target.parent.iterdir()) == before
    assert [call[0] for call in owner.bot.calls] == ["forward", "get_file", "delete"]


@pytest.mark.parametrize("base", [None, 123, "http://[invalid", ""])
def test_invalid_local_endpoint_is_rejected(base):
    bot = NS(session=NS(api=NS(is_local=True, base=base)))
    assert not local._local_endpoint(bot)


def test_unauthorized_reader_never_forwards(setup):
    owner, reader, _, target = setup

    async def get_me():
        return None

    reader.get_me = get_me
    assert execute(setup) is None
    assert not owner.bot.calls
    assert not target.exists()


@pytest.mark.parametrize("operation", ["get_me", "get_input_entity", "get_messages"])
def test_staging_flood_wait_defers_with_correct_diagnostics(setup, caplog, operation):
    owner, reader, _, target = setup

    async def wait(*args, **kwargs):
        raise FloodWaitError(request=None, capture=60)

    setattr(reader, operation, wait)
    with caplog.at_level("INFO", logger="forwarder"):
        with pytest.raises(TransportRateLimited) as caught:
            execute(setup)
    assert caught.value.retry_after_seconds == 60
    assert caught.value.backend == "telethon"
    assert caught.value.op_name == "local_video_staging"
    assert "VIDEO_LOCAL_BOT_API_START" in caplog.text
    assert "VIDEO_LOCAL_BOT_API_FALLBACK" not in caplog.text
    expected = ["forward", "delete"] if operation == "get_messages" else []
    assert [call[0] for call in owner.bot.calls] == expected
    assert not target.exists()


@pytest.mark.parametrize("raw_retry", [False, True])
@pytest.mark.parametrize("wrong_size", [False, True])
def test_staging_cleanup_rate_limit_defers_instead_of_fallback(setup, raw_retry, wrong_size):
    owner, _, _, target = setup
    if wrong_size:
        owner.bot.media_size = 4

    async def delete(*args, **kwargs):
        if raw_retry:
            raise TelegramRetryAfter(method=DeleteMessage(chat_id=-100222, message_id=8),
                                     message="retry", retry_after=60)
        raise TransportRateLimited(retry_after_seconds=60, backend="bot",
                                   op_name="delete_message", key="local_video_download")

    owner.bot.delete_message = delete
    with pytest.raises(TransportRateLimited) as caught:
        execute(setup)
    assert caught.value.retry_after_seconds == 60
    assert caught.value.op_name == "delete_message"
    assert not target.exists()


@pytest.mark.parametrize("cancelled", [False, True])
def test_cleanup_rate_limit_does_not_replace_primary_failure(setup, monkeypatch, cancelled):
    owner, _, _, target = setup
    cache = owner.bot.cache
    original = Path.stat

    async def delete(*args, **kwargs):
        raise TransportRateLimited(retry_after_seconds=60, backend="bot",
                                   op_name="delete_message", key="local_video_download")

    def stat_error(path, *args, **kwargs):
        if path == cache:
            if cancelled:
                raise asyncio.CancelledError()
            raise PermissionError(errno.EACCES, "private-token", str(cache))
        return original(path, *args, **kwargs)

    owner.bot.delete_message = delete
    monkeypatch.setattr(Path, "stat", stat_error)
    with pytest.raises(asyncio.CancelledError if cancelled else OSError):
        execute(setup)
    assert not target.exists()


@pytest.mark.parametrize("raw_retry", [False, True])
def test_cleanup_rate_limit_preempts_primary_fallback(setup, raw_retry):
    owner, _, _, target = setup

    async def get_file(*args, **kwargs):
        raise TimeoutError("get_file timeout")

    async def delete(*args, **kwargs):
        if raw_retry:
            raise TelegramRetryAfter(method=DeleteMessage(chat_id=-100222, message_id=8),
                                     message="retry", retry_after=60)
        raise TransportRateLimited(retry_after_seconds=60, backend="bot",
                                   op_name="delete_message", key="local_video_download")

    owner.bot.get_file = get_file
    owner.bot.delete_message = delete
    with pytest.raises(TransportRateLimited) as caught:
        execute(setup)
    assert caught.value.retry_after_seconds == 60
    assert caught.value.op_name == "delete_message"
    assert not target.exists()


def test_primary_rate_limit_takes_precedence_over_cleanup_rate_limit(setup):
    owner, _, _, target = setup

    async def get_file(*args, **kwargs):
        raise TransportRateLimited(retry_after_seconds=120, backend="bot",
                                   op_name="get_file", key="local_video_download")

    async def delete(*args, **kwargs):
        raise TransportRateLimited(retry_after_seconds=60, backend="bot",
                                   op_name="delete_message", key="local_video_download")

    owner.bot.get_file = get_file
    owner.bot.delete_message = delete
    with pytest.raises(TransportRateLimited) as caught:
        execute(setup)
    assert caught.value.retry_after_seconds == 120
    assert caught.value.op_name == "get_file"
    assert not target.exists()


def test_campaign_target_is_not_eligible_for_staging(setup):
    owner, _, _, target = setup
    owner.db.campaign_targets.add("-100222")
    assert execute(setup) is None
    assert owner.bot.calls == []
    assert not target.exists()


@pytest.mark.parametrize("operation,method", [
    ("get_chat", GetChat(chat_id=-100222)),
    ("forward_message", ForwardMessage(chat_id=-100222, from_chat_id=-100111, message_id=9)),
    ("get_file", GetFile(file_id="id")),
])
def test_raw_bot_retry_after_reports_actual_operation(setup, operation, method):
    owner, _, _, target = setup

    async def wait(*args, **kwargs):
        raise TelegramRetryAfter(method=method, message="retry", retry_after=60)

    setattr(owner.bot, operation, wait)
    with pytest.raises(TransportRateLimited) as caught:
        execute(setup)
    assert caught.value.retry_after_seconds == 60
    assert caught.value.backend == "bot"
    assert caught.value.op_name == operation
    assert not target.exists()


@pytest.mark.parametrize("creator", [10, 11, None])
def test_real_rule_mapping_enforces_staging_owner(setup, creator):
    owner, _, _, target = setup
    rule = PostgresRepository()._row_to_rule({
        "id": 2, "source_id": "-100111", "target_id": "-100333",
        "created_by": creator,
    })
    owner.db.rule = rule
    assert execute(setup) == (str(target) if creator == 10 else None)
    assert bool(owner.bot.calls) is (creator == 10)


def test_same_size_cache_replacement_before_copy_is_rejected(setup):
    owner, _, _, target = setup
    cache = owner.bot.cache
    delete = owner.bot.delete_message

    async def replace_cache(*args, **kwargs):
        replacement = cache.with_suffix(".replacement")
        replacement.write_bytes(b"xyz")
        replacement.replace(cache)
        return await delete(*args, **kwargs)

    owner.bot.delete_message = replace_cache
    assert execute(setup) is None
    assert not target.exists()
    assert cache.read_bytes() == b"xyz"
    assert set(target.parent.iterdir()) == {cache}


def test_cache_mutation_during_copy_is_rejected(setup, monkeypatch):
    owner, _, _, target = setup
    cache = owner.bot.cache
    original = parallel.os.fstat
    cache_identity = cache.stat().st_ino
    checks = 0

    def mutate(fd):
        nonlocal checks
        result = original(fd)
        if result.st_ino == cache_identity and result.st_dev == cache.stat().st_dev:
            checks += 1
            if checks == 2:
                cache.write_bytes(b"changed")
                return original(fd)
        return result

    monkeypatch.setattr(parallel.os, "fstat", mutate)
    assert execute(setup) is None
    assert checks == 2
    assert not target.exists()
    assert set(target.parent.iterdir()) == {cache}


def test_cache_copy_without_nonblock_flag(setup, monkeypatch):
    monkeypatch.delattr(parallel.os, "O_NONBLOCK", raising=False)
    _, _, _, target = setup
    assert execute(setup) == str(target)
    assert target.read_bytes() == b"abc"


def test_retry_after_without_method_uses_staging_operation(setup):
    owner, _, _, _ = setup

    async def wait(*args, **kwargs):
        exc = TelegramRetryAfter(method=GetChat(chat_id=-100222), message="retry", retry_after=60)
        del exc.method
        raise exc

    owner.bot.get_chat = wait
    with pytest.raises(TransportRateLimited) as caught:
        execute(setup)
    assert caught.value.op_name == "local_video_staging"


def test_cache_stat_runs_off_event_loop(setup, monkeypatch):
    import threading

    owner, _, _, target = setup
    main_thread = threading.get_ident()
    cache = owner.bot.cache
    original = Path.stat
    threads = []

    def track(path, *args, **kwargs):
        if path == cache:
            threads.append(threading.get_ident())
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", track)
    assert execute(setup) == str(target)
    assert threads and all(thread != main_thread for thread in threads)
