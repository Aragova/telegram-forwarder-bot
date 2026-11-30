from __future__ import annotations

import asyncio
import importlib
import logging
from pathlib import Path
from types import SimpleNamespace


class FakeGetMessagesTelethon:
    def __init__(self, *, exc: Exception | None = None):
        self.calls = []
        self.exc = exc

    async def get_messages(self, entity, ids):
        self.calls.append((entity, ids))
        if self.exc:
            raise self.exc
        return {"ok": True}


class FakeDownloadTelethon:
    def __init__(self, *, mode: str):
        self.mode = mode
        self.calls = []

    async def download_media(self, message, file, progress_callback):
        self.calls.append((message, file, progress_callback))
        if self.mode == "exception":
            raise RuntimeError("download boom")
        if self.mode == "none":
            return None
        path = Path(file)
        if self.mode == "empty":
            path.write_bytes(b"")
        else:
            progress_callback(100, 100)
            path.write_bytes(b"video-bytes")
        return str(path)


def _owner(telethon):
    scheduled_events = []
    logged_events = []

    def _schedule_video_event_log(**kwargs):
        scheduled_events.append(kwargs)

    def _log_video_event_sync(**kwargs):
        logged_events.append(kwargs)

    return SimpleNamespace(
        telethon=telethon,
        scheduled_events=scheduled_events,
        logged_events=logged_events,
        _schedule_video_event_log=_schedule_video_event_log,
        _log_video_event_sync=_log_video_event_sync,
    )


def test_sender_fetch_download_helpers_extracted_from_sender():
    sender_source = Path("app/sender.py").read_text(encoding="utf-8")
    helper_source = Path("app/sender_fetch_download_helpers.py").read_text(encoding="utf-8")

    assert "def fetch_message" in helper_source
    assert "def download_video_source" in helper_source

    assert sender_source.count("def _fetch_message") == 1
    assert sender_source.count("def _download_video_source") == 1


def test_sender_fetch_download_helpers_do_not_import_sender():
    source = Path("app/sender_fetch_download_helpers.py").read_text(encoding="utf-8")

    forbidden = [
        "from ." + "sender import",
        "import app." + "sender",
        "import ." + "sender",
    ]

    for item in forbidden:
        assert item not in source


def test_sender_wrapper_delegates_fetch_message(monkeypatch):
    helper_module = importlib.import_module("app.sender_fetch_download_helpers")
    SenderService = importlib.import_module("app." + "sender").SenderService

    calls = []

    class FakeHelpers:
        def __init__(self, owner):
            calls.append(("init", owner))

        async def fetch_message(self, source_channel, message_id):
            calls.append(("fetch_message", source_channel, message_id))
            return {"ok": "fetch"}

    monkeypatch.setattr(helper_module, "SenderFetchDownloadHelpers", FakeHelpers)
    service = SenderService.__new__(SenderService)

    result = asyncio.run(service._fetch_message("src", 55))

    assert result == {"ok": "fetch"}
    assert calls == [("init", service), ("fetch_message", "src", 55)]


def test_sender_wrapper_delegates_download_video_source(monkeypatch):
    helper_module = importlib.import_module("app.sender_fetch_download_helpers")
    SenderService = importlib.import_module("app." + "sender").SenderService

    calls = []

    class FakeHelpers:
        def __init__(self, owner):
            calls.append(("init", owner))

        async def download_video_source(self, message, **kwargs):
            calls.append(("download_video_source", message, kwargs))
            return Path("/tmp/video.mp4")

    monkeypatch.setattr(helper_module, "SenderFetchDownloadHelpers", FakeHelpers)
    service = SenderService.__new__(SenderService)
    message = SimpleNamespace(id=55)

    result = asyncio.run(
        service._download_video_source(
            message,
            delivery_id=1,
            rule_id=2,
            post_id=3,
            source_channel="src",
            target_id="dst",
            source_message_id=55,
        )
    )

    assert result == Path("/tmp/video.mp4")
    assert calls == [
        (
            "init",
            service,
        ),
        (
            "download_video_source",
            message,
            {
                "delivery_id": 1,
                "rule_id": 2,
                "post_id": 3,
                "source_channel": "src",
                "target_id": "dst",
                "source_message_id": 55,
            },
        ),
    ]


def test_fetch_message_numeric_channel_smoke():
    SenderFetchDownloadHelpers = importlib.import_module("app." + "sender_fetch_download_helpers").SenderFetchDownloadHelpers

    telethon = FakeGetMessagesTelethon()
    result = asyncio.run(
        SenderFetchDownloadHelpers(SimpleNamespace(telethon=telethon)).fetch_message("-100123", 55)
    )

    assert result == {"ok": True}
    assert telethon.calls == [(-100123, 55)]


def test_fetch_message_non_numeric_channel_smoke():
    SenderFetchDownloadHelpers = importlib.import_module("app." + "sender_fetch_download_helpers").SenderFetchDownloadHelpers

    telethon = FakeGetMessagesTelethon()
    result = asyncio.run(
        SenderFetchDownloadHelpers(SimpleNamespace(telethon=telethon)).fetch_message("@source_channel", 55)
    )

    assert result == {"ok": True}
    assert telethon.calls == [("@source_channel", 55)]


def test_fetch_message_exception_smoke(caplog):
    SenderFetchDownloadHelpers = importlib.import_module("app." + "sender_fetch_download_helpers").SenderFetchDownloadHelpers

    telethon = FakeGetMessagesTelethon(exc=RuntimeError("boom"))

    with caplog.at_level(logging.WARNING, logger="forwarder"):
        result = asyncio.run(
            SenderFetchDownloadHelpers(SimpleNamespace(telethon=telethon)).fetch_message("@source_channel", 55)
        )

    assert result is None
    assert "Telethon не смог получить сообщение" in caplog.text


def test_download_video_source_success_smoke(monkeypatch, tmp_path):
    helper_module = importlib.import_module("app." + "sender_fetch_download_helpers")
    SenderFetchDownloadHelpers = helper_module.SenderFetchDownloadHelpers

    async def fake_run_db(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(helper_module, "run_db", fake_run_db)
    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")

    telethon = FakeDownloadTelethon(mode="success")
    owner = _owner(telethon)
    message = SimpleNamespace(id=55, file=SimpleNamespace(ext="mp4"))

    result = asyncio.run(
        SenderFetchDownloadHelpers(owner).download_video_source(
            message,
            delivery_id=1,
            rule_id=2,
            post_id=3,
            source_channel="src",
            target_id="dst",
            source_message_id=55,
        )
    )

    assert isinstance(result, Path)
    assert result.exists()
    assert telethon.calls[0][1] == str(result)
    assert any(event["event_type"] == "video_download_progress" for event in owner.scheduled_events)
    assert any(event["event_type"] == "video_download_completed" for event in owner.logged_events)
    assert owner.scheduled_events[-1]["extra"]["stage"] == "download"
    assert owner.logged_events[-1]["extra"]["stage"] == "download"
    timing = owner.logged_events[-1]["extra"]
    assert timing["first_progress_sec"] is not None
    assert timing["transfer_after_first_progress_sec"] is not None
    assert timing["max_progress_gap_sec"] == 0.0


def test_download_video_source_no_path_smoke(monkeypatch, tmp_path, caplog):
    helper_module = importlib.import_module("app." + "sender_fetch_download_helpers")
    SenderFetchDownloadHelpers = helper_module.SenderFetchDownloadHelpers

    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")
    owner = _owner(FakeDownloadTelethon(mode="none"))

    with caplog.at_level(logging.WARNING, logger="forwarder"):
        result = asyncio.run(SenderFetchDownloadHelpers(owner).download_video_source(SimpleNamespace(id=55)))

    assert result is None
    assert "путь не получен" in caplog.text


def test_download_video_source_empty_file_smoke(monkeypatch, tmp_path, caplog):
    helper_module = importlib.import_module("app." + "sender_fetch_download_helpers")
    SenderFetchDownloadHelpers = helper_module.SenderFetchDownloadHelpers

    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")
    owner = _owner(FakeDownloadTelethon(mode="empty"))

    with caplog.at_level(logging.WARNING, logger="forwarder"):
        result = asyncio.run(SenderFetchDownloadHelpers(owner).download_video_source(SimpleNamespace(id=55)))

    created_path = Path(owner.telethon.calls[0][1])
    assert result is None
    assert not created_path.exists()
    assert "файл пустой" in caplog.text


def test_download_video_source_exception_smoke(monkeypatch, tmp_path):
    helper_module = importlib.import_module("app." + "sender_fetch_download_helpers")
    SenderFetchDownloadHelpers = helper_module.SenderFetchDownloadHelpers

    async def fake_run_db(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(helper_module, "run_db", fake_run_db)
    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")
    owner = _owner(FakeDownloadTelethon(mode="exception"))

    result = asyncio.run(
        SenderFetchDownloadHelpers(owner).download_video_source(
            SimpleNamespace(id=55),
            delivery_id=1,
            rule_id=2,
            post_id=3,
            source_channel="src",
            target_id="dst",
            source_message_id=55,
        )
    )

    assert result is None
    assert any(event["event_type"] == "video_download_failed" for event in owner.logged_events)
    failed_event = owner.logged_events[-1]
    assert "download boom" in failed_event["error_text"]
    assert failed_event["extra"]["stage"] == "download"


def test_source_fetch_rate_limit_is_not_a_missing_message():
    import pytest
    from telethon.errors import FloodWaitError
    from app.sender_fetch_download_helpers import SenderFetchDownloadHelpers
    from app.transport_policy import TransportRateLimited

    for exc in (
        FloodWaitError(request=None, capture=7),
        TransportRateLimited(retry_after_seconds=7, backend="telethon", op_name="get_messages", key="source"),
    ):
        telethon = FakeGetMessagesTelethon(exc=exc)
        with pytest.raises(TransportRateLimited) as error:
            asyncio.run(SenderFetchDownloadHelpers(_owner(telethon)).fetch_message("source", 55))
        assert error.value.retry_after_seconds == 7


def test_source_download_rate_limit_removes_partial_file_without_failure_event(monkeypatch, tmp_path):
    import pytest
    from telethon.errors import FloodWaitError
    from app.sender_fetch_download_helpers import SenderFetchDownloadHelpers, settings
    from app.transport_policy import TransportRateLimited

    class LimitedDownload:
        async def download_media(self, message, file, progress_callback):
            Path(file).write_bytes(b"partial")
            raise FloodWaitError(request=None, capture=9)

    monkeypatch.setattr(settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(settings, "media_cache_dir", "cache")
    owner = _owner(LimitedDownload())
    with pytest.raises(TransportRateLimited) as error:
        asyncio.run(SenderFetchDownloadHelpers(owner).download_video_source(
            SimpleNamespace(id=55), delivery_id=1, rule_id=2, source_channel="source",
        ))
    assert error.value.retry_after_seconds == 9
    assert not list(settings.media_cache_path.iterdir())
    assert not owner.logged_events


def test_source_fetch_and_download_use_read_client_when_writer_is_unavailable(monkeypatch, tmp_path):
    from app.sender_fetch_download_helpers import SenderFetchDownloadHelpers, settings

    class Reader(FakeGetMessagesTelethon):
        async def download_media(self, message, file, progress_callback):
            Path(file).write_bytes(b"video")
            return file

    reader = Reader()
    owner = _owner(None)
    owner.telethon_read = reader
    helper = SenderFetchDownloadHelpers(owner)
    assert asyncio.run(helper.fetch_message("source", 55)) == {"ok": True}
    monkeypatch.setattr(settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(settings, "media_cache_dir", "cache")
    path = asyncio.run(helper.download_video_source(SimpleNamespace(id=55)))
    assert path.read_bytes() == b"video"


def test_source_read_helper_handles_owner_without_writer_attribute():
    from app.sender_fetch_download_helpers import SenderFetchDownloadHelpers

    reader = FakeGetMessagesTelethon()
    owner = SimpleNamespace(telethon_read=reader)
    result = asyncio.run(SenderFetchDownloadHelpers(owner).fetch_message("source", 55))
    assert result == {"ok": True}
    assert reader.calls == [("source", 55)]


def test_source_download_without_reader_logs_explicit_warning_and_skips_rpc(monkeypatch, tmp_path, caplog):
    from app.sender_fetch_download_helpers import SenderFetchDownloadHelpers, settings

    monkeypatch.setattr(settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(settings, "media_cache_dir", "cache")
    owner = _owner(None)
    with caplog.at_level(logging.WARNING, logger="forwarder"):
        result = asyncio.run(
            SenderFetchDownloadHelpers(owner).download_video_source(SimpleNamespace(id=55))
        )
    assert result is None
    assert "Telethon клиент недоступен для скачивания медиа" in caplog.text
    assert not list(settings.media_cache_path.iterdir())


def test_download_progress_reset_keeps_gap_between_positive_updates(monkeypatch, tmp_path):
    import types
    from app import sender_fetch_download_helpers as helper_module

    async def fake_run_db(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(helper_module, "run_db", fake_run_db)
    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")
    ticks = iter([1.0, 2.0, 12.0, 17.0, 18.0])
    monkeypatch.setattr(helper_module, "time", types.SimpleNamespace(
        monotonic=lambda: next(ticks), time=lambda: 100.0,
    ))

    class FallbackDownload:
        async def download_media(self, message, file, progress_callback):
            progress_callback(50, 100)
            progress_callback(0, 100)
            progress_callback(100, 100)
            Path(file).write_bytes(b"x" * 100)
            return file

    owner = _owner(FallbackDownload())
    result = asyncio.run(helper_module.SenderFetchDownloadHelpers(owner).download_video_source(
        types.SimpleNamespace(id=55), delivery_id=1, rule_id=2,
    ))
    assert result is not None
    timing = owner.logged_events[-1]["extra"]
    assert timing["max_progress_gap_sec"] == 15.0


def test_terminal_cleanup_failure_is_logged_and_reraised(monkeypatch, tmp_path, caplog):
    import pytest
    from app import sender_fetch_download_helpers as helper_module
    from app.parallel_video_download import VideoDownloadCleanupFailed

    failure = VideoDownloadCleanupFailed("sender cleanup failed")

    class BrokenDownload:
        async def download_media(self, message, file, progress_callback):
            raise failure

    async def fake_run_db(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(helper_module, "run_db", fake_run_db)
    monkeypatch.setattr(helper_module.settings, "base_dir_raw", str(tmp_path))
    monkeypatch.setattr(helper_module.settings, "media_cache_dir", "cache")
    owner = _owner(BrokenDownload())
    with caplog.at_level(logging.WARNING, logger="forwarder"):
        with pytest.raises(VideoDownloadCleanupFailed) as caught:
            asyncio.run(helper_module.SenderFetchDownloadHelpers(owner).download_video_source(
                SimpleNamespace(id=55), delivery_id=1, rule_id=2,
                post_id=3, source_channel="src", target_id="dst", source_message_id=55,
            ))
    assert caught.value is failure
    assert "sender cleanup failed" in caplog.text
    assert len(owner.logged_events) == 1
    event = owner.logged_events[0]
    assert event["event_type"] == "video_download_failed"
    assert event["status"] == "failed"
    assert event["extra"]["stage"] == "download"
    assert event["extra"]["terminal_cleanup"] is True
