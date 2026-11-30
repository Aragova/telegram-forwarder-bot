import asyncio
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from telethon import errors, types

from app import parallel_video_download as module
from app.transport import wrap_telethon_client
from app.transport_policy import build_sender_telethon_policy


class Stream:
    def __init__(self, raw, offset, limit, chunk_size):
        self.raw = raw
        self.offset = offset
        self.limit = limit
        self.chunk_size = chunk_size
        self.closed = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.limit == 0:
            raise StopAsyncIteration
        self.raw.active += 1
        self.raw.peak = max(self.raw.peak, self.raw.active)
        try:
            await asyncio.sleep(0)
            if self.raw.failure is not None and self.offset >= self.raw.split:
                raise self.raw.failure
            chunk = self.raw.data[self.offset:self.offset + self.chunk_size]
            self.offset += len(chunk)
            self.limit -= 1
            return chunk
        finally:
            self.raw.active -= 1

    async def close(self):
        self.closed = True


class Raw:
    def __init__(self, data, failure=None):
        self.data = data
        self.split = 2 * module.CHUNK_BYTES
        self.active = 0
        self.peak = 0
        self.streams = []
        self.failure = failure
        self.download_media = AsyncMock(side_effect=self._native_download)

    async def _native_download(self, message, *, file, progress_callback):
        Path(file).write_bytes(self.data)
        if progress_callback is not None:
            progress_callback(len(self.data), len(self.data))
        return file

    def iter_download(self, document, *, offset, limit, request_size, chunk_size, file_size, dc_id):
        assert request_size == chunk_size == module.CHUNK_BYTES
        assert file_size == len(self.data)
        assert dc_id == document.dc_id
        stream = Stream(self, offset, limit, chunk_size)
        self.streams.append(stream)
        return stream


def message(size):
    return SimpleNamespace(document=types.Document(
        id=1, access_hash=2, file_reference=b"ref", date=None,
        mime_type="video/mp4", size=size, dc_id=2, attributes=[],
    ))


@pytest.fixture
def data(monkeypatch):
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", 1)
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    return b"a" * module.CHUNK_BYTES + b"b" * module.CHUNK_BYTES + b"c" * 17


def test_two_ranges_are_concurrent_and_reconstruct_exact_bytes(data, tmp_path):
    raw = Raw(data)
    path = tmp_path / "video.mp4"
    progress = []
    proxy = wrap_telethon_client(raw, label="test", policy=build_sender_telethon_policy())
    result = asyncio.run(proxy.download_source_video(
        message(len(data)), file=str(path),
        progress_callback=lambda current, total: progress.append((current, total)),
    ))
    assert result == str(path)
    assert path.read_bytes() == data
    assert raw.peak == 2
    assert all(s.closed for s in raw.streams)
    assert len(raw.streams) == 2
    assert progress[-1] == (len(data), len(data))
    assert [x[0] for x in progress] == sorted(x[0] for x in progress)
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.glob("*.part"))


def test_flood_wait_closes_both_streams_and_never_falls_back(data, tmp_path):
    raw = Raw(data, errors.FloodWaitError(request=None, capture=8))
    path = tmp_path / "video.mp4"
    with pytest.raises(errors.FloodWaitError):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(path), progress_callback=None,
        ))
    assert len(raw.streams) == 2
    assert all(s.closed for s in raw.streams)
    assert not path.exists()
    assert not list(tmp_path.iterdir())
    raw.download_media.assert_not_awaited()


def test_expired_reference_falls_back_after_cleanup(data, tmp_path):
    raw = Raw(data, errors.FileReferenceExpiredError(request=None))
    path = tmp_path / "video.mp4"

    async def fallback(*args, **kwargs):
        assert all(s.closed for s in raw.streams)
        assert not path.exists()
        assert Path(kwargs["file"]).suffix == ".part"
        return await raw._native_download(*args, **kwargs)

    raw.download_media.side_effect = fallback
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data
    assert list(tmp_path.iterdir()) == [path]
    raw.download_media.assert_awaited_once()


def test_truncated_range_fails_closed(data, tmp_path):
    path = tmp_path / "video.mp4"
    raw = Raw(data)
    original = raw.iter_download
    def short_stream(document, **kwargs):
        stream = original(document, **kwargs)
        raw.data = data[:-1]
        return stream
    # The fake's size assertion is based on its data, so reset before
    # constructing each stream; it is truncated again before iteration.
    def make_stream(document, **kwargs):
        raw.data = data
        return short_stream(document, **kwargs)
    raw.iter_download = make_stream
    with pytest.raises(IOError, match="chunk size"):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(path), progress_callback=None,
        ))
    assert not list(tmp_path.iterdir())
    assert all(s.closed for s in raw.streams)


def test_disabled_and_small_documents_keep_original_download(data, tmp_path, monkeypatch):
    raw = Raw(data)
    path = tmp_path / "video.mp4"
    monkeypatch.setattr(module.settings, "video_download_parallel", False)
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data
    path.unlink()
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", len(data) + 1)
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data
    assert raw.download_media.await_count == 2
    assert not raw.streams


def test_cancel_cleans_partial_and_closes_both_streams(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        path = tmp_path / "video.mp4"
        ready = asyncio.Event()
        original = raw.iter_download

        def observed(*args, **kwargs):
            stream = original(*args, **kwargs)
            if len(raw.streams) == 2:
                ready.set()
            return stream

        raw.iter_download = observed
        task = asyncio.create_task(module.download_source_video(
            raw, message(len(data)), file=str(path), progress_callback=None,
        ))
        readiness = asyncio.create_task(ready.wait())
        try:
            done, _ = await asyncio.wait(
                {task, readiness}, timeout=3, return_when=asyncio.FIRST_COMPLETED,
            )
            if task in done:
                await task
                pytest.fail("download completed before cancellation")
            assert readiness in done, "range initialization timed out"
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            readiness.cancel()
            if not task.done():
                task.cancel()
            await asyncio.gather(task, readiness, return_exceptions=True)
        assert all(s.closed for s in raw.streams)
        assert not list(tmp_path.iterdir())
    asyncio.run(scenario())


def test_profile_probes_four_then_keeps_only_measured_gain():
    profile = module.DownloadProfile()
    assert profile.choose(0) == 2
    assert profile.can_probe(0)
    profile.confirm_probe(baseline_bps=1_000_000, probe_bps=1_050_000, now=3)
    assert profile.choose(4) == 2
    assert not profile.can_probe(4)
    assert profile.can_probe(604)
    profile.confirm_probe(baseline_bps=1_000_000, probe_bps=2_000_000, now=606)
    assert profile.choose(607) == 4


def test_profile_cooldown_is_scoped_per_dc_and_respects_long_wait():
    profiles = {}
    slow = module._profile_for(profiles, 1)
    fast = module._profile_for(profiles, 2)
    slow.rate_limited(100, 600)
    assert slow.choose(699) == 1
    assert fast.choose(699) == 2
    slow.confirm_probe(baseline_bps=1, probe_bps=100_000_000, now=699)
    assert slow.choose(699) == 1
    assert slow.choose(700) == 2


def test_adaptive_windows_probe_four_and_preserve_bytes(monkeypatch, tmp_path):
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", 1)
    monkeypatch.setattr(module, "WINDOW_PARTS", 4)
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    content = b"".join(bytes([i]) * module.CHUNK_BYTES for i in range(13))
    raw = Raw(content)
    path = tmp_path / "video.mp4"
    profiles = {}
    assert asyncio.run(module.download_source_video(
        raw, message(len(content)), file=str(path), progress_callback=None, profiles=profiles,
    )) == str(path)
    assert raw.peak == 4
    assert path.read_bytes() == content
    assert all(s.closed for s in raw.streams)


def test_short_flood_log_reduces_next_window(monkeypatch, tmp_path, caplog):
    import logging

    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", 1)
    monkeypatch.setattr(module, "WINDOW_PARTS", 4)
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    content = b"x" * (9 * module.CHUNK_BYTES)
    raw = Raw(content)
    original = raw.iter_download

    def with_wait(*args, **kwargs):
        if kwargs["offset"] == 0:
            logging.getLogger("telethon.client.users").info(
                "Sleeping for 2s (0:00:02) on GetFileRequest flood wait"
            )
        return original(*args, **kwargs)

    raw.iter_download = with_wait
    profiles = {}
    caplog.set_level(logging.INFO, logger="forwarder")
    with caplog.at_level(logging.INFO, logger="telethon.client.users"):
        asyncio.run(module.download_source_video(
            raw, message(len(content)), file=str(tmp_path / "video.mp4"),
            progress_callback=None, profiles=profiles,
        ))
    assert raw.peak == 2
    assert profiles[2].choose(module.time.monotonic()) == 1
    assert len(raw.streams) == 4
    assert "observed_flood_waits=1" in caplog.text


def test_initialization_error_is_not_masked_by_close(data, tmp_path):
    raw = Raw(data, errors.FloodWaitError(request=None, capture=17))
    original = raw.iter_download

    def broken_close(*args, **kwargs):
        stream = original(*args, **kwargs)
        if stream.offset >= raw.split:
            async def close():
                stream.closed = True
                raise AttributeError("missing _sender", name="_sender")
            stream.close = close
        return stream

    raw.iter_download = broken_close
    with pytest.raises(errors.FloodWaitError) as caught:
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert caught.value.seconds == 17
    assert not list(tmp_path.iterdir())
    raw.download_media.assert_not_awaited()


def test_cdn_redirect_uses_legacy_after_cleanup(data, tmp_path, monkeypatch):
    class Redirect(Exception):
        pass

    monkeypatch.setattr(module, "_FALLBACK_ERRORS", module._FALLBACK_ERRORS + (Redirect,))
    raw = Raw(data, Redirect())
    async def fallback(*args, **kwargs):
        assert all(stream.closed for stream in raw.streams)
        assert not (tmp_path / "video.mp4").exists()
        return await raw._native_download(*args, **kwargs)
    raw.download_media.side_effect = fallback
    path = tmp_path / "video.mp4"
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data


def test_telethon_cdn_redirect_is_registered_when_available():
    redirect = getattr(module.telethon_downloads, "_CdnRedirect", None)
    if redirect is not None:
        assert redirect in module._FALLBACK_ERRORS


def test_wait_observation_ignores_other_task_context():
    import logging

    observed = module.WaitObservation()
    observer = module._WaitLogFilter(logging.WARNING)
    record = logging.LogRecord(
        "telethon.client.users", logging.INFO, __file__, 1,
        "Sleeping for 2s (0:00:02) on GetFileRequest flood wait", (), None,
    )
    assert not observer.filter(record)
    assert observed.count == 0
    with module._observe_waits(observed):
        assert not observer.filter(record)
        assert observed.count == 1
        assert observed.requested_seconds == 2


def test_longest_rate_limit_preserves_real_exception():
    from app.transport_policy import TransportRateLimited

    short = errors.FloodWaitError(request=None, capture=5)
    long = TransportRateLimited(
        retry_after_seconds=45, backend="telethon", op_name="download_media", key="test",
    )
    assert module._longest_rate_limit([ValueError("other"), short, long, None]) is long
    assert module._longest_rate_limit([short]) is short
    assert module._longest_rate_limit([None, ValueError("other")]) is None


def test_cancel_during_disk_write_drains_thread_before_cleanup(data, tmp_path, monkeypatch):
    import threading

    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    original = module._TemporaryDownload.write
    cleanup = module._TemporaryDownload.cleanup

    def blocked_write(self, offset, chunk):
        entered.set()
        assert release.wait(5)
        original(self, offset, chunk)
        finished.set()

    def checked_cleanup(self, **kwargs):
        assert finished.is_set()
        return cleanup(self, **kwargs)

    monkeypatch.setattr(module._TemporaryDownload, "write", blocked_write)
    monkeypatch.setattr(module._TemporaryDownload, "cleanup", checked_cleanup)

    async def scenario():
        raw = Raw(data)
        task = asyncio.create_task(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()
        assert all(stream.closed for stream in raw.streams)
        assert not list(tmp_path.iterdir())

    asyncio.run(scenario())


def test_cancel_during_temp_open_removes_owned_file(data, tmp_path, monkeypatch):
    import threading

    entered = threading.Event()
    release = threading.Event()
    original = module._TemporaryDownload.open

    def blocked_open(self):
        original(self)
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr(module._TemporaryDownload, "open", blocked_open)

    async def scenario():
        task = asyncio.create_task(module.download_source_video(
            Raw(data), message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not list(tmp_path.iterdir())

    asyncio.run(scenario())


def test_file_io_repeated_cancellation_is_propagated_after_thread_finishes():
    import threading

    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def operation():
        entered.set()
        assert release.wait(5)
        finished.set()

    async def scenario():
        task = asyncio.create_task(module._file_io(operation))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(scenario())


@pytest.mark.parametrize("prefix", ["Sleeping for", "Sleeping early for"])
def test_wait_observation_works_at_warning_without_extra_logs(prefix, caplog):
    import logging

    log = logging.getLogger("telethon.client.users")
    observed = module.WaitObservation()
    other = module.WaitObservation()
    with caplog.at_level(logging.WARNING, logger=log.name):
        with module._observe_waits(observed):
            log.info("%s 3s (0:00:03) on GetFileRequest flood wait", prefix)
            log.info("unrelated informational message")
            with module._observe_waits(other):
                log.info("%s 2s (0:00:02) on GetFileRequest flood wait", prefix)
            log.info("%s 9s (0:00:09) on GetMessagesRequest flood wait", prefix)
        assert log.getEffectiveLevel() == logging.WARNING
    assert (observed.count, observed.requested_seconds) == (1, 3)
    assert (other.count, other.requested_seconds) == (1, 2)
    assert prefix not in caplog.text
    assert "unrelated informational message" not in caplog.text


def test_double_cancel_waits_for_iterator_close(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        original = raw.iter_download
        closing = asyncio.Event()
        release = asyncio.Event()

        def slow_close(*args, **kwargs):
            stream = original(*args, **kwargs)
            async def close():
                closing.set()
                await release.wait()
                stream.closed = True
            stream.close = close
            return stream

        raw.iter_download = slow_close
        task = asyncio.create_task(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
        try:
            await asyncio.wait_for(closing.wait(), 3)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert all(stream.closed for stream in raw.streams)
        assert not list(tmp_path.iterdir())

    asyncio.run(scenario())


def test_existing_destination_is_never_replaced(data, tmp_path):
    path = tmp_path / "video.mp4"
    path.write_bytes(b"existing")
    raw = Raw(data)
    with pytest.raises(FileExistsError):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(path), progress_callback=None,
        ))
    assert path.read_bytes() == b"existing"
    assert not raw.streams


def test_destination_created_during_publish_survives_cancellation(data, tmp_path, monkeypatch):
    import threading

    entered = threading.Event()
    release = threading.Event()
    path = tmp_path / "video.mp4"
    original = module._TemporaryDownload.publish

    def blocked_publish(self, size):
        entered.set()
        assert release.wait(5)
        original(self, size)

    monkeypatch.setattr(module._TemporaryDownload, "publish", blocked_publish)

    async def scenario():
        task = asyncio.create_task(module.download_source_video(
            Raw(data), message(len(data)), file=str(path), progress_callback=None,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            path.write_bytes(b"other owner")
            task.cancel()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())
    assert path.read_bytes() == b"other owner"
    assert list(tmp_path.iterdir()) == [path]


def test_same_dc_downloads_share_exclusive_profile(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        profiles = {}
        profile = module._profile_for(profiles, 2)
        profile.streams = 4
        await asyncio.gather(*(
            module.download_source_video(
                raw, message(len(data)), file=str(tmp_path / name),
                progress_callback=None, profiles=profiles,
            )
            for name in ("first.mp4", "second.mp4")
        ))
        assert raw.peak <= 4
        assert profile.users == 0
        assert all(s.closed for s in raw.streams)
        assert (tmp_path / "first.mp4").read_bytes() == data
        assert (tmp_path / "second.mp4").read_bytes() == data

    asyncio.run(scenario())


def test_warmup_window_does_not_trigger_probe(monkeypatch, tmp_path):
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", 1)
    monkeypatch.setattr(module, "WINDOW_PARTS", 4)
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    data = b"x" * (4 * module.CHUNK_BYTES)
    profiles = {}
    asyncio.run(module.download_source_video(
        Raw(data), message(len(data)), file=str(tmp_path / "warmup.mp4"),
        progress_callback=None, profiles=profiles,
    ))
    assert profiles[2].streams == 2



@pytest.mark.parametrize("parts", [4, 8, 9, 11])
def test_unmeasured_probe_never_survives_file(monkeypatch, tmp_path, parts):
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", 1)
    monkeypatch.setattr(module, "WINDOW_PARTS", 4)
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    content = b"x" * (parts * module.CHUNK_BYTES)
    profiles = {}
    raw = Raw(content)
    asyncio.run(module.download_source_video(
        raw, message(len(content)), file=str(tmp_path / "video.mp4"),
        progress_callback=None, profiles=profiles,
    ))
    assert profiles[2].streams == 2
    assert profiles[2].next_probe_at == 0
    assert raw.peak <= 2


def test_no_hardlinks_needed_for_commit(data, tmp_path, monkeypatch):
    def unsupported(*args, **kwargs):
        raise OSError("hard links unsupported")
    monkeypatch.setattr(module.os, "link", unsupported)
    path = tmp_path / "video.mp4"
    assert asyncio.run(module.download_source_video(
        Raw(data), message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data
    assert list(tmp_path.iterdir()) == [path]


def test_dc_waiter_does_not_occupy_bulk_slot(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        proxy = wrap_telethon_client(raw, label="test", policy=build_sender_telethon_policy())
        original = raw.iter_download
        entered = asyncio.Event()
        release = asyncio.Event()

        def blocked(*args, **kwargs):
            stream = original(*args, **kwargs)
            next_chunk = stream.__anext__

            class BlockingStream:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    entered.set()
                    await release.wait()
                    return await next_chunk()

                async def close(self):
                    await stream.close()

            return BlockingStream()

        raw.iter_download = blocked
        first = asyncio.create_task(proxy.download_source_video(
            message(len(data)), file=str(tmp_path / "one.mp4"), progress_callback=None,
        ))
        second = None
        try:
            await asyncio.wait_for(entered.wait(), 3)
            second = asyncio.create_task(proxy.download_source_video(
                message(len(data)), file=str(tmp_path / "two.mp4"), progress_callback=None,
            ))
            await asyncio.sleep(0)
            assert await asyncio.wait_for(proxy.download_media(
                "small", file=str(tmp_path / "small.mp4"), progress_callback=None,
            ), 3) == str(tmp_path / "small.mp4")
            assert not first.done() and not second.done()
        finally:
            release.set()
            await first
            if second is not None:
                await second

    asyncio.run(scenario())


def test_native_fallback_size_mismatch_never_publishes(data, tmp_path):
    raw = Raw(data, errors.FileReferenceExpiredError(request=None))
    async def truncated(*args, **kwargs):
        Path(kwargs["file"]).write_bytes(b"incomplete")
        return kwargs["file"]
    raw.download_media.side_effect = truncated
    with pytest.raises(OSError, match="Incomplete"):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert not list(tmp_path.iterdir())


def test_native_download_rate_limit_cleans_its_staging(data, tmp_path, monkeypatch):
    monkeypatch.setattr(module.settings, "video_download_parallel", False)
    raw = Raw(data)
    async def limited(*args, **kwargs):
        Path(kwargs["file"]).write_bytes(b"incomplete")
        raise errors.FloodWaitError(request=None, capture=9)
    raw.download_media.side_effect = limited
    with pytest.raises(errors.FloodWaitError):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert not list(tmp_path.iterdir())


def test_real_telethon_iterator_byte_ranges_without_network(data, tmp_path):
    from telethon import TelegramClient, functions
    from telethon.sessions import MemorySession

    async def scenario():
        session = MemorySession()
        session.set_dc(2, "127.0.0.1", 443)
        client = TelegramClient(session, 12345, "0" * 32)
        requests = []

        async def call(sender, request, *args, **kwargs):
            assert isinstance(request, functions.upload.GetFileRequest)
            requests.append((request.offset, request.limit))
            await asyncio.sleep(0)
            return types.upload.File(
                type=types.storage.FileMp4(), mtime=0,
                bytes=data[request.offset:request.offset + request.limit],
            )

        client._call = call
        path = tmp_path / "video.mp4"
        assert await module.download_source_video(
            client, message(len(data)), file=str(path), progress_callback=None,
        ) == str(path)
        assert path.read_bytes() == data
        assert sorted(requests) == [(i * module.CHUNK_BYTES, module.CHUNK_BYTES) for i in range(3)]

    asyncio.run(scenario())


def test_simultaneous_reference_and_flood_wait_preserves_wait(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        original = raw.iter_download
        started = asyncio.Event()
        arrived = 0

        def failing(*args, **kwargs):
            stream = original(*args, **kwargs)
            offset = kwargs["offset"]

            class FailingStream:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    nonlocal arrived
                    arrived += 1
                    if arrived == 2:
                        started.set()
                    await asyncio.wait_for(started.wait(), 1)
                    if offset == 0:
                        raise errors.FileReferenceExpiredError(request=None)
                    raise errors.FloodWaitError(request=None, capture=45)

                async def close(self):
                    await stream.close()

            return FailingStream()

        raw.iter_download = failing
        profiles = {}
        with pytest.raises(errors.FloodWaitError) as caught:
            await asyncio.wait_for(module.download_source_video(
                raw, message(len(data)), file=str(tmp_path / "video.mp4"),
                progress_callback=None, profiles=profiles,
            ), 3)
        assert caught.value.seconds == 45
        assert profiles[2].streams == 1
        assert all(s.closed for s in raw.streams)
        raw.download_media.assert_not_awaited()
        assert not list(tmp_path.iterdir())

    asyncio.run(scenario())


def test_cancel_during_rpc_waits_for_inflight_requests(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        original = raw.iter_download
        entered = asyncio.Event()
        release = asyncio.Event()
        active = 0

        def blocked(*args, **kwargs):
            stream = original(*args, **kwargs)

            class BlockingStream:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    nonlocal active
                    active += 1
                    if active == 2:
                        entered.set()
                    try:
                        await release.wait()
                        return await stream.__anext__()
                    finally:
                        active -= 1

                async def close(self):
                    await stream.close()

            return BlockingStream()

        raw.iter_download = blocked
        profiles = {}
        task = asyncio.create_task(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"),
            progress_callback=None, profiles=profiles,
        ))
        try:
            await asyncio.wait_for(entered.wait(), 3)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            assert active == 2
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert active == 0
        assert profiles[2].users == 0
        assert all(s.closed for s in raw.streams)
        assert not list(tmp_path.iterdir())

    asyncio.run(scenario())


def test_failed_atomic_replace_removes_only_owned_reservation(data, tmp_path, monkeypatch):
    def fail_replace(*args, **kwargs):
        raise OSError("rename failure")
    monkeypatch.setattr(module.os, "replace", fail_replace)
    with pytest.raises(OSError, match="rename failure"):
        asyncio.run(module.download_source_video(
            Raw(data), message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert not list(tmp_path.iterdir())


def test_fallback_is_blocked_when_iterator_close_fails(data, tmp_path):
    raw = Raw(data, errors.FileReferenceExpiredError(request=None))
    original = raw.iter_download
    def failed_close(*args, **kwargs):
        stream = original(*args, **kwargs)
        if stream.offset == module.CHUNK_BYTES:
            async def close():
                raise RuntimeError("sender return failed")
            stream.close = close
        return stream
    raw.iter_download = failed_close
    with pytest.raises(module._RangeCleanupFailed) as caught:
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert isinstance(caught.value.__cause__, errors.FileReferenceExpiredError)
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.iterdir())


def test_disk_failure_is_not_masked_by_iterator_close(data, tmp_path, monkeypatch):
    import errno

    raw = Raw(data)
    original = raw.iter_download
    def failed_close(*args, **kwargs):
        stream = original(*args, **kwargs)
        async def close():
            raise KeyError("sender missing")
        stream.close = close
        return stream
    def failed_write(*args):
        raise OSError(errno.ENOSPC, "disk full")

    raw.iter_download = failed_close
    monkeypatch.setattr(module._TemporaryDownload, "write", failed_write)
    with pytest.raises(module.VideoDownloadCleanupFailed) as caught:
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert isinstance(caught.value.__cause__, OSError)
    assert caught.value.__cause__.errno == errno.ENOSPC
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.iterdir())


def test_successful_range_close_failure_is_not_success(data, tmp_path):
    raw = Raw(data)
    original = raw.iter_download
    def failed_close(*args, **kwargs):
        stream = original(*args, **kwargs)
        async def close():
            raise RuntimeError("close failed")
        stream.close = close
        return stream
    raw.iter_download = failed_close
    with pytest.raises(module.VideoDownloadCleanupFailed) as caught:
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    assert str(caught.value.__cause__) == "close failed"
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.iterdir())


def test_wait_log_matches_installed_telethon_formatter():
    import logging
    from telethon.client import users
    from telethon.tl.functions.upload import GetFileRequest

    request = GetFileRequest(location=None, offset=0, limit=module.CHUNK_BYTES)
    waits = module.WaitObservation()
    observer = module._WaitLogFilter(logging.WARNING)
    with module._observe_waits(waits):
        for early in (False, True):
            fmt, *args = users._fmt_flood(20, request, early=early)
            record = logging.LogRecord(
                users.__name__, logging.INFO, __file__, 1, fmt, tuple(args), None,
            )
            observer.filter(record)
    assert waits.count == 2
    assert waits.requested_seconds == 40
    assert waits.longest_seconds == 20


def test_cooldown_uses_longest_wait_not_cumulative_total(data, tmp_path):
    import logging

    raw = Raw(data)
    original = raw.iter_download
    profiles = {}
    def with_wait(*args, **kwargs):
        if kwargs["offset"] == 0:
            for _ in range(20):
                logging.getLogger("telethon.client.users").info(
                    "Sleeping for 20s (0:00:20) on GetFileRequest flood wait"
                )
        return original(*args, **kwargs)
    raw.iter_download = with_wait
    asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(tmp_path / "video.mp4"),
        progress_callback=None, profiles=profiles,
    ))
    profile = profiles[2]
    assert profile.streams == 1
    assert 298 <= profile.cooldown_until - module.time.monotonic() <= 300


def test_close_only_error_cannot_mask_other_range_primary_failure(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        ready = asyncio.Event()
        primary = OSError("primary disk failure")
        cleanup = KeyError("close-only failure")

        async def synthetic_range(client, document, writer, first, stop, stopped, cleanup_errors):
            if first == 0:
                cleanup_errors.append(cleanup)
                ready.set()
                return
            await ready.wait()
            raise primary

        from unittest.mock import patch
        with patch.object(module, "_run_range", synthetic_range):
            with pytest.raises(module.VideoDownloadCleanupFailed) as caught:
                await module._read_window(raw, message(len(data)), None, [(0, 1), (1, 3)], module.WaitObservation())
        assert caught.value.__cause__ is primary

    asyncio.run(scenario())


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("rate_from_close", [False, True])
def test_primary_disk_failure_wins_over_rate_limit_but_keeps_cooldown(data, tmp_path, monkeypatch, reverse, rate_from_close):
    import errno

    primary = OSError(errno.ENOSPC, "disk full")
    flood = errors.FloodWaitError(request=None, capture=600)

    async def synthetic_range(client, document, writer, first, stop, stopped, cleanup_errors):
        if (first == 0) != reverse:
            raise primary
        if rate_from_close:
            cleanup_errors.append(flood)
            return
        raise flood

    monkeypatch.setattr(module, "_run_range", synthetic_range)
    raw = Raw(data)
    profiles = {}
    with pytest.raises(OSError) as caught:
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"),
            progress_callback=None, profiles=profiles,
        ))
    assert caught.value is primary
    assert profiles[2].streams == 1
    assert 598 <= profiles[2].cooldown_until - module.time.monotonic() <= 600
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.iterdir())


def test_many_cancellations_drain_without_recursion():
    async def scenario():
        release = asyncio.Event()
        owner = asyncio.create_task(release.wait())
        waiter = asyncio.create_task(module._await_owned(owner))
        await asyncio.sleep(0)
        try:
            for _ in range(1100):
                waiter.cancel()
                await asyncio.sleep(0)
            assert not waiter.done()
            assert not owner.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiter, 3)
        assert owner.done() and not owner.cancelled()

    asyncio.run(scenario())


def test_stalled_range_times_out_releases_dc_and_cleans_file(data, tmp_path, monkeypatch):
    async def scenario():
        raw = Raw(data)
        original = raw.iter_download

        def stalled(*args, **kwargs):
            stream = original(*args, **kwargs)

            class Stall:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    await asyncio.Event().wait()

                async def close(self):
                    await stream.close()

            return Stall()

        raw.iter_download = stalled
        profiles = {}
        path = tmp_path / "stalled.mp4"
        with pytest.raises(module.VideoDownloadStalled):
            await asyncio.wait_for(module.download_source_video(
                raw, message(len(data)), file=str(path),
                progress_callback=None, profiles=profiles,
            ), 2)
        assert not list(tmp_path.iterdir())
        assert all(stream.closed for stream in raw.streams)
        assert profiles[2].users == 0
        assert not profiles[2].lock.locked()
        assert profiles[2].streams == 1
        raw.download_media.assert_not_awaited()

    monkeypatch.setattr(module, "CHUNK_IDLE_TIMEOUT_SEC", 0.05)
    asyncio.run(scenario())


def test_native_stall_after_progress_cleans_owned_file(data, tmp_path, monkeypatch):
    async def scenario():
        raw = Raw(data)

        async def stalled(message, *, file, progress_callback):
            Path(file).write_bytes(data[:1])
            progress_callback(1, len(data))
            await asyncio.Event().wait()

        raw.download_media.side_effect = stalled
        with pytest.raises(module.VideoDownloadStalled):
            await asyncio.wait_for(module.download_source_video(
                raw, message(len(data)), file=str(tmp_path / "stalled.mp4"),
                progress_callback=None,
            ), 2)
        assert not list(tmp_path.iterdir())

    monkeypatch.setattr(module.settings, "video_download_parallel", False)
    monkeypatch.setattr(module, "NATIVE_IDLE_TIMEOUT_SEC", 0.05)
    asyncio.run(scenario())


def test_native_timeout_returns_borrowed_sender(data, tmp_path, monkeypatch):
    from telethon.client.downloads import DownloadMethods

    class BorrowedStream:
        def __init__(self):
            self._sender = object()
            self.return_count = 0

        def __aiter__(self):
            return self

        async def __anext__(self):
            await asyncio.Event().wait()

        async def close(self):
            if self._sender is not None:
                self.return_count += 1
                self._sender = None

    class NativeBase(DownloadMethods):
        def __init__(self):
            self.stream = BorrowedStream()

        def _iter_download(self, *args, **kwargs):
            return self.stream

        async def download_media(self, message, *, file, progress_callback):
            await self._download_file(
                None, file=file, file_size=len(data), progress_callback=progress_callback,
            )
            return file

    class NativeClient(module.NativeVideoIteratorOwner, NativeBase):
        pass

    async def scenario():
        client = NativeClient()
        with pytest.raises(module.VideoDownloadStalled):
            await asyncio.wait_for(module.download_source_video(
                client, message(len(data)), file=str(tmp_path / "stalled.mp4"),
                progress_callback=None,
            ), 2)
        assert client.stream.return_count == 1
        assert client.stream._sender is None
        assert not list(tmp_path.iterdir())
        assert module._native_iterators.get() is None

    monkeypatch.setattr(module.settings, "video_download_parallel", False)
    monkeypatch.setattr(module, "NATIVE_IDLE_TIMEOUT_SEC", 0.05)
    asyncio.run(scenario())


def test_slow_iterator_close_never_cancels_sender_return(monkeypatch, caplog):
    from telethon.client.downloads import _DirectDownloadIter

    async def scenario():
        locked = asyncio.Lock()
        await locked.acquire()
        entered = asyncio.Event()
        sender = object()
        returned = []

        class FakeClient:
            async def _return_exported_sender(self, exported):
                entered.set()
                async with locked:
                    returned.append(exported)

        # Exercise Telethon's real close(), which clears _sender in finally
        # even when returning the borrowed sender has been cancelled.
        stream = object.__new__(_DirectDownloadIter)
        stream.client = FakeClient()
        stream._sender = sender
        stream._exported = True
        failures = []
        task = asyncio.create_task(module._close_preserving_error(stream, None, failures))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.sleep(0.05)
            assert "VIDEO_DOWNLOAD_ITERATOR_CLOSE_SLOW" in caplog.text
            assert not task.done()
            assert stream._sender is sender
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            locked.release()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert returned == [sender]
        assert stream._sender is None
        assert not failures

    monkeypatch.setattr(module, "ITERATOR_CLOSE_WARN_SEC", 0.01)
    asyncio.run(scenario())


def test_internal_telethon_eof_close_survives_idle_timeout(monkeypatch):
    from telethon.client.downloads import _DirectDownloadIter

    async def scenario():
        locked = asyncio.Lock()
        await locked.acquire()
        entered = asyncio.Event()
        sender = object()
        returned = []

        class FakeBase:
            async def _return_exported_sender(self, exported):
                entered.set()
                async with locked:
                    returned.append(exported)

            def _iter_download(self, *args, **kwargs):
                stream = object.__new__(_DirectDownloadIter)
                stream.client = self
                stream._sender = sender
                stream._exported = True
                stream.buffer = []
                stream.request = SimpleNamespace(limit=module.CHUNK_BYTES)
                stream._request = AsyncMock(return_value=b"short final chunk")
                return stream

        class Client(module.NativeVideoIteratorOwner, FakeBase):
            pass

        stream = Client()._iter_download()

        async def read():
            async with asyncio.timeout(0.02):
                # Real Telethon EOF path calls stream.close() internally.
                await stream._load_next_chunk()

        task = asyncio.create_task(read())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.sleep(0.05)
            assert not task.done()
            assert stream._sender is sender
        finally:
            locked.release()
        with pytest.raises(TimeoutError):
            await task
        assert returned == [sender]
        assert stream._sender is None
        await stream.close()
        assert returned == [sender]

    asyncio.run(scenario())


def test_native_stall_with_failed_close_is_terminal(data, tmp_path, monkeypatch):
    class BrokenStream:
        async def close(self):
            raise RuntimeError("sender return failed")

    class Base:
        def _iter_download(self, *args, **kwargs):
            return BrokenStream()

        async def download_media(self, message, *, file, progress_callback):
            self._iter_download()
            await asyncio.Event().wait()

    class Client(module.NativeVideoIteratorOwner, Base):
        pass

    async def scenario():
        with pytest.raises(module.VideoDownloadCleanupFailed):
            await asyncio.wait_for(module.download_source_video(
                Client(), message(len(data)), file=str(tmp_path / "stalled.mp4"), progress_callback=None,
            ), 2)
        assert not list(tmp_path.iterdir())

    monkeypatch.setattr(module.settings, "video_download_parallel", False)
    monkeypatch.setattr(module, "NATIVE_IDLE_TIMEOUT_SEC", 0.05)
    asyncio.run(scenario())


@pytest.mark.parametrize("with_primary", [False, True])
def test_wrapped_range_sender_cleanup_is_terminal_with_or_without_fallback(data, tmp_path, with_primary):
    class BrokenStream(Stream):
        async def close(self):
            raise RuntimeError("sender return failed")

    class Base(Raw):
        def _iter_download(self, document, *, offset, limit, chunk_size, **kwargs):
            stream = BrokenStream(self, offset, limit, chunk_size)
            self.streams.append(stream)
            return stream

        def iter_download(self, *args, **kwargs):
            return self._iter_download(*args, **kwargs)

    class Client(module.NativeVideoIteratorOwner, Base):
        pass

    primary = errors.FileReferenceExpiredError(request=None) if with_primary else None
    raw = Client(data, primary)
    with pytest.raises(module.VideoDownloadCleanupFailed):
        asyncio.run(module.download_source_video(
            raw, message(len(data)), file=str(tmp_path / "video.mp4"), progress_callback=None,
        ))
    raw.download_media.assert_not_awaited()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("native", [False, True])
def test_internal_flood_sleep_extends_idle_deadline(data, tmp_path, monkeypatch, native):
    import logging

    async def pause():
        for _ in range(2):
            logging.getLogger("telethon.client.users").info(
                "Sleeping for 1s (0:00:01) on GetFileRequest flood wait"
            )
            await asyncio.sleep(0.06)

    class WaitingStream(Stream):
        async def __anext__(self):
            await pause()
            return await super().__anext__()

    class Client(Raw):
        def iter_download(self, document, *, offset, limit, chunk_size, **kwargs):
            stream = WaitingStream(self, offset, limit, chunk_size)
            self.streams.append(stream)
            return stream

        async def _native_download(self, message, *, file, progress_callback):
            await pause()
            return await super()._native_download(message, file=file, progress_callback=progress_callback)

    monkeypatch.setattr(module.settings, "video_download_parallel", not native)
    monkeypatch.setattr(module, "CHUNK_IDLE_TIMEOUT_SEC", 0.04)
    monkeypatch.setattr(module, "NATIVE_IDLE_TIMEOUT_SEC", 0.04)
    raw = Client(data)
    path = tmp_path / "video.mp4"
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == str(path)
    assert path.read_bytes() == data


def test_flood_deadline_is_scoped_to_owning_task():
    import logging

    async def scenario():
        waits = module.WaitObservation()
        log = logging.getLogger("telethon.client.users")
        with module._observe_waits(waits):
            async with module._idle_timeout(1) as deadline:
                initial = deadline.when()

                async def unrelated_child():
                    log.info("Sleeping for 50s (0:00:50) on GetFileRequest flood wait")

                await asyncio.create_task(unrelated_child())
                assert deadline.when() == initial
                log.info("Sleeping for 2s (0:00:02) on GetFileRequest flood wait")
                first = deadline.when()
                assert first > initial + 1
                await asyncio.sleep(0.01)
                log.info("Sleeping for 3s (0:00:03) on GetFileRequest flood wait")
                assert deadline.when() > first + 0.5
        assert module._active_idle.get() is None

    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["connect", "export", "import"])
def test_idle_timeout_disconnects_unregistered_exported_sender(monkeypatch, phase):
    import logging
    from collections import defaultdict
    from telethon.client.telegrambaseclient import TelegramBaseClient

    async def scenario():
        entered = asyncio.Event()
        created = []

        async def handshake(name):
            if name == phase:
                entered.set()
                await asyncio.Event().wait()

        class Sender:
            def __init__(self, *args, **kwargs):
                self.connected = False
                self.disconnected = 0
                created.append(self)

            async def connect(self, connection):
                self.connected = True
                await handshake("connect")

            async def send(self, request):
                await handshake("import")

            async def disconnect(self):
                self.disconnected += 1
                self.connected = False

        class Base:
            _borrow_exported_sender = TelegramBaseClient._borrow_exported_sender

            def __init__(self):
                self._borrow_sender_lock = asyncio.Lock()
                self._borrowed_senders = {}
                self._log = defaultdict(lambda: logging.getLogger("test"))
                self._proxy = self._local_addr = None
                self._init_request = SimpleNamespace(query=None)

            async def _get_dc(self, dc_id):
                return SimpleNamespace(id=dc_id, ip_address="127.0.0.1", port=443)

            def _connection(self, *args, **kwargs):
                return object()

            async def __call__(self, request):
                await handshake("export")
                return SimpleNamespace(id=1, bytes=b"auth")

        class Client(module.NativeVideoIteratorOwner, Base):
            pass

        monkeypatch.setattr(module, "MTProtoSender", Sender)
        client = Client()
        with pytest.raises(TimeoutError):
            async with module._idle_timeout(0.05):
                await client._borrow_exported_sender(2)
        assert entered.is_set()
        assert len(created) == 1
        assert created[0].disconnected == 1
        assert not created[0].connected
        assert not client._borrowed_senders
        assert not client._borrow_sender_lock.locked()

    asyncio.run(scenario())


@pytest.mark.parametrize("stalled", [False, True])
def test_native_cdn_client_sender_is_owned_until_disconnect(stalled):
    import logging
    from collections import defaultdict
    from telethon.client.downloads import _DirectDownloadIter
    from telethon.sessions import MemorySession

    async def scenario():
        created = []

        class Sender:
            def __init__(self):
                self.auth_key = None
                self.connected = False
                self.disconnected = 0

            async def connect(self, connection):
                self.connected = True
                if stalled:
                    await asyncio.Event().wait()

            async def disconnect(self):
                self.connected = False
                self.disconnected += 1

        class Base:
            def __init__(self, session, api_id, api_hash, **kwargs):
                self.session = session
                self.api_id = api_id
                self.api_hash = api_hash
                self._sender = Sender()
                created.append(self)
                self._exported_sessions = {}
                self._proxy = self._local_addr = None
                self._timeout = 10
                self._log = defaultdict(lambda: logging.getLogger("test"))
                self.loop = asyncio.get_running_loop()

            async def _get_dc(self, dc_id, *, cdn=False):
                assert cdn
                return SimpleNamespace(id=dc_id, ip_address="127.0.0.1", port=443)

            def _connection(self, *args, **kwargs):
                return object()

        class Client(module.NativeVideoIteratorOwner, Base):
            pass

        session = MemorySession()
        session.set_dc(1, "127.0.0.1", 443)
        client = Client(session, 1, "hash")
        stream = object.__new__(_DirectDownloadIter)
        stream.client = client
        cdn_senders = []
        redirect = SimpleNamespace(dc_id=3, file_token=b"token")
        scope = module._native_iterators.set((client, asyncio.current_task(), [stream], cdn_senders))
        try:
            async def init():
                async with module._idle_timeout(0.05):
                    await stream._init(None, 3, 0, module.CHUNK_BYTES,
                                       module.CHUNK_BYTES, module.CHUNK_BYTES,
                                       module.CHUNK_BYTES, None, cdn_redirect=redirect)
            if stalled:
                with pytest.raises(TimeoutError):
                    await init()
                assert not cdn_senders
            else:
                await init()
                assert cdn_senders == [created[1]._sender]
                await module._close_native_iterators([stream], None, cdn_senders)
            assert len(created) == 2
            assert created[1]._sender.disconnected == 1
            assert not created[1]._sender.connected
            assert client._sender.disconnected == 0
        finally:
            module._native_iterators.reset(scope)

    asyncio.run(scenario())


@pytest.mark.parametrize("mode", ["idle", "external", "both"])
def test_native_close_failure_during_cancellation_preserves_terminal_idle_error(mode):
    from telethon.client.downloads import _DirectDownloadIter

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()

        class Base:
            async def _return_exported_sender(self, exported):
                entered.set()
                await release.wait()
                raise OSError("sender return failed")

            def _iter_download(self):
                stream = object.__new__(_DirectDownloadIter)
                stream.client = self
                stream._sender = object()
                stream._exported = True
                return stream

        class Client(module.NativeVideoIteratorOwner, Base):
            pass

        stream = Client()._iter_download()
        async def close():
            async with module._idle_timeout(0.02 if mode != "external" else 60):
                await stream.close()

        task = asyncio.create_task(close())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            if mode != "external":
                await asyncio.sleep(0.05)
            if mode != "idle":
                task.cancel()
                await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        if mode == "idle":
            with pytest.raises(module.VideoDownloadCleanupFailed) as caught:
                await task
            assert isinstance(caught.value.__cause__, OSError)
        else:
            with pytest.raises(asyncio.CancelledError):
                await task
        assert stream._sender is None

    asyncio.run(scenario())


@pytest.mark.parametrize("other_error,expected", [
    (module.VideoDownloadStalled("idle"), errors.FloodWaitError),
    (OSError("disk full"), OSError),
    (module.VideoDownloadCleanupFailed("cleanup"), module.VideoDownloadCleanupFailed),
    (asyncio.CancelledError(), asyncio.CancelledError),
])
def test_range_error_priority_preserves_explicit_flood_wait(monkeypatch, other_error, expected):
    async def run_range(client, document, writer, first, stop, stopped, cleanup_errors):
        if first == 0:
            raise errors.FloodWaitError(request=None, capture=45)
        raise other_error

    monkeypatch.setattr(module, "_run_range", run_range)
    waits = module.WaitObservation()
    with pytest.raises(expected):
        asyncio.run(module._read_window(None, None, None, [(0, 1), (1, 2)], waits))
    assert waits.explicit_seconds == 45
