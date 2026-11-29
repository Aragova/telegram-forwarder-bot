import asyncio
from types import SimpleNamespace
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
        self.download_media = AsyncMock(return_value="legacy")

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
        assert not list(tmp_path.iterdir())
        return "legacy"

    raw.download_media.side_effect = fallback
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == "legacy"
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
    )) == "legacy"
    monkeypatch.setattr(module.settings, "video_download_parallel", True)
    monkeypatch.setattr(module, "MIN_PARALLEL_BYTES", len(data) + 1)
    assert asyncio.run(module.download_source_video(
        raw, message(len(data)), file=str(path), progress_callback=None,
    )) == "legacy"
    assert raw.download_media.await_count == 2
    assert not raw.streams


def test_cancel_cleans_partial_and_closes_both_streams(data, tmp_path):
    async def scenario():
        raw = Raw(data)
        path = tmp_path / "video.mp4"
        task = asyncio.create_task(module.download_source_video(
            raw, message(len(data)), file=str(path), progress_callback=None,
        ))
        while len(raw.streams) < 2:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert all(s.closed for s in raw.streams)
        assert not list(tmp_path.iterdir())
    asyncio.run(scenario())
