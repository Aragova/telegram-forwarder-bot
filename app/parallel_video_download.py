"""Bounded adaptive read-only downloads; one existing media slot per file."""
from __future__ import annotations

import asyncio
import contextvars
import logging
import os
import re
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from telethon import errors, types
from telethon.client import downloads as telethon_downloads

from .config import settings
from .transport_policy import TransportRateLimited

logger = logging.getLogger("forwarder")
CHUNK_BYTES = 512 * 1024
MIN_PARALLEL_BYTES = 32 * 1024 * 1024
WINDOW_PARTS = 64  # 32 MiB; at most four outstanding requests.
COOLDOWN_SEC = 300
PROBE_INTERVAL_SEC = 600
RATE_ERRORS = (errors.FloodWaitError, TransportRateLimited)


def _fallback_error_types():
    result = [errors.FileReferenceExpiredError]
    for name in ("FileReferenceInvalidError", "FilerefUpgradeNeededError"):
        error_type = getattr(errors, name, None)
        if isinstance(error_type, type) and issubclass(error_type, Exception):
            result.append(error_type)
    # Telethon 1.x handles this internal redirect in download_media, not
    # iter_download. Never implement CDN decryption ourselves.
    redirect = getattr(telethon_downloads, "_CdnRedirect", None)
    if isinstance(redirect, type) and issubclass(redirect, Exception):
        result.append(redirect)
    return tuple(result)


_FALLBACK_ERRORS = _fallback_error_types()


@dataclass
class DownloadProfile:
    """Short-lived measurements scoped to one client's source DC."""
    streams: int = 2
    baseline_bps: float = 0.0
    next_probe_at: float = 0.0
    cooldown_until: float = 0.0

    def choose(self, now: float) -> int:
        if now < self.cooldown_until:
            return 1
        if self.streams == 1 or (self.next_probe_at and now >= self.next_probe_at):
            self.streams = 2
            self.baseline_bps = 0.0
            self.next_probe_at = 0.0
        return self.streams

    def rate_limited(self, now: float, seconds: float) -> None:
        self.streams = 1
        self.baseline_bps = 0.0
        self.next_probe_at = 0.0
        self.cooldown_until = max(self.cooldown_until, now + max(COOLDOWN_SEC, seconds))

    def observe(self, *, streams: int, bps: float, now: float) -> None:
        if now < self.cooldown_until or streams != self.streams:
            return
        if streams == 2 and not self.next_probe_at:
            self.baseline_bps = bps
            self.streams = 4
        elif streams == 4 and not self.next_probe_at:
            if bps < self.baseline_bps * 1.10:
                self.streams = 2
            self.next_probe_at = now + PROBE_INTERVAL_SEC


@dataclass
class WaitObservation:
    count: int = 0
    requested_seconds: int = 0


_observation = contextvars.ContextVar("video_download_wait_observation", default=None)
_WAIT_LOG = re.compile(r"Sleeping for (\d+)s .* on GetFileRequest flood wait")


class _WaitLogHandler(logging.Handler):
    """Observe Telethon's existing short sleeps, without changing its logger."""
    def __init__(self, observation: WaitObservation):
        super().__init__()
        self.observation = observation

    def emit(self, record):
        if _observation.get() is not self.observation:
            return
        match = _WAIT_LOG.search(record.getMessage())
        if match:
            self.observation.count += 1
            self.observation.requested_seconds += int(match.group(1))


def _profile_for(profiles: dict, dc_id: int) -> DownloadProfile:
    # Telegram DC IDs are small; cap cache even if invalid input appears.
    if dc_id not in profiles and len(profiles) >= 32:
        profiles.pop(next(iter(profiles)))
    return profiles.setdefault(dc_id, DownloadProfile())


def _ranges(first: int, stop: int, streams: int):
    count = min(streams, stop - first)
    return [
        (first + (stop - first) * index // count,
         first + (stop - first) * (index + 1) // count)
        for index in range(count)
    ]


async def _close_preserving_error(stream, *, failed: bool):
    try:
        await stream.close()
    except Exception:
        if not failed:
            raise
        # An iterator can fail before its exported sender exists. The
        # original FloodWait/CDN/connection exception must survive cleanup.
        logger.debug("VIDEO_DOWNLOAD_ITERATOR_CLOSE_AFTER_ERROR", exc_info=True)


async def _drain_file_io(task: asyncio.Task) -> None:
    # asyncio.wait does not cancel its input or raise the thread's exception.
    # A repeated cancellation must unwind only after the operation is done.
    try:
        await asyncio.wait({task})
    finally:
        if not task.done():
            await _drain_file_io(task)


async def _file_io(operation, *args):
    """Drain a running filesystem operation before cancellation releases ownership."""
    task = asyncio.create_task(asyncio.to_thread(operation, *args))
    try:
        return await asyncio.shield(task)
    finally:
        try:
            if not task.done():
                await _drain_file_io(task)
        finally:
            if task.done() and not task.cancelled():
                task.exception()


class _TemporaryDownload:
    """Synchronous filesystem primitives, called exclusively via _file_io."""
    def __init__(self, path: Path):
        self.path = path
        self.partial: Path | None = None
        self.output = None
        self.published = False

    def open(self):
        self.output = tempfile.NamedTemporaryFile(
            mode="w+b", prefix=self.path.name + ".", suffix=".part",
            dir=self.path.parent, delete=False,
        )
        self.partial = Path(self.output.name)

    def write(self, offset: int, chunk) -> None:
        self.output.seek(offset)
        if self.output.write(chunk) != len(chunk):
            raise OSError("Incomplete local file write")

    def publish(self, expected_size: int):
        self.output.flush()
        if os.fstat(self.output.fileno()).st_size != expected_size:
            raise OSError("Incomplete Telegram document download")
        self.output.close()
        os.replace(self.partial, self.path)
        self.published = True

    def cleanup(self, *, keep_published: bool):
        try:
            if self.output is not None:
                self.output.close()
        finally:
            if self.partial is not None:
                self.partial.unlink(missing_ok=True)
            if self.published and not keep_published:
                self.path.unlink(missing_ok=True)


class _DownloadWriter:
    def __init__(self, output: _TemporaryDownload, size: int, progress_callback):
        self.output = output
        self.size = size
        self.progress_callback = progress_callback
        self.downloaded = 0
        self._write_lock = asyncio.Lock()

    async def write(self, offset: int, chunk) -> None:
        # Hold the lock across both seek/write and cancellation drainage.
        # No other range can change the shared cursor during a disk write.
        async with self._write_lock:
            await _file_io(self.output.write, offset, chunk)
            self.downloaded += len(chunk)
            if self.progress_callback is not None:
                self.progress_callback(self.downloaded, self.size)


async def _read_range(client, document, writer: _DownloadWriter, first: int, stop: int):
    offset = first * CHUNK_BYTES
    stream = client.iter_download(
        document, offset=offset, limit=stop - first,
        request_size=CHUNK_BYTES, chunk_size=CHUNK_BYTES,
        file_size=writer.size, dc_id=document.dc_id,
    )
    failed = True
    try:
        async for chunk in stream:
            expected = min(CHUNK_BYTES, writer.size - offset)
            if offset >= stop * CHUNK_BYTES or expected <= 0 or len(chunk) != expected:
                raise OSError("Unexpected Telegram download chunk size or offset")
            await writer.write(offset, chunk)
            offset += expected
        if offset != min(stop * CHUNK_BYTES, writer.size):
            raise OSError("Telegram download range ended prematurely")
        failed = False
    finally:
        await _close_preserving_error(stream, failed=failed)


def _wait_seconds(exc):
    return max(1, int(getattr(exc, "retry_after_seconds", getattr(exc, "seconds", 1))))


def _longest_rate_limit(exceptions) -> errors.FloodWaitError | TransportRateLimited | None:
    selected = None
    for item in exceptions:
        if isinstance(item, (errors.FloodWaitError, TransportRateLimited)):
            if selected is None or _wait_seconds(item) > _wait_seconds(selected):
                selected = item
    return selected


async def _read_window(client, document, writer, ranges):
    tasks = [
        asyncio.create_task(_read_range(client, document, writer, first, stop))
        for first, stop in ranges
    ]
    try:
        await asyncio.gather(*tasks)
    except BaseException as exc:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        if not isinstance(exc, asyncio.CancelledError):
            limit = _longest_rate_limit([exc, *results])
            if isinstance(limit, errors.FloodWaitError):
                raise limit
            if isinstance(limit, TransportRateLimited):
                raise limit
        raise


async def _download_windows(client, document, writer, profile, waits):
    parts = (writer.size + CHUNK_BYTES - 1) // CHUNK_BYTES
    for first in range(0, parts, WINDOW_PARTS):
        stop = min(first + WINDOW_PARTS, parts)
        streams = profile.choose(time.monotonic())
        ranges = _ranges(first, stop, streams)
        start = time.monotonic()
        before = writer.downloaded
        wait_count = waits.count
        await _read_window(client, document, writer, ranges)
        now = time.monotonic()
        bps = (writer.downloaded - before) / max(now - start, 0.001)
        new_waits = waits.count - wait_count
        if new_waits:
            profile.rate_limited(now, waits.requested_seconds)
        elif stop - first == WINDOW_PARTS and len(ranges) == streams:
            profile.observe(streams=streams, bps=bps, now=now)
        logger.info(
            "VIDEO_DOWNLOAD_DC_WINDOW | dc_id=%s | streams=%s | bytes=%s | "
            "elapsed_sec=%.3f | speed_mib_sec=%.3f | flood_waits=%s | next_streams=%s",
            document.dc_id, len(ranges), writer.downloaded - before, now - start,
            bps / (1024 * 1024), new_waits, profile.streams,
        )


async def _download_atomic(client, document, path, progress_callback, profile, waits):
    output = _TemporaryDownload(path)
    try:
        await _file_io(output.open)
        writer = _DownloadWriter(output, int(document.size), progress_callback)
        await _download_windows(client, document, writer, profile, waits)
        if writer.downloaded != writer.size:
            raise OSError("Incomplete Telegram document download")
        await _file_io(output.publish, writer.size)
    except BaseException:
        try:
            await _file_io(lambda: output.cleanup(keep_published=False))
        except Exception:
            logger.exception("VIDEO_DOWNLOAD_PARTIAL_CLEANUP_FAILED")
        raise
    return str(path)


async def download_source_video(client, message, *, file, progress_callback, profiles=None):
    """Use 1–4 concurrent requests only for eligible large video documents."""
    document = getattr(message, "document", None)
    if (
        not settings.video_download_parallel
        or not isinstance(document, types.Document)
        or not isinstance(document.size, int)
        or document.size < MIN_PARALLEL_BYTES
        or not callable(getattr(client, "iter_download", None))
    ):
        return await client.download_media(message, file=file, progress_callback=progress_callback)

    profile = _profile_for(profiles if profiles is not None else {}, document.dc_id)
    waits = WaitObservation()
    handler = _WaitLogHandler(waits)
    telethon_logger = logging.getLogger("telethon.client.users")
    token = _observation.set(waits)
    telethon_logger.addHandler(handler)
    logger.info(
        "VIDEO_PARALLEL_DOWNLOAD | dc_id=%s | bytes=%s | chunk_bytes=%s | streams=%s",
        document.dc_id, document.size, CHUNK_BYTES, profile.choose(time.monotonic()),
    )
    try:
        try:
            return await _download_atomic(client, document, Path(file), progress_callback, profile, waits)
        except RATE_ERRORS as exc:
            profile.rate_limited(time.monotonic(), _wait_seconds(exc))
            raise
        except _FALLBACK_ERRORS:
            if waits.count:
                profile.rate_limited(time.monotonic(), waits.requested_seconds)
            logger.info("VIDEO_PARALLEL_FALLBACK | dc_id=%s | mode=download_media", document.dc_id)
            if progress_callback is not None:
                progress_callback(0, document.size)
            # Leave observation active for fallback; the same media slot
            # still owns the operation. No separate retry on FloodWait.
            try:
                return await client.download_media(message, file=file, progress_callback=progress_callback)
            except RATE_ERRORS as exc:
                profile.rate_limited(time.monotonic(), _wait_seconds(exc))
                raise
    finally:
        if waits.count:
            profile.rate_limited(time.monotonic(), waits.requested_seconds)
        telethon_logger.removeHandler(handler)
        handler.close()
        _observation.reset(token)
        logger.info(
            "VIDEO_DOWNLOAD_DC_SUMMARY | dc_id=%s | observed_flood_waits=%s | "
            "requested_wait_seconds=%s | next_streams=%s",
            document.dc_id, waits.count, waits.requested_seconds, profile.streams,
        )
