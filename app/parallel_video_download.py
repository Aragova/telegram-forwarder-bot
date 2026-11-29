"""Bounded adaptive read-only downloads; one existing media slot per file."""
from __future__ import annotations

import asyncio
import contextvars
import logging
import os
import re
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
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
    lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    users: int = 0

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
_WAIT_LOG = re.compile(r"Sleeping(?: early)? for (\d+)s .* on GetFileRequest flood wait")


class _WaitLogFilter(logging.Filter):
    """Observe short waits before preserving the original logging threshold."""
    def __init__(self, threshold: int):
        super().__init__()
        self.threshold = threshold

    def filter(self, record):
        observation = _observation.get()
        if observation is not None:
            match = _WAIT_LOG.search(record.getMessage())
            if match:
                observation.count += 1
                observation.requested_seconds += int(match.group(1))
        return record.levelno >= self.threshold


_wait_log_users = 0
_wait_log_filter: _WaitLogFilter | None = None
_wait_log_original_level = logging.NOTSET


@contextmanager
def _observe_waits(waits: WaitObservation):
    """Shared logger filter; per-task observations, no extra production logs."""
    global _wait_log_users, _wait_log_filter, _wait_log_original_level
    telethon_logger = logging.getLogger("telethon.client.users")
    if _wait_log_users == 0:
        _wait_log_original_level = telethon_logger.level
        threshold = telethon_logger.getEffectiveLevel()
        _wait_log_filter = _WaitLogFilter(threshold)
        telethon_logger.addFilter(_wait_log_filter)
        telethon_logger.setLevel(min(threshold, logging.INFO))
    _wait_log_users += 1
    token = _observation.set(waits)
    try:
        yield
    finally:
        _observation.reset(token)
        _wait_log_users -= 1
        if _wait_log_users == 0:
            telethon_logger.setLevel(_wait_log_original_level)
            if _wait_log_filter is not None:
                telethon_logger.removeFilter(_wait_log_filter)
                _wait_log_filter = None


def _profile_for(profiles: dict, dc_id: int) -> DownloadProfile:
    # Never evict a profile that owns or is waiting for its DC lock.
    if dc_id not in profiles and len(profiles) >= 32:
        idle = next((key for key, profile in profiles.items() if not profile.users), None)
        if idle is not None:
            profiles.pop(idle)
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
        await _await_owned(asyncio.create_task(stream.close()))
    except Exception:
        if not failed:
            raise
        # An iterator can fail before its exported sender exists. The
        # original FloodWait/CDN/connection exception must survive cleanup.
        logger.debug("VIDEO_DOWNLOAD_ITERATOR_CLOSE_AFTER_ERROR", exc_info=True)


async def _drain_file_io(task: asyncio.Future) -> None:
    # asyncio.wait does not cancel its input or raise the thread's exception.
    # A repeated cancellation must unwind only after the operation is done.
    try:
        await asyncio.wait({task})
    finally:
        if not task.done():
            await _drain_file_io(task)


async def _await_owned(task: asyncio.Future):
    """Do not release a resource until its owned operation has settled."""
    try:
        return await asyncio.shield(task)
    finally:
        try:
            if not task.done():
                await _drain_file_io(task)
        finally:
            if task.done() and not task.cancelled():
                task.exception()


async def _file_io(operation, *args):
    return await _await_owned(asyncio.create_task(asyncio.to_thread(operation, *args)))


class _TemporaryDownload:
    """Synchronous filesystem primitives, called exclusively via _file_io."""
    def __init__(self, path: Path):
        self.path = path
        self.partial: Path | None = None
        self.output = None
        self.published = False

    def open(self):
        if os.path.lexists(self.path):
            raise FileExistsError(self.path)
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
        # An exclusive hard link publishes the complete sibling file atomically
        # without replacing a destination owned by another download.
        os.link(self.partial, self.path)
        self.published = True
        self.partial.unlink()

    def cleanup(self, *, keep_published: bool):
        try:
            if self.output is not None:
                self.output.close()
        finally:
            if self.published and not keep_published:
                self.path.unlink(missing_ok=True)
            if self.partial is not None:
                self.partial.unlink(missing_ok=True)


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
    group = asyncio.gather(*tasks)
    try:
        # Shield the group so the parent controls the single cancellation
        # of its ranges. Cleanup must settle even on repeated cancellation.
        await asyncio.shield(group)
    except BaseException as exc:
        for task in tasks:
            if not task.done():
                task.cancel()
        try:
            results = await _await_owned(asyncio.gather(*tasks, return_exceptions=True))
        finally:
            if group.done() and not group.cancelled():
                group.exception()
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
        elif first > 0 and stop - first == WINDOW_PARTS and len(ranges) == streams:
            # The first window may include authentication/DC connection setup.
            # It is not a comparable baseline for a warm four-stream window.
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
    profile.users += 1
    try:
        # One eligible download per source DC on this proxy. Different DCs
        # may still use the existing separate media slots.
        async with profile.lock:
            waits = WaitObservation()
            with _observe_waits(waits):
                return await _download_profiled(client, message, document, file, progress_callback, profile, waits)
    finally:
        profile.users -= 1


async def _download_profiled(client, message, document, file, progress_callback, profile, waits):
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
                if await _file_io(os.path.lexists, file):
                    raise FileExistsError(file)
                return await client.download_media(message, file=file, progress_callback=progress_callback)
            except RATE_ERRORS as exc:
                profile.rate_limited(time.monotonic(), _wait_seconds(exc))
                raise
    finally:
        if waits.count:
            profile.rate_limited(time.monotonic(), waits.requested_seconds)
        logger.info(
            "VIDEO_DOWNLOAD_DC_SUMMARY | dc_id=%s | observed_flood_waits=%s | "
            "requested_wait_seconds=%s | next_streams=%s",
            document.dc_id, waits.count, waits.requested_seconds, profile.streams,
        )
