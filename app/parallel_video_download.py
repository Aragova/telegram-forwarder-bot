"""Bounded adaptive read-only downloads; one existing media slot per file."""
from __future__ import annotations

import asyncio
import contextvars
import logging
import os
import re
import stat
import tempfile
import time
from weakref import WeakMethod
from contextlib import asynccontextmanager, contextmanager, suppress
from copy import copy
from dataclasses import dataclass, field
from pathlib import Path

from telethon import errors, functions, types, utils
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.client import downloads as telethon_downloads

from .config import settings
from .transport_policy import TransportRateLimited

logger = logging.getLogger("forwarder")
CHUNK_BYTES = 512 * 1024
MIN_PARALLEL_BYTES = 32 * 1024 * 1024
WINDOW_PARTS = 64  # 32 MiB; at most four outstanding requests.
COOLDOWN_SEC = 300
PROBE_INTERVAL_SEC = 600
CHUNK_IDLE_TIMEOUT_SEC = 90.0
NATIVE_IDLE_TIMEOUT_SEC = 90.0
ITERATOR_CLOSE_WARN_SEC = 30.0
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
    next_probe_at: float = 0.0
    cooldown_until: float = 0.0
    lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    users: int = 0

    def choose(self, now: float) -> int:
        if now < self.cooldown_until:
            return 1
        if self.streams == 1 or (self.next_probe_at and now >= self.next_probe_at):
            self.streams = 2
            self.next_probe_at = 0.0
        return self.streams

    def rate_limited(self, now: float, seconds: float) -> None:
        self.streams = 1
        self.next_probe_at = 0.0
        self.cooldown_until = max(self.cooldown_until, now + max(COOLDOWN_SEC, seconds))

    def can_probe(self, now: float) -> bool:
        return self.choose(now) == 2 and not self.next_probe_at

    def confirm_probe(self, *, baseline_bps: float, probe_bps: float, now: float) -> None:
        if self.can_probe(now):
            self.streams = 4 if probe_bps >= baseline_bps * 1.10 else 2
            self.next_probe_at = now + PROBE_INTERVAL_SEC


@dataclass
class WaitObservation:
    count: int = 0
    requested_seconds: int = 0
    longest_seconds: int = 0
    explicit_seconds: int = 0


_observation = contextvars.ContextVar("video_download_wait_observation", default=None)
_active_idle = contextvars.ContextVar("video_download_idle_deadline", default=None)
_WAIT_LOG = re.compile(r"Sleeping(?: early)? for (\d+)s .* on Get(?:Cdn)?FileRequest flood wait")


@asynccontextmanager
async def _idle_timeout(seconds):
    try:
        async with asyncio.timeout(seconds) as deadline:
            token = _active_idle.set((asyncio.current_task(), deadline, seconds))
            try:
                yield deadline
            finally:
                _active_idle.reset(token)
    except TimeoutError as exc:
        # asyncio.timeout converts only its own cancellation, not an external
        # cancellation or a concurrent shutdown. Classify cleanup failures here
        # instead of replacing CancelledError inside the protected operation.
        cancellation = exc.__cause__
        if isinstance(cancellation, asyncio.CancelledError):
            failure = getattr(cancellation, "_video_cleanup_failure", None)
            if failure is not None:
                raise VideoDownloadCleanupFailed("Native iterator close failed") from failure
        raise


def _extend_idle_for_flood(seconds):
    active = _active_idle.get()
    if active is None:
        return
    owner, deadline, budget = active
    try:
        if asyncio.current_task() is owner and not deadline.expired():
            end = asyncio.get_running_loop().time() + seconds + budget
            deadline.reschedule(max(deadline.when(), end))
    except RuntimeError:
        # Logging must not alter download behavior outside an active timer.
        return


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
                seconds = int(match.group(1))
                observation.requested_seconds += seconds
                observation.longest_seconds = max(observation.longest_seconds, seconds)
                _extend_idle_for_flood(seconds)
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


class VideoDownloadStalled(TimeoutError):
    """No new Telegram data within the bounded read interval."""


class _RangeCleanupFailed(RuntimeError):
    """A failed close must not authorize fallback to another download."""


class VideoDownloadCleanupFailed(_RangeCleanupFailed):
    """Native iterator ownership could not be released safely."""


async def _close_preserving_error(stream, failure, cleanup_errors):
    try:
        # Telethon clears its _sender in close() even if cancellation
        # interrupts _return_exported_sender. Never cancel that handoff.
        closing = asyncio.create_task(stream.close())

        def warn_slow_close():
            if not closing.done():
                logger.warning("VIDEO_DOWNLOAD_ITERATOR_CLOSE_SLOW | elapsed_sec=%s | action=await_sender_return",
                               ITERATOR_CLOSE_WARN_SEC)

        timer = asyncio.get_running_loop().call_later(ITERATOR_CLOSE_WARN_SEC, warn_slow_close)
        try:
            await _await_owned(closing)
        finally:
            timer.cancel()
    except Exception as exc:
        # Telethon 1.x may fail before _sender exists. Do not mask the
        # original initialization error by trying to return a missing sender.
        if (
            failure is not None and isinstance(exc, AttributeError)
            and getattr(exc, "name", None) == "_sender" and not hasattr(stream, "_sender")
        ):
            return
        # Keep both outcomes until the coordinator selects an error.
        # A successful range with a failed close is not a successful range.
        cleanup_errors.append(exc)
        logger.warning("VIDEO_DOWNLOAD_ITERATOR_CLOSE_FAILED", exc_info=True)


async def _drain_file_io(task: asyncio.Future) -> None:
    # asyncio.wait never cancels the owned task. Preserve the original
    # cancellation and delay only subsequent cancellation deliveries while
    # its owner settles; the finally block always propagates the original.
    try:
        await asyncio.wait({task})
    except asyncio.CancelledError:
        try:
            while not task.done():
                with suppress(asyncio.CancelledError):
                    await asyncio.wait({task})
        finally:
            raise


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
    """Own a staging file, then reserve the destination exclusively at commit.

    The media cache is private to cooperating application writers. The
    reservation uses O_EXCL and the rename stays on the same filesystem.
    No hard links, cross-filesystem copies or overwrites of other owners.
    """
    def __init__(self, path: Path):
        self.path = path
        self.partial: Path | None = None
        self.output = None
        self.destination_identity: tuple[int, int] | None = None

    @staticmethod
    def _identity(stat_result):
        return stat_result.st_dev, stat_result.st_ino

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

    def prepare_legacy(self) -> str:
        # Telethon opens this exact existing path in wb mode, truncating
        # previous range data. It never receives the destination path.
        self.output.close()
        return str(self.partial)

    def _reserve_destination(self):
        fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            self.destination_identity = self._identity(os.fstat(fd))
        finally:
            os.close(fd)

    def publish(self, expected_size: int | None):
        if not self.output.closed:
            self.output.flush()
            self.output.close()
        if self.partial is None:
            raise OSError("Missing owned staging file")
        stat_result = self.partial.stat()
        if stat_result.st_size <= 0 or (expected_size is not None and stat_result.st_size != expected_size):
            raise OSError("Incomplete Telegram document download")
        self._reserve_destination()
        if self._identity(self.path.lstat()) != self.destination_identity:
            raise FileExistsError(self.path)
        os.replace(self.partial, self.path)
        self.destination_identity = self._identity(stat_result)

    def _remove_owned_destination(self):
        if self.destination_identity is None:
            return
        try:
            actual = self._identity(self.path.lstat())
        except FileNotFoundError:
            return
        if actual == self.destination_identity:
            self.path.unlink(missing_ok=True)

    def cleanup(self):
        try:
            if self.output is not None:
                self.output.close()
        finally:
            try:
                self._remove_owned_destination()
            finally:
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


async def _read_range(client, document, writer: _DownloadWriter, first: int, stop: int, stopped: asyncio.Event, cleanup_errors):
    if stopped.is_set():
        return
    offset = first * CHUNK_BYTES
    end = min(stop * CHUNK_BYTES, writer.size)
    stream = client.iter_download(
        document, offset=offset, limit=stop - first,
        request_size=CHUNK_BYTES, chunk_size=CHUNK_BYTES,
        file_size=writer.size, dc_id=document.dc_id,
    )
    failure = None
    try:
        iterator = aiter(stream)
        # Stop before the next RPC instead of interrupting an in-flight
        # Telethon request or its internal exported-sender cleanup.
        while offset < end and not stopped.is_set():
            try:
                async with _idle_timeout(CHUNK_IDLE_TIMEOUT_SEC):
                    chunk = await anext(iterator)
            except TimeoutError as exc:
                logger.warning("VIDEO_DOWNLOAD_STALLED | transport=telethon | offset=%s | timeout_sec=%s",
                               offset, CHUNK_IDLE_TIMEOUT_SEC)
                raise VideoDownloadStalled("Таймаут получения фрагмента видео") from exc
            except StopAsyncIteration:
                break
            if stopped.is_set():
                return
            expected = min(CHUNK_BYTES, writer.size - offset)
            if len(chunk) != expected or offset + expected > end:
                raise OSError("Unexpected Telegram download chunk size or offset")
            await writer.write(offset, chunk)
            offset += expected
        if not stopped.is_set() and offset != end:
            raise OSError("Telegram download range ended prematurely")
    except BaseException as exc:
        failure = exc
        stopped.set()
        raise
    finally:
        await _close_preserving_error(stream, failure, cleanup_errors)


def _wait_seconds(exc):
    return max(1, int(getattr(exc, "retry_after_seconds", getattr(exc, "seconds", 1))))


def _longest_rate_limit(exceptions) -> errors.FloodWaitError | TransportRateLimited | None:
    selected = None
    for item in exceptions:
        if isinstance(item, (errors.FloodWaitError, TransportRateLimited)):
            if selected is None or _wait_seconds(item) > _wait_seconds(selected):
                selected = item
    return selected


async def _run_range(client, document, writer, first, stop, stopped, cleanup_errors):
    try:
        await _read_range(client, document, writer, first, stop, stopped, cleanup_errors)
    except BaseException:
        stopped.set()
        raise


async def _read_window(client, document, writer, ranges, waits):
    stopped = asyncio.Event()
    cleanup_errors: list[Exception] = []
    group = asyncio.gather(*(
        _run_range(client, document, writer, first, stop, stopped, cleanup_errors)
        for first, stop in ranges
    ), return_exceptions=True)
    try:
        results = await asyncio.shield(group)
    finally:
        try:
            if not group.done():
                stopped.set()
                await _drain_file_io(group)
        finally:
            if group.done() and not group.cancelled():
                limit = _longest_rate_limit([*group.result(), *cleanup_errors])
                if limit is not None:
                    waits.explicit_seconds = max(waits.explicit_seconds, _wait_seconds(limit))
    # Preserve external cancellation. Independently of other range errors,
    # an unconfirmed sender return prohibits another transfer. Explicit
    # rate-limit observations remain recorded by the finally block above.
    for result in results:
        if isinstance(result, asyncio.CancelledError):
            raise result
    typed_failure = next((item for item in results if isinstance(item, VideoDownloadCleanupFailed)), None)
    close_failure = next((item for item in cleanup_errors if not isinstance(item, RATE_ERRORS)), None)
    if typed_failure is not None or close_failure is not None:
        primary = next((item for item in results if isinstance(item, BaseException)
                        and not isinstance(item, VideoDownloadCleanupFailed)), None)
        logger.error("VIDEO_RANGE_SENDER_CLEANUP_FAILED | errors=%s",
                     [type(item).__name__ for item in (*results, *cleanup_errors)
                      if isinstance(item, BaseException)])
        # Preserve the primary error as the cause for diagnostics, while
        # giving the worker a single terminal cleanup-failure type.
        raise VideoDownloadCleanupFailed("Не удалось безопасно закрыть соединение скачивания Telegram") from (
            primary if primary is not None else typed_failure or close_failure
        )
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, (*RATE_ERRORS, *_FALLBACK_ERRORS, VideoDownloadStalled)):
            raise result
    limit = _longest_rate_limit([*results, *cleanup_errors])
    if isinstance(limit, errors.FloodWaitError):
        raise limit
    if isinstance(limit, TransportRateLimited):
        raise limit
    for result in results:
        if isinstance(result, BaseException):
            raise result


async def _download_windows(client, document, writer, profile, waits):
    parts = (writer.size + CHUNK_BYTES - 1) // CHUNK_BYTES
    baseline = None  # A tentative probe belongs only to this file.
    for first in range(0, parts, WINDOW_PARTS):
        stop = min(first + WINDOW_PARTS, parts)
        now = time.monotonic()
        streams = profile.choose(now)
        full_window = stop - first == WINDOW_PARTS
        probing = baseline is not None and full_window and profile.can_probe(now)
        if probing:
            streams = 4
        ranges = _ranges(first, stop, streams)
        start = time.monotonic()
        before = writer.downloaded
        wait_count = waits.count
        await _read_window(client, document, writer, ranges, waits)
        now = time.monotonic()
        bps = (writer.downloaded - before) / max(now - start, 0.001)
        new_waits = waits.count - wait_count
        if new_waits:
            profile.rate_limited(now, waits.longest_seconds)
            baseline = None
        elif probing:
            profile.confirm_probe(baseline_bps=baseline, probe_bps=bps, now=now)
            baseline = None
        elif (
            first > 0 and full_window and parts - stop >= WINDOW_PARTS
            and streams == 2 and profile.can_probe(now)
        ):
            # Skip connection warm-up. Only start a probe if another full
            # window is available, so no unconfirmed state escapes the file.
            baseline = bps
        logger.info(
            "VIDEO_DOWNLOAD_DC_WINDOW | dc_id=%s | streams=%s | bytes=%s | "
            "elapsed_sec=%.3f | speed_mib_sec=%.3f | flood_waits=%s | next_streams=%s",
            document.dc_id, len(ranges), writer.downloaded - before, now - start,
            bps / (1024 * 1024), new_waits, profile.streams,
        )


# Telethon 1.x native _download_file does not close its iterator on
# cancellation. Capture only iterators belonging to this client and task;
# leave Telethon's CDN, file-reference and decryption implementation intact.
_native_iterators = contextvars.ContextVar("native_video_iterators", default=None)


class NativeVideoIteratorOwner:
    """Protect Telethon iterator ownership, including internal EOF close."""

    async def _create_exported_sender(self, dc_id):
        # Telethon 1.x registers a newly exported sender only after the
        # authorization handshake returns. Under a video idle deadline we
        # must own the temporary connection from construction, not from
        # the later registry insertion. Other operations retain upstream
        # behavior and the existing _borrow_exported_sender lock.
        active = _active_idle.get()
        if active is None or active[0] is not asyncio.current_task():
            return await super()._create_exported_sender(dc_id)

        dc = await self._get_dc(dc_id)
        sender = MTProtoSender(None, loggers=self._log)
        try:
            connection = self._connection(
                dc.ip_address, dc.port, dc.id,
                loggers=self._log, proxy=self._proxy, local_addr=self._local_addr,
            )
            await sender.connect(connection)
            exported = await self(functions.auth.ExportAuthorizationRequest(dc_id))
            init = copy(self._init_request)
            init.query = functions.auth.ImportAuthorizationRequest(id=exported.id, bytes=exported.bytes)
            await sender.send(functions.InvokeWithLayerRequest(LAYER, init))
        except BaseException as failure:
            # Even a partially completed connect/authentication can own
            # sockets. Do not release the borrow lock before they settle.
            try:
                await _await_owned(asyncio.create_task(sender.disconnect()))
            except Exception as cleanup:
                logger.exception("VIDEO_EXPORTED_SENDER_CLEANUP_FAILED | dc_id=%s", dc_id)
                if not isinstance(failure, asyncio.CancelledError) or active[1].expired():
                    raise VideoDownloadCleanupFailed("Не удалось закрыть соединение Telegram при авторизации") from cleanup
            raise
        return sender

    async def _get_cdn_client(self, cdn_redirect):
        # Telethon 1.x creates a separate client before connecting its sender.
        # An idle timeout during that connect must not orphan the socket.
        active = _active_idle.get()
        if active is None or active[0] is not asyncio.current_task():
            return await super()._get_cdn_client(cdn_redirect)

        session = self._exported_sessions.get(cdn_redirect.dc_id)
        if not session:
            dc = await self._get_dc(cdn_redirect.dc_id, cdn=True)
            session = await utils.maybe_async(self.session.clone())
            await utils.maybe_async(session.set_dc(dc.id, dc.ip_address, dc.port))
            self._exported_sessions[cdn_redirect.dc_id] = session

        client = self.__class__(
            session, self.api_id, self.api_hash, proxy=self._proxy,
            timeout=self._timeout, loop=self.loop,
        )
        sender = client._sender
        try:
            session.auth_key = self._sender.auth_key
            await sender.connect(self._connection(
                session.server_address, session.port, session.dc_id,
                loggers=self._log, proxy=self._proxy, local_addr=self._local_addr,
            ))
        except BaseException as failure:
            # Close the temporary sender, not the cached session shared by CDN reads.
            try:
                await _await_owned(asyncio.create_task(sender.disconnect()))
            except Exception as cleanup:
                logger.exception("VIDEO_CDN_SENDER_CLEANUP_FAILED | dc_id=%s", cdn_redirect.dc_id)
                if not isinstance(failure, asyncio.CancelledError) or active[1].expired():
                    raise VideoDownloadCleanupFailed("Не удалось закрыть соединение Telegram CDN") from cleanup
            raise

        scope = _native_iterators.get()
        if scope is not None and scope[0] is self and scope[1] is asyncio.current_task():
            scope[3].append(sender)
        return client

    def _iter_download(self, *args, **kwargs):
        stream = super()._iter_download(*args, **kwargs)
        # Telethon also calls self.close() *inside* anext() at EOF. Guard
        # that call before applying any idle deadline around the iterator.
        # A weak bound method avoids a stream -> closure -> stream cycle.
        original_close = WeakMethod(stream.close)

        async def close_owned():
            close = original_close()
            if close is not None:
                closing = asyncio.create_task(close())
                try:
                    await _await_owned(closing)
                except asyncio.CancelledError as cancellation:
                    # _await_owned drains the child before propagating
                    # cancellation. Carry its outcome to the timeout boundary
                    # while unconditionally propagating cancellation itself.
                    if closing.done() and not closing.cancelled():
                        failure = closing.exception()
                        if failure is not None:
                            logger.error("VIDEO_NATIVE_CLOSE_FAILED_DURING_CANCEL", exc_info=(
                                type(failure), failure, failure.__traceback__,
                            ))
                            active = _active_idle.get()
                            if active is not None and active[0] is asyncio.current_task():
                                cancellation.__dict__["_video_cleanup_failure"] = failure
                    raise
                except AttributeError as exc:
                    if getattr(exc, "name", None) == "_sender":
                        raise
                    raise VideoDownloadCleanupFailed("Native iterator close failed") from exc
                except Exception as exc:
                    raise VideoDownloadCleanupFailed("Native iterator close failed") from exc

        stream.close = close_owned
        scope = _native_iterators.get()
        if scope is not None and scope[0] is self and scope[1] is asyncio.current_task():
            scope[2].append(stream)
        return stream


async def _close_native_iterators(streams, failure, cdn_senders=()):
    cleanup_errors = []
    for stream in reversed(streams):
        # The native iterator closes itself on EOF; Telethon close is
        # idempotent. Skip already settled senders, including failed init.
        if getattr(stream, "_sender", object()) is None:
            continue
        await _close_preserving_error(stream, failure, cleanup_errors)
    for sender in reversed(cdn_senders):
        try:
            await _await_owned(asyncio.create_task(sender.disconnect()))
        except Exception as exc:
            cleanup_errors.append(exc)
            logger.warning("VIDEO_CDN_SENDER_CLOSE_FAILED", exc_info=True)
    if cleanup_errors:
        if isinstance(failure, asyncio.CancelledError):
            logger.error("VIDEO_DOWNLOAD_NATIVE_CLEANUP_FAILED_DURING_CANCEL")
            return
        if failure is not None:
            logger.error("VIDEO_DOWNLOAD_NATIVE_CLEANUP_FAILED | primary=%s", type(failure).__name__)
        raise VideoDownloadCleanupFailed("Telegram native iterator cleanup failed") from cleanup_errors[0]


async def _download_legacy(client, message, output, progress_callback):
    staging = await _file_io(output.prepare_legacy)
    loop = asyncio.get_running_loop()
    high_water = 0
    deadline = None

    def report(current, total):
        nonlocal high_water
        if current > high_water:
            high_water = current
            if deadline is not None and not deadline.expired():
                deadline.reschedule(loop.time() + NATIVE_IDLE_TIMEOUT_SEC)
        if progress_callback is not None:
            progress_callback(current, total)

    streams = []
    cdn_senders = []
    token = _native_iterators.set((client, asyncio.current_task(), streams, cdn_senders))
    failure = None
    try:
        try:
            async with _idle_timeout(NATIVE_IDLE_TIMEOUT_SEC) as deadline:
                result = await client.download_media(message, file=staging, progress_callback=report)
        except TimeoutError as exc:
            logger.warning("VIDEO_DOWNLOAD_STALLED | transport=telethon_native | bytes=%s | timeout_sec=%s",
                           high_water, NATIVE_IDLE_TIMEOUT_SEC)
            raise VideoDownloadStalled("Нет прогресса скачивания видео через Telethon") from exc
    except BaseException as exc:
        failure = exc
        raise
    finally:
        _native_iterators.reset(token)
        if streams or cdn_senders:
            # Even repeated external cancellation must not release the media
            # slot before all borrowed and temporary CDN senders settle.
            await _await_owned(asyncio.create_task(
                _close_native_iterators(streams, failure, cdn_senders),
            ))
    if result is None:
        return False
    if Path(result) != Path(staging):
        raise OSError("Unexpected Telegram fallback output path")
    return True


async def _download_atomic(client, message, document, path, progress_callback, profile, waits):
    """One file transaction for both native and ranged downloads."""
    output = _TemporaryDownload(path)
    completed = False
    size = getattr(document, "size", None)
    expected_size = size if isinstance(size, int) and size > 0 else None
    try:
        await _file_io(output.open)
        if profile is None:
            if not await _download_legacy(client, message, output, progress_callback):
                return None
        else:
            writer = _DownloadWriter(output, expected_size, progress_callback)
            try:
                await _download_windows(client, document, writer, profile, waits)
                if writer.downloaded != writer.size:
                    raise OSError("Incomplete Telegram document download")
            except _FALLBACK_ERRORS:
                logger.info("VIDEO_PARALLEL_FALLBACK | dc_id=%s | mode=download_media", document.dc_id)
                if progress_callback is not None:
                    progress_callback(0, document.size)
                if not await _download_legacy(client, message, output, progress_callback):
                    return None
        await _file_io(output.publish, expected_size)
        completed = True
        return str(path)
    finally:
        if not completed:
            try:
                await _file_io(output.cleanup)
            except Exception:
                logger.exception("VIDEO_DOWNLOAD_PARTIAL_CLEANUP_FAILED")


class CacheFileChanged(Exception):
    """The borrowed cache entry disappeared or changed before publication."""


def _cache_signature(metadata):
    return (metadata.st_dev, metadata.st_ino, metadata.st_size,
            metadata.st_mtime_ns, metadata.st_ctime_ns)


def _copy_verified_cache(source, partial, expected_size, metadata):
    """Copy from one verified descriptor, with bounded reads and no path reopen."""
    try:
        # O_NONBLOCK also prevents a substituted FIFO from blocking the worker.
        borrowed = open(source, "rb", opener=lambda path, flags: os.open(path, flags | getattr(os, "O_NONBLOCK", 0)))
    except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
        raise CacheFileChanged("Файл кеша Bot API изменился") from None
    with borrowed:
        before = os.fstat(borrowed.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_size != expected_size
                or _cache_signature(before) != _cache_signature(metadata)):
            raise CacheFileChanged("Файл кеша Bot API изменился")
        with open(partial, "wb") as owned:
            remaining = expected_size
            while remaining:
                chunk = borrowed.read(min(1024 * 1024, remaining))
                if not chunk:
                    raise CacheFileChanged("Файл кеша Bot API изменился")
                if owned.write(chunk) != len(chunk):
                    raise OSError("Incomplete local file write")
                remaining -= len(chunk)
        after = os.fstat(borrowed.fileno())
        if _cache_signature(after) != _cache_signature(before):
            raise CacheFileChanged("Файл кеша Bot API изменился")


async def copy_local_video_to_owned_path(source: Path, path: Path, expected_size: int, metadata):
    """Read a borrowed Bot API cache file into the existing owned transaction."""
    output = _TemporaryDownload(path)
    completed = False
    try:
        await _file_io(output.open)
        partial = await _file_io(output.prepare_legacy)
        try:
            await _file_io(_copy_verified_cache, source, partial, expected_size, metadata)
        except OSError as exc:
            # The borrowed cache filename may contain the bot token.
            raise OSError(exc.errno, "Не удалось скопировать файл кеша Bot API") from None
        await _file_io(output.publish, expected_size)
        completed = True
        return str(path)
    finally:
        if not completed:
            try:
                await _file_io(output.cleanup)
            except Exception:
                logger.exception("VIDEO_DOWNLOAD_PARTIAL_CLEANUP_FAILED")


async def _direct_execute(operation):
    return await operation()


async def download_source_video(client, message, *, file, progress_callback, profiles=None, execute=None):
    """Single orchestration boundary: DC admission, bulk admission, file ownership."""
    run = execute if execute is not None else _direct_execute
    document = getattr(message, "document", None)
    if (
        not settings.video_download_parallel
        or not isinstance(document, types.Document)
        or not isinstance(document.size, int)
        or document.size < MIN_PARALLEL_BYTES
        or not callable(getattr(client, "iter_download", None))
    ):
        async def native():
            # Native-only transfers need the same scoped FloodWait observer
            # as native fallback inside a profiled ranged transfer.
            with _observe_waits(WaitObservation()):
                return await _download_atomic(client, message, document, Path(file), progress_callback, None, None)
        return await run(native)

    profile = _profile_for(profiles if profiles is not None else {}, document.dc_id)
    profile.users += 1
    try:
        # A waiter for this DC must not occupy a scarce bulk transport slot.
        async with profile.lock:
            async def admitted():
                return await _download_profiled(client, message, document, file, progress_callback, profile)
            return await run(admitted)
    finally:
        profile.users -= 1


async def _download_profiled(client, message, document, file, progress_callback, profile):
    waits = WaitObservation()
    with _observe_waits(waits):
        logger.info(
            "VIDEO_PARALLEL_DOWNLOAD | dc_id=%s | bytes=%s | chunk_bytes=%s | streams=%s",
            document.dc_id, document.size, CHUNK_BYTES, profile.choose(time.monotonic()),
        )
        try:
            return await _download_atomic(client, message, document, Path(file), progress_callback, profile, waits)
        except RATE_ERRORS as exc:
            waits.explicit_seconds = max(waits.explicit_seconds, _wait_seconds(exc))
            raise
        except VideoDownloadStalled:
            # Retry later at a conservative stream count; never start another
            # transfer before this owned transaction and its ranges settle.
            profile.streams = 1
            profile.next_probe_at = 0.0
            profile.cooldown_until = max(profile.cooldown_until, time.monotonic() + COOLDOWN_SEC)
            raise
        finally:
            if waits.count or waits.explicit_seconds:
                profile.rate_limited(time.monotonic(), max(waits.longest_seconds, waits.explicit_seconds))
            logger.info(
                "VIDEO_DOWNLOAD_DC_SUMMARY | dc_id=%s | observed_flood_waits=%s | "
                "requested_wait_seconds=%s | explicit_wait_seconds=%s | next_streams=%s",
                document.dc_id, waits.count, waits.requested_seconds, waits.explicit_seconds, profile.streams,
            )
