"""Bounded, read-only parallel download of a single large Telegram document.

Keep Telethon's DC routing, encrypted transport and FloodWait handling. The
existing media policy owns the entire operation, not each chunk separately.
"""
from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from pathlib import Path

from telethon import errors, types

from .config import settings
from .transport_policy import TransportRateLimited

logger = logging.getLogger("forwarder")
CHUNK_BYTES = 512 * 1024
MIN_PARALLEL_BYTES = 32 * 1024 * 1024

_REFERENCE_ERRORS = tuple(
    cls for name in ("FileReferenceExpiredError", "FileReferenceInvalidError", "FilerefUpgradeNeededError")
    if isinstance(cls := getattr(errors, name, None), type)
)


async def _download_two_ranges(client, document, path: Path, progress_callback):
    size = int(document.size)
    parts = (size + CHUNK_BYTES - 1) // CHUNK_BYTES
    split = (parts + 1) // 2
    downloaded = 0

    # NamedTemporaryFile reserves a unique sibling. No partial result can
    # become the final input of ffmpeg; memory is bounded by two chunks.
    with tempfile.NamedTemporaryFile(
        mode="w+b", prefix=path.name + ".", suffix=".part", dir=path.parent, delete=False,
    ) as output:
        partial = Path(output.name)
        async def read_range(first: int, stop: int):
            nonlocal downloaded
            offset = first * CHUNK_BYTES
            stream = client.iter_download(
                document, offset=offset, limit=stop - first,
                request_size=CHUNK_BYTES, chunk_size=CHUNK_BYTES,
                file_size=size, dc_id=document.dc_id,
            )
            try:
                async for chunk in stream:
                    expected = min(CHUNK_BYTES, size - offset)
                    if offset >= stop * CHUNK_BYTES or expected <= 0 or len(chunk) != expected:
                        raise IOError("Unexpected Telegram download chunk size or offset")
                    # No await between seek and write: both coroutines run on
                    # the same event loop, so the shared file cursor is safe.
                    output.seek(offset)
                    if output.write(chunk) != expected:
                        raise IOError("Incomplete local file write")
                    offset += expected
                    downloaded += expected
                    if progress_callback is not None:
                        progress_callback(downloaded, size)
                if offset != min(stop * CHUNK_BYTES, size):
                    raise IOError("Telegram download range ended prematurely")
            finally:
                await stream.close()

        tasks = []
        try:
            tasks = [
                asyncio.create_task(read_range(0, split)),
                asyncio.create_task(read_range(split, parts)),
            ]
            try:
                await asyncio.gather(*tasks)
            except BaseException as exc:
                for task in tasks:
                    task.cancel()
                results = await asyncio.gather(*tasks, return_exceptions=True)
                # Never hide an explicit Telegram rate limit behind a
                # simultaneous file-reference error and then start a fallback.
                if not isinstance(exc, asyncio.CancelledError):
                    for result in results:
                        if isinstance(result, (errors.FloodWaitError, TransportRateLimited)):
                            raise result
                raise
            output.flush()
            if downloaded != size or os.fstat(output.fileno()).st_size != size:
                raise IOError("Incomplete Telegram document download")
            output.close()
            os.replace(partial, path)
        finally:
            partial.unlink(missing_ok=True)
    return str(path)


async def download_source_video(client, message, *, file, progress_callback):
    """Only large ordinary documents opt into two concurrent requests."""
    document = getattr(message, "document", None)
    if (
        not settings.video_download_parallel
        or not isinstance(document, types.Document)
        or not isinstance(document.size, int)
        or document.size < MIN_PARALLEL_BYTES
        or not callable(getattr(client, "iter_download", None))
    ):
        return await client.download_media(message, file=file, progress_callback=progress_callback)

    logger.info(
        "VIDEO_PARALLEL_DOWNLOAD | bytes=%s | chunk_bytes=%s | streams=2",
        document.size, CHUNK_BYTES,
    )
    try:
        return await _download_two_ranges(client, document, Path(file), progress_callback)
    except _REFERENCE_ERRORS:
        # Public iter_download lacks the message context used by download_media
        # to refresh an expired reference. Return to the original safe path
        # only after both streams have closed and the partial file is gone.
        logger.info("VIDEO_PARALLEL_REFERENCE_FALLBACK | mode=download_media")
        return await client.download_media(message, file=file, progress_callback=progress_callback)
