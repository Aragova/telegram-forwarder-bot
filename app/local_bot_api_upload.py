"""Choose a shared local path before an upload; never retry a publication here."""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from urllib.parse import urlsplit

from aiogram.types import FSInputFile

from .config import settings
from .transport import BotTransportProxy

logger = logging.getLogger("forwarder")
MAX_LOCAL_UPLOAD_BYTES = 2_000_000_000


def _shared_file_uri(bot, path: Path, root: str) -> str | None:
    if not root:
        return None
    raw = bot.raw if isinstance(bot, BotTransportProxy) else bot
    api = getattr(getattr(raw, "session", None), "api", None)
    if getattr(api, "is_local", False) is not True:
        return None
    base = getattr(api, "base", None)
    if not isinstance(base, str):
        return None
    try:
        endpoint = urlsplit(base)
        if (
            endpoint.scheme != "http"
            or not endpoint.hostname
            or endpoint.username is not None or endpoint.password is not None
        ):
            return None
        # An explicit shared root is an operator assertion of identical paths
        # and a trusted local-mode API service (including Docker service DNS).
        shared = Path(root)
        if not shared.is_absolute():
            return None
        shared = shared.resolve(strict=True)
        resolved = path.resolve(strict=True)
        if not shared.is_dir() or not resolved.is_relative_to(shared) or not resolved.is_file():
            return None
        if not 0 < resolved.stat().st_size <= MAX_LOCAL_UPLOAD_BYTES:
            return None
        return resolved.as_uri()
    except (OSError, ValueError, RuntimeError):
        return None


async def local_upload_input(bot, path, *, filename=None) -> str | FSInputFile:
    """Select file URI or multipart before any Telegram RPC.

    The configured root must be readable by both services under identical
    absolute paths. Callers retain ownership until the send returns.
    """
    root = settings.local_bot_api_upload_root
    if root:
        uri = await asyncio.to_thread(_shared_file_uri, bot, Path(path), root)
        if uri is not None:
            logger.info("LOCAL_BOT_API_UPLOAD | route=file_uri")
            return uri
    return FSInputFile(path, filename=filename)
