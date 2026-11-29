"""Prefer the measured local Bot API route when explicitly configured.

The intermediate message is NOT a delivery. Only an isolated owner-controlled
channel may be used. Never return or remove the Bot API server's borrowed file.
"""
from __future__ import annotations

import asyncio
import logging
import stat
from pathlib import Path
from urllib.parse import urlsplit

from aiogram.exceptions import TelegramRetryAfter
from telethon.errors import FloodWaitError

from .config import settings
from .delivery_job_fence import assert_delivery_job_current
from .parallel_video_download import CacheFileChanged, copy_local_video_to_owned_path
from .runtime_utils import run_db
from .send_intent import current_publication_intent
from .transport import BotTransportProxy
from .transport_policy import TransportRateLimited

logger = logging.getLogger("forwarder")
MAX_LOCAL_VIDEO_BYTES = 2_000_000_000


class _CacheFilesystemError(OSError):
    """Operational cache failure; never retry through another transport."""


def _local_endpoint(bot):
    raw = bot.raw if isinstance(bot, BotTransportProxy) else bot
    api = getattr(getattr(raw, "session", None), "api", None)
    if not getattr(api, "is_local", False):
        return False
    base = getattr(api, "base", None)
    if not isinstance(base, str):
        return False
    try:
        url = urlsplit(base)
        return url.scheme == "http" and url.hostname in {"127.0.0.1", "::1", "localhost"}
    except ValueError:
        return False


def _eligible_rule(db, rule_id, staging):
    rules = db.get_all_rules()
    if any(str(staging) in (str(r.source_id), str(r.target_id)) for r in rules):
        return False
    # Fail closed if an unexpected repository row is missing its identity.
    if any(c.get("channel_id") is None or str(c["channel_id"]) == str(staging)
           for c in db.get_channels()):
        return False
    if db.is_campaign_target(str(staging)):
        return False
    rule = next((r for r in rules if r.id == rule_id), None)
    if rule is None or rule.created_by != settings.admin_id:
        return False
    tenant = db.get_tenant_by_admin(settings.admin_id)
    return bool(tenant and db.get_rule_tenant_id(rule_id) == tenant["id"])


async def _verify_staging(bot, reader, staging):
    chat = await bot.get_chat(staging, request_timeout=15)
    if (
        chat.type != "channel" or chat.username
        or getattr(chat, "active_usernames", None)
        or not getattr(chat, "has_protected_content", False)
        or not 0 < (getattr(chat, "message_auto_delete_time", None) or 0) <= 86400
    ):
        return False
    if await bot.get_chat_member_count(staging, request_timeout=15) != 2:
        return False
    user = await reader.get_me()
    if user is None:
        return False
    creator = await bot.get_chat_member(staging, user.id, request_timeout=15)
    member = await bot.get_chat_member(staging, bot.id, request_timeout=15)
    return (
        creator.status == "creator"
        and member.status == "administrator"
        and member.can_post_messages
        and member.can_delete_messages
    )


async def _resolve_staging(reader, staging):
    """Warm a cold entity cache before forwarding, without a full dialog scan."""
    try:
        return await reader.get_input_entity(staging)
    except ValueError:
        # iter_dialogs/get_dialogs use the read account; cap both work and time.
        await asyncio.wait_for(reader.get_dialogs(limit=100), timeout=15)
        return await reader.get_input_entity(staging)


async def _borrow_cache_path(bot, reader, staging, source, message, document, staging_entity):
    staged = None
    preserve_primary = False
    try:
        await assert_delivery_job_current()
        forwarded = await bot.forward_message(
            chat_id=staging, from_chat_id=source, message_id=message.id,
            disable_notification=True, protect_content=True, request_timeout=30,
        )
        staged = forwarded.message_id
        media = forwarded.video or forwarded.document
        if media is None or media.file_size != document.size:
            return None
        # Compare the actual forwarded Telegram document identity, not just size:
        # the source could have been edited between the original read and forward.
        checked = await reader.get_messages(staging_entity, ids=staged)
        if getattr(getattr(checked, "document", None), "id", None) != document.id:
            return None
        await assert_delivery_job_current()
        result = await bot.get_file(media.file_id, request_timeout=900)
        if not result.file_path:
            return None
        path = Path(result.file_path)
        if not path.is_absolute():
            return None
        try:
            metadata = await asyncio.to_thread(path.stat)
        except (FileNotFoundError, NotADirectoryError):
            return None
        except OSError as exc:
            # Bot API cache paths may contain credentials; do not log them.
            raise _CacheFilesystemError(exc.errno, "Не удалось проверить файл кеша Bot API") from None
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size != document.size:
            return None
        return path, metadata
    except BaseException as exc:
        # Match the outer fallback contract: only terminal errors and explicit
        # waits take precedence over a cleanup rate limit.
        preserve_primary = not isinstance(exc, Exception) or isinstance(
            exc, (TransportRateLimited, _CacheFilesystemError, FloodWaitError, TelegramRetryAfter),
        )
        raise
    finally:
        if staged is not None:
            try:
                if not await bot.delete_message(staging, staged, request_timeout=15):
                    logger.warning("VIDEO_LOCAL_BOT_API_STAGING_DELETE_FAILED | message_id=%s", staged)
            except (TransportRateLimited, TelegramRetryAfter) as exc:
                logger.warning(
                    "VIDEO_LOCAL_BOT_API_STAGING_DELETE_FAILED | message_id=%s | error_type=%s",
                    staged, type(exc).__name__,
                )
                if not preserve_primary:
                    if isinstance(exc, TransportRateLimited):
                        raise
                    raise TransportRateLimited(
                        retry_after_seconds=max(1, int(exc.retry_after)), backend="bot",
                        op_name="delete_message", key="local_video_download",
                    ) from exc
            except Exception as exc:
                # The channel must have auto-delete enabled, also covering an
                # uncertain forward result or process crash.
                logger.warning(
                    "VIDEO_LOCAL_BOT_API_STAGING_DELETE_FAILED | message_id=%s | error_type=%s",
                    staged, type(exc).__name__,
                )


async def try_local_bot_api_video(owner, reader, message, target, *,
                                  rule_id, source_channel, source_message_id,
                                  delivery_id, progress_callback):
    """Return an owned path, or None to use Telethon. Explicit waits defer."""
    document = getattr(message, "document", None)
    size = getattr(document, "size", None)
    if not isinstance(size, int) or not 0 < size <= MAX_LOCAL_VIDEO_BYTES:
        return None
    if current_publication_intent() is not None or rule_id is None:
        return None
    bot = getattr(owner, "bot", None)
    configured = settings.video_download_bot_api_staging_chat_id
    if not configured or bot is None or reader is None:
        return None
    if not _local_endpoint(bot) or getattr(message, "noforwards", False):
        return None
    try:
        staging = int(configured)
    except (TypeError, ValueError):
        return None
    source = getattr(message, "chat_id", None)
    if not isinstance(source, int):
        return None
    source_text = str(source_channel or "")
    if source_text.lstrip("-").isdigit():
        if int(source_text) != source:
            return None
    else:
        username = getattr(getattr(message, "chat", None), "username", None)
        if not username or source_text.removeprefix("@").casefold() != username.casefold():
            return None
    if (
        staging >= 0 or staging == source
        or source_message_id != getattr(message, "id", None)
        or not isinstance(getattr(document, "id", None), int)
    ):
        return None

    try:
        if not await run_db(_eligible_rule, owner.db, rule_id, staging):
            return None
        logger.info("VIDEO_LOCAL_BOT_API_START | delivery_id=%s | bytes=%s", delivery_id, size)
        if not await _verify_staging(bot, reader, staging):
            logger.warning("VIDEO_LOCAL_BOT_API_STAGING_UNSAFE | delivery_id=%s", delivery_id)
            return None
        staging_entity = await _resolve_staging(reader, staging)
        borrowed = await _borrow_cache_path(
            bot, reader, staging, source, message, document, staging_entity,
        )
    except (TransportRateLimited, _CacheFilesystemError):
        raise
    except FloodWaitError as exc:
        raise TransportRateLimited(
            retry_after_seconds=max(1, int(exc.seconds)), backend="telethon",
            op_name="local_video_staging", key="local_video_download",
        ) from exc
    except TelegramRetryAfter as exc:
        operation = {
            "getChat": "get_chat",
            "getChatMemberCount": "get_chat_member_count",
            "getChatMember": "get_chat_member",
            "forwardMessage": "forward_message",
            "getFile": "get_file",
            "deleteMessage": "delete_message",
        }.get(getattr(getattr(exc, "method", None), "__api_method__", None), "local_video_staging")
        raise TransportRateLimited(
            retry_after_seconds=max(1, int(exc.retry_after)), backend="bot",
            op_name=operation, key="local_video_download",
        ) from exc
    except Exception as exc:
        logger.info(
            "VIDEO_LOCAL_BOT_API_FALLBACK | delivery_id=%s | error_type=%s",
            delivery_id, type(exc).__name__,
        )
        return None
    if borrowed is None:
        logger.info("VIDEO_LOCAL_BOT_API_FALLBACK | delivery_id=%s | reason=unverified_file", delivery_id)
        return None

    # Filesystem errors in our own transaction must not trigger a second large
    # download (e.g. a full disk). No operation deletes the borrowed API cache.
    await assert_delivery_job_current()
    source_path, metadata = borrowed
    try:
        path = await copy_local_video_to_owned_path(source_path, target, size, metadata)
    except CacheFileChanged:
        logger.info("VIDEO_LOCAL_BOT_API_FALLBACK | delivery_id=%s | reason=cache_changed", delivery_id)
        return None
    if progress_callback is not None:
        progress_callback(size, size)
    return path
