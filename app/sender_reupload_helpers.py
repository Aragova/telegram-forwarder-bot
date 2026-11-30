from __future__ import annotations

import logging
import mimetypes
from pathlib import Path

from aiogram.types import InputMediaDocument, InputMediaPhoto, InputMediaVideo
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramEntityTooLarge, TelegramRetryAfter

from .config import settings
from .local_bot_api_upload import local_upload_input
from .send_intent import PublicationWriteUnavailable, authorize_next_album_member
from .transport_policy import TransportRateLimited
from . import sender_primitives as _sender_primitives
from .telegram_send_result import telegram_send_result_from_raw
from .telethon_authoritative_resolver import TelethonSendOutcome, telethon_transport_failed, telethon_not_attempted

logger = logging.getLogger("forwarder")

# A DOCUMENT_INVALID response cannot tell us whether the media or the
# caption was rejected. Recover small files, but never blindly transfer
# gigabytes or a file with no trustworthy size after this ambiguous error.
DOCUMENT_INVALID_RECOVERY_MAX_BYTES = 64 * 1024 * 1024


def _can_recover_document_invalid(message) -> bool:
    size = getattr(getattr(message, "document", None), "size", None)
    if size is None:
        size = getattr(getattr(message, "file", None), "size", None)
    return type(size) is int and 0 < size <= DOCUMENT_INVALID_RECOVERY_MAX_BYTES


class SenderReuploadHelpers:
    def __init__(self, owner):
        self.owner = owner

    async def send_album_one_by_one(self, messages, target_id, target_thread_id, post_rows: list[dict] | None = None, caption_override: dict | None = None):
        sent_ids: list[int] = []
        accepted_transport_count = 0

        try:
            if not messages:
                return {
                    "ok": False,
                    "sent_message_id": None,
                    "sent_count": 0,
                    "error_text": "Пустой список сообщений для one-by-one fallback",
                }

            for idx, message in enumerate(messages):
                if idx:
                    authorize_next_album_member()
                post_row = post_rows[idx] if post_rows and idx < len(post_rows) else None
                outcome = await self.reupload_message(
                    message=message,
                    target_id=target_id,
                    target_thread_id=target_thread_id,
                    post_row=post_row,
                    **({"caption_override": (caption_override if idx == 0 else {"text": "", "entities": []})}
                       if caption_override is not None else {}),
                )

                if isinstance(outcome, TelethonSendOutcome):
                    if outcome.transport_accepted:
                        accepted_transport_count += 1
                    if outcome.transport_accepted and outcome.authoritative_resolved and outcome.authoritative_message_id:
                        sent_ids.append(int(outcome.authoritative_message_id))
                        continue
                    if outcome.transport_attempted and not outcome.transport_accepted:
                        return {
                            "ok": False,
                            "transport_attempted": True,
                            "transport_accepted": False,
                            "authoritative_resolved": False,
                            "sent_message_id": sent_ids[0] if sent_ids else None,
                            "sent_message_ids": sent_ids[:],
                            "sent_count": len(sent_ids),
                            "error_text": outcome.error_text or "uncertain_one_by_one_transport",
                            "manual_review_required": True,
                            "non_retryable": True,
                            "action": "no_second_send",
                        }
                    if outcome.transport_accepted and not outcome.authoritative_resolved:
                        return {
                            "ok": False,
                            "transport_accepted": True,
                            "authoritative_resolved": False,
                            "sent_message_id": None,
                            "sent_message_ids": [],
                            "sent_count": accepted_transport_count,
                            "returned_candidate_id": outcome.returned_candidate_id,
                            "returned_candidate_ids": outcome.returned_candidate_ids or [],
                            "resolved_authoritative_message_ids_before_unresolved": sent_ids[:],
                            "resolution_method": outcome.resolution_method,
                            "error_text": outcome.error_text,
                            "manual_review_required": True,
                            "non_retryable": True,
                            "action": "no_second_send",
                        }
                    return {
                        "ok": False,
                        "transport_accepted": bool(sent_ids),
                        "authoritative_resolved": False,
                        "sent_message_id": sent_ids[0] if sent_ids else None,
                        "sent_message_ids": sent_ids[:],
                        "sent_count": len(sent_ids),
                        "error_text": outcome.error_text or "Не удалось отправить один из элементов альбома в аварийном fallback",
                    }

                if not outcome:
                    return {
                        "ok": False,
                        "sent_message_id": sent_ids[0] if sent_ids else None,
                        "sent_message_ids": sent_ids[:],
                        "sent_count": len(sent_ids),
                        "error_text": "Не удалось отправить один из элементов альбома в аварийном fallback",
                    }
                legacy_sent_message_id = outcome
                sent_ids.append(int(legacy_sent_message_id))

            return {
                "ok": True,
                "sent_message_id": sent_ids[0] if sent_ids else None,
                "sent_message_ids": sent_ids[:],
                "sent_count": len(sent_ids),
                "error_text": None,
            }

        except Exception as exc:
            if isinstance(exc, (TransportRateLimited, PublicationWriteUnavailable)) and not sent_ids:
                raise
            return {
                "ok": False,
                "transport_accepted": bool(sent_ids),
                "authoritative_resolved": False,
                "sent_message_id": sent_ids[0] if sent_ids else None,
                "sent_message_ids": sent_ids[:],
                "sent_count": len(sent_ids),
                "error_text": str(exc),
            }

    async def reupload_album(self, messages, target_id, target_thread_id, post_rows: list[dict] | None = None, is_self_loop: bool = False, caption_override: dict | None = None):
        downloaded_paths: list[Path] = []
        botapi_entered = False

        try:
            if not messages:
                return {
                    "ok": False,
                    "sent_message_id": None,
                    "sent_count": 0,
                    "error_text": "Пустой список сообщений для reupload альбома",
                }

            logger.info(
                "REUPLOAD_ALBUM | START | target=%s | thread=%s | items=%s",
                target_id,
                target_thread_id,
                len(messages),
            )

            telethon_result = await self.owner._send_album_via_telethon(
                messages=messages,
                target_id=target_id,
                target_thread_id=target_thread_id,
                post_rows=post_rows,
                is_self_loop=is_self_loop,
                **({"caption_override": caption_override} if caption_override is not None else {}),
            )

            logger.info(
                "REUPLOAD_ALBUM | TELETHON_RESULT | ok=%s | sent_message_id=%s | sent_message_ids=%s | sent_count=%s | error=%s",
                telethon_result.get("ok"),
                telethon_result.get("sent_message_id"),
                telethon_result.get("sent_message_ids"),
                telethon_result.get("sent_count"),
                telethon_result.get("error_text"),
            )

            send_result = telegram_send_result_from_raw(
                telethon_result,
                method="reupload_album",
                fallback_sent_ids=telethon_result.get("sent_message_ids"),
                error_text=telethon_result.get("error_text"),
            )
            log_fn = logger.info if send_result.ok else logger.warning
            log_fn(
                "TELEGRAM_SEND_RESULT | method=%s | ok=%s | sent_message_ids=%s | sent_message_id=%s | raw_result_type=%s | error_text=%s | retryable=%s",
                send_result.method, send_result.ok, send_result.sent_message_ids, send_result.sent_message_id, send_result.raw_result_type, send_result.error_text, send_result.retryable
            )
            if send_result.ok:
                telethon_result["sent_message_ids"] = send_result.sent_message_ids
                telethon_result["sent_message_id"] = send_result.sent_message_id
                return telethon_result
            if telethon_result.get("transport_attempted") or telethon_result.get("transport_accepted"):
                logger.warning("REUPLOAD_ALBUM | TELETHON_UNCERTAIN | no_botapi_fallback=True")
                return telethon_result

            caption_index = 0 if caption_override is not None else None
            caption_text = str(caption_override["text"]) if caption_override is not None else None
            caption_entities = None
            if caption_override is not None:
                _text, tl_entities = self.owner._build_text_and_entities_from_content(caption_override)
                caption_entities = _sender_primitives._telethon_entities_to_bot(tl_entities)

            for idx, message in enumerate(messages):
                post_row = post_rows[idx] if post_rows and idx < len(post_rows) else None
                content = self.owner._content_from_message_or_post(message=message, post_row=post_row)
                raw_text, _raw_entities = self.owner._build_text_and_entities_from_content(content)

                text_value = (raw_text or "").strip()
                if text_value and caption_override is None:
                    caption_index = idx
                    caption_text = text_value
                    break

            caption_html = None
            caption_plain = None

            if caption_text:
                normalized_caption = _sender_primitives._normalize_source_text(caption_text)
                caption_plain = normalized_caption or caption_text

                try:
                    prepared_html = _sender_primitives._prepare_html_text(caption_text)
                except Exception:
                    prepared_html = None

                suspicious = False
                prepared_check = prepared_html or ""
                suspicious_patterns = [
                    "*🔥",
                    "**FireFolder",
                    "__HTML_PLACEHOLDER_",
                    "***",
                    "[**",
                    "]**(",
                ]
                for pattern in suspicious_patterns:
                    if pattern in prepared_check:
                        suspicious = True
                        break

                if prepared_html and not suspicious:
                    caption_html = prepared_html
                else:
                    caption_html = None

            media_items = []

            for idx, message in enumerate(messages):
                file_path = await self.owner.telethon.download_media(
                    message,
                    file=str(settings.media_cache_path),
                )
                if not file_path:
                    return {
                        "ok": False,
                        "sent_message_id": None,
                        "sent_count": 0,
                        "error_text": f"Не удалось скачать элемент альбома {idx + 1}/{len(messages)}",
                    }

                path = Path(file_path)
                downloaded_paths.append(path)

                input_file = await local_upload_input(self.owner.bot, path)
                mime, _ = mimetypes.guess_type(path.name)
                mime = (mime or "").lower()

                item_caption = None
                item_parse_mode = None
                item_entities = None

                if caption_index == idx and caption_text:
                    if caption_override is not None:
                        item_caption = caption_text
                        item_entities = caption_entities
                    elif caption_html:
                        item_caption = caption_html
                        item_parse_mode = "HTML"
                    else:
                        item_caption = caption_plain
                        item_parse_mode = None

                if mime.startswith("image/"):
                    media_items.append(
                        InputMediaPhoto(
                            media=input_file,
                            caption=item_caption,
                            parse_mode=item_parse_mode,
                            caption_entities=item_entities,
                        )
                    )
                elif mime.startswith("video/"):
                    media_items.append(
                        InputMediaVideo(
                            media=input_file,
                            caption=item_caption,
                            parse_mode=item_parse_mode,
                            caption_entities=item_entities,
                        )
                    )
                else:
                    media_items.append(
                        InputMediaDocument(
                            media=input_file,
                            caption=item_caption,
                            parse_mode=item_parse_mode,
                            caption_entities=item_entities,
                        )
                    )

            if not 2 <= len(media_items) <= 10:
                return {"ok": False, "sent_count": 0, "definitely_rejected": True, "error_text": "Invalid media group size"}
            botapi_entered = True
            sent_messages = await self.owner.bot.send_media_group(
                chat_id=target_id,
                media=media_items,
                message_thread_id=target_thread_id,
            )

            if sent_messages and len(sent_messages) > 0:
                return {
                    "ok": True,
                    "sent_message_id": sent_messages[0].message_id,
                    "sent_message_ids": [int(m.message_id) for m in sent_messages],
                    "sent_count": len(sent_messages),
                    "error_text": None,
                }

            return {
                "ok": False,
                "sent_message_id": None,
                "sent_count": 0,
                "error_text": telethon_result.get("error_text") or "send_media_group вернул пустой результат",
                "transport_attempted": botapi_entered,
                "transport_accepted": False,
                "authoritative_resolved": False,
                "manual_review_required": botapi_entered,
                "non_retryable": botapi_entered,
            }

        except TelegramRetryAfter as exc:
            # Telegram explicitly rejected this request with 429; no media
            # group was accepted. Honor retry_after rather than quarantining
            # an otherwise safe deferred send as an ambiguous timeout.
            raise TransportRateLimited(
                retry_after_seconds=exc.retry_after, backend="botapi",
                op_name="send_media_group", key=str(target_id),
            ) from exc
        except (TransportRateLimited, PublicationWriteUnavailable):
            raise
        except (TelegramBadRequest, TelegramForbiddenError, TelegramEntityTooLarge) as exc:
            return {
                "ok": False, "sent_message_id": None, "sent_count": 0,
                "definitely_rejected": True, "transport_attempted": False,
                "error_text": str(exc),
            }
        except Exception as exc:
            logger.exception("reupload_album: ошибка reupload альбома: %s", exc)
            # After a timeout the Bot API could have accepted the entire
            # group. Never let an alternate transport resend it.
            return {
                "ok": False, "sent_message_id": None, "sent_count": 0,
                "transport_attempted": botapi_entered,
                "transport_accepted": False,
                "authoritative_resolved": False,
                "manual_review_required": botapi_entered,
                "non_retryable": botapi_entered,
                "error_text": str(exc),
            }

        finally:
            for path in downloaded_paths:
                try:
                    path.unlink(missing_ok=True)
                except Exception:
                    pass

    async def reupload_message(self, message, target_id, target_thread_id, post_row: dict | None = None, is_self_loop: bool = False, caption_override: dict | None = None) -> TelethonSendOutcome:
        content = caption_override if caption_override is not None else self.owner._content_from_message_or_post(message=message, post_row=post_row)
        raw_text, raw_entities = self.owner._build_text_and_entities_from_content(content)

        if not getattr(message, "media", None) or (
            caption_override is not None
            and _sender_primitives._is_link_preview_only(message)
        ):
            logger.info(
                "REUPLOAD_MESSAGE | TEXT_ONLY | target=%s | thread=%s | text_len=%s | entities=%s",
                target_id,
                target_thread_id,
                len(raw_text or ""),
                len(raw_entities or []),
            )

            telethon_outcome = await self.owner._send_text_via_telethon(
                target_id=target_id,
                target_thread_id=target_thread_id,
                text=raw_text,
                entities=raw_entities,
                source_message_ids=({int(getattr(message, "id"))} if is_self_loop and getattr(message, "id", None) else None),
                **({"literal_caption": True} if caption_override is not None else {}),
            )
            if isinstance(telethon_outcome, int) and telethon_outcome > 0:
                return TelethonSendOutcome(True, True, True, int(telethon_outcome), [int(telethon_outcome)], resolution_method="legacy_telethon_helper")
            if getattr(telethon_outcome, "transport_attempted", False) or getattr(telethon_outcome, "transport_accepted", False):
                logger.warning("REUPLOAD_MESSAGE | TELETHON_TEXT_UNCERTAIN | no_botapi_fallback=True")
                return telethon_outcome

            html_text = raw_text if caption_override is not None else _sender_primitives._prepare_html_text(raw_text)
            bot_entities = _sender_primitives._telethon_entities_to_bot(raw_entities) if caption_override is not None else None
            if html_text:
                logger.info("REUPLOAD_MESSAGE | BOTAPI_TEXT_FALLBACK | START")
                sent = await self.owner.bot.send_message(
                    chat_id=target_id,
                    message_thread_id=target_thread_id,
                    text=html_text,
                    parse_mode=None if caption_override is not None else "HTML",
                    entities=bot_entities,
                    disable_web_page_preview=True,
                )
                logger.info("REUPLOAD_MESSAGE | BOTAPI_TEXT_FALLBACK | OK | sent_message_id=%s", sent.message_id)
                return TelethonSendOutcome(True, True, True, int(sent.message_id), [int(sent.message_id)], resolution_method="botapi_text_fallback")

            logger.warning("REUPLOAD_MESSAGE | TEXT_ONLY | ALL_METHODS_FAILED")
            return telethon_outcome if isinstance(telethon_outcome, TelethonSendOutcome) else telethon_not_attempted("text_only_all_methods_failed")

        # The existing Telegram media reference can be reused with a new
        # caption. Do not download until the original-media attempt is rejected.
        media_kind = _sender_primitives._detect_message_media_kind(message)
        send_kwargs = {
            "target_id": target_id,
            "target_thread_id": target_thread_id,
            "message": message,
            "post_row": post_row,
            "is_self_loop": is_self_loop,
            **({"caption_override": caption_override} if caption_override is not None else {}),
        }
        reuse_attempted = media_kind in {"video", "image", "document"}
        if reuse_attempted:
            original = await self.owner._send_file_via_telethon(
                **send_kwargs, force_document=media_kind == "document",
            )
            if isinstance(original, int) and original > 0:
                return TelethonSendOutcome(True, True, True, int(original), [int(original)], resolution_method="legacy_telethon_helper")
            if (
                getattr(original, "transport_attempted", False)
                or getattr(original, "transport_accepted", False)
            ):
                return original
            if getattr(original, "error_text", None) == "repost_original_document_invalid":
                if not _can_recover_document_invalid(message):
                    logger.warning("REPOST_DOCUMENT_INVALID_RECOVERY_SKIPPED | target=%s | reason=size_unknown_or_over_limit", target_id)
                    return telethon_not_attempted("repost_original_document_invalid_non_retryable")
                logger.info("REPOST_DOCUMENT_INVALID_RECOVERY_ALLOWED | target=%s", target_id)

        file_path = await self.owner.telethon.download_media(message, file=str(settings.media_cache_path))
        if not file_path:
            logger.warning("REUPLOAD_MESSAGE | DOWNLOAD_FAILED")
            return telethon_not_attempted("download_failed_before_send")

        try:
            path = Path(file_path)
            mime, _ = mimetypes.guess_type(path.name)
            mime = (mime or "").lower()

            logger.info(
                "REUPLOAD_MESSAGE | MEDIA | target=%s | thread=%s | file=%s | mime=%s | text_len=%s | entities=%s",
                target_id,
                target_thread_id,
                path.name,
                mime,
                len(raw_text or ""),
                len(raw_entities or []),
            )

            telethon_outcome = await self.owner._send_file_via_telethon(
                **send_kwargs,
                file_path=path,
                force_document=not (mime.startswith("image/") or mime.startswith("video/")),
                skip_original=reuse_attempted,
            )
            if isinstance(telethon_outcome, int) and telethon_outcome > 0:
                return TelethonSendOutcome(True, True, True, int(telethon_outcome), [int(telethon_outcome)], resolution_method="legacy_telethon_helper")
            if getattr(telethon_outcome, "error_text", None) == "repost_original_document_invalid_non_retryable":
                return telethon_outcome
            if getattr(telethon_outcome, "transport_attempted", False) or getattr(telethon_outcome, "transport_accepted", False):
                logger.warning("REUPLOAD_MESSAGE | TELETHON_FILE_UNCERTAIN | no_botapi_fallback=True")
                return telethon_outcome

            html_text = raw_text if caption_override is not None else _sender_primitives._prepare_html_text(raw_text)
            bot_entities = _sender_primitives._telethon_entities_to_bot(raw_entities) if caption_override is not None else None
            input_file = await local_upload_input(self.owner.bot, path)

            logger.info("REUPLOAD_MESSAGE | BOTAPI_MEDIA_FALLBACK | START | mime=%s", mime)

            if mime.startswith("image/"):
                sent = await self.owner.bot.send_photo(
                    chat_id=target_id,
                    message_thread_id=target_thread_id,
                    photo=input_file,
                    caption=html_text,
                    parse_mode="HTML" if html_text and caption_override is None else None,
                    caption_entities=bot_entities,
                )
            elif mime.startswith("video/"):
                sent = await self.owner.bot.send_video(
                    chat_id=target_id,
                    message_thread_id=target_thread_id,
                    video=input_file,
                    caption=html_text,
                    parse_mode="HTML" if html_text and caption_override is None else None,
                    caption_entities=bot_entities,
                    supports_streaming=True,
                )
            else:
                sent = await self.owner.bot.send_document(
                    chat_id=target_id,
                    message_thread_id=target_thread_id,
                    document=input_file,
                    caption=html_text,
                    parse_mode="HTML" if html_text and caption_override is None else None,
                    caption_entities=bot_entities,
                )

            logger.info("REUPLOAD_MESSAGE | BOTAPI_MEDIA_FALLBACK | OK | sent_message_id=%s", sent.message_id)
            return TelethonSendOutcome(True, True, True, int(sent.message_id), [int(sent.message_id)], resolution_method="botapi_media_fallback")

        finally:
            try:
                Path(file_path).unlink(missing_ok=True)
            except Exception:
                pass
