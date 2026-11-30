from __future__ import annotations

from .parallel_video_download import VideoDownloadCleanupFailed

import logging

from aiogram.exceptions import TelegramEntityTooLarge, TelegramRetryAfter
from telethon.errors import DocumentInvalidError, FloodWaitError

from .runtime_utils import run_db
from .send_intent import current_publication_intent
from .delivery_idempotency import normalize_valid_sent_message_ids
from .sender_primitives import _detect_message_media_kind
from .telethon_authoritative_resolver import TelethonSendOutcome
from .video_processor import VideoPreSendError
from .transport_policy import TransportRateLimited

logger = logging.getLogger("forwarder")


class VideoSingleDelivery:
    def __init__(self, owner):
        self.owner = owner

    async def deliver(
        self,
        rule,
        delivery_id,
        message_id,
        source_channel,
        target_id,
        target_thread_id,
    ):
        owner = self.owner
        post_id = await run_db(owner._get_post_id_by_delivery_sync, delivery_id)

        await run_db(
            owner._log_video_event_sync,
            event_type="video_processing_started",
            delivery_id=delivery_id,
            rule_id=rule.id,
            post_id=post_id,
            status="processing",
            extra={
                "source_channel": source_channel,
                "target_id": target_id,
                "target_thread_id": target_thread_id,
                "source_message_id": message_id,
                "video_mode": True,
            },
        )

        publication_returned = False
        candidate_ids = []
        async def post_send_failure(exc):
            error = "video_send_accepted_target_id_unresolved_non_retryable"
            logger.warning("VIDEO_LEGACY_POST_SEND_ERROR | delivery_id=%s | action=no_resend | error=%s", delivery_id, exc)
            try:
                await run_db(
                    owner._finalize_video_failure_sync,
                    delivery_id=delivery_id, rule_id=rule.id, post_id=post_id,
                    source_channel=source_channel, target_id=target_id,
                    target_thread_id=target_thread_id, source_message_id=message_id,
                    error_text=error,
                )
            except Exception:
                # A failure recording the delivery must not escape as a
                # pre-send failure and authorize another publication.
                logger.exception("VIDEO_LEGACY_POST_SEND_FINALIZE_FAILED | delivery_id=%s", delivery_id)
            return {"ok": False, "accepted_unresolved": True, "retryable": False,
                    "error_text": error, "candidate_sent_message_ids": candidate_ids}

        try:
            message = await owner._fetch_message(source_channel, message_id)
            if not message:
                await run_db(
                    owner._finalize_video_failure_sync,
                    delivery_id=delivery_id,
                    rule_id=rule.id,
                    post_id=post_id,
                    source_channel=source_channel,
                    target_id=target_id,
                    target_thread_id=target_thread_id,
                    source_message_id=message_id,
                    error_text="Сообщение не получено через MTProto",
                )
                return False

            media_kind = _detect_message_media_kind(message)
            horizontal_intro, vertical_intro = await run_db(
                owner._get_rule_intro_items_sync,
                rule,
            )

            caption_payload = owner._build_video_caption_delivery_payload(rule)

            rule_caption = caption_payload["caption"]
            rule_caption_entities = caption_payload["caption_entities"]
            caption_entities_json = caption_payload["caption_entities_json"]
            caption_delivery_mode = caption_payload["caption_delivery_mode"]
            requires_premium = caption_payload["requires_premium"]
            selected_mode = caption_payload["selected_mode"]

            clip_duration_seconds = int(getattr(rule, "video_clip_duration_seconds", None) or 118)

            stage_logger = owner._build_video_stage_logger(
                rule=rule,
                delivery_id=delivery_id,
                post_id=post_id,
                source_channel=source_channel,
                target_id=target_id,
                source_message_id=message_id,
            )

            await run_db(
                owner._log_video_event_sync,
                event_type="video_download_started",
                delivery_id=delivery_id,
                rule_id=rule.id,
                post_id=post_id,
                status="processing",
                extra={
                    "source_channel": source_channel,
                    "target_id": target_id,
                    "target_thread_id": target_thread_id,
                    "source_message_id": message_id,
                    "media_kind": media_kind,
                    "trim_seconds": int(getattr(rule, "video_trim_seconds", 120) or 120),
                    "video_clip_duration_seconds": clip_duration_seconds,
                    "horizontal_intro_id": getattr(horizontal_intro, "id", None),
                    "vertical_intro_id": getattr(vertical_intro, "id", None),
                    "horizontal_intro_name": getattr(horizontal_intro, "display_name", None),
                    "vertical_intro_name": getattr(vertical_intro, "display_name", None),
                    "has_rule_caption": bool(rule_caption),
                    "has_rule_caption_entities": bool(rule_caption_entities),
                    "caption_delivery_mode": caption_delivery_mode,
                    "selected_mode": selected_mode,
                    "caption_requires_premium": requires_premium,
                },
            )

            if media_kind != "video":
                await run_db(
                    owner._log_video_event_sync,
                    event_type="video_processing_completed",
                    delivery_id=delivery_id,
                    rule_id=rule.id,
                    post_id=post_id,
                    status="sent",
                    extra={
                        "source_channel": source_channel,
                        "target_id": target_id,
                        "target_thread_id": target_thread_id,
                        "source_message_id": message_id,
                        "media_kind": media_kind,
                        "skipped": True,
                        "skip_reason": "not_video",
                    },
                )

                await run_db(owner._mark_delivery_sent_sync, delivery_id)
                return {"ok": True, "sent_message_ids": []}

            source_video_path = await owner._download_video_source(
                message,
                delivery_id=delivery_id,
                rule_id=rule.id,
                post_id=post_id,
                source_channel=source_channel,
                target_id=target_id,
                source_message_id=message_id,
            )

            if not source_video_path:
                await run_db(
                    owner._finalize_video_failure_sync,
                    delivery_id=delivery_id,
                    rule_id=rule.id,
                    post_id=post_id,
                    source_channel=source_channel,
                    target_id=target_id,
                    target_thread_id=target_thread_id,
                    source_message_id=message_id,
                    error_text="Не удалось скачать видео",
                )
                return False

            try:
                sent_msg = await owner.video_processor.process_video(
                    video_file_id=None,
                    context=None,
                    destination_channel=target_id,
                    target_thread_id=target_thread_id,
                    add_intro=bool(getattr(rule, "video_add_intro", False)),
                    intro_name_horizontal=getattr(horizontal_intro, "file_name", None) if horizontal_intro else None,
                    intro_name_vertical=getattr(vertical_intro, "file_name", None) if vertical_intro else None,
                    intro_item_horizontal=horizontal_intro,
                    intro_item_vertical=vertical_intro,
                    caption=rule_caption or "",
                    caption_entities_json=caption_entities_json,
                    caption_send_mode=selected_mode,
                    input_file_path=str(source_video_path),
                    clip_duration_seconds=clip_duration_seconds,
                    stage_logger=stage_logger,
                )
            finally:
                try:
                    source_video_path.unlink(missing_ok=True)
                except Exception:
                    pass

            publication_returned = sent_msg is not None and sent_msg is not False
            if isinstance(sent_msg, TelethonSendOutcome):
                candidate_ids = [] if sent_msg.resolution_method == "video_processing_pending" else (sent_msg.returned_candidate_ids or [])
            intent = current_publication_intent()
            if publication_returned and intent is not None and hasattr(owner.db, "mark_delivery_attempt_accepted"):
                if not isinstance(sent_msg, TelethonSendOutcome):
                    candidate_ids = owner._extract_sent_message_ids(sent_msg)
                elif sent_msg.authoritative_resolved:
                    candidate_ids = list(sent_msg.authoritative_message_ids)
                await run_db(
                    owner.db.mark_delivery_attempt_accepted, intent.key,
                    sent_message_ids=normalize_valid_sent_message_ids(candidate_ids), telegram_method="video_delivery",
                )
            if isinstance(sent_msg, TelethonSendOutcome) and not sent_msg.authoritative_resolved:
                if sent_msg.transport_accepted and sent_msg.resolution_method == "video_processing_pending":
                    from .delivery_idempotency import build_delivery_idempotency_key
                    from .single_publication_reconciliation import register_pending_single
                    key = build_delivery_idempotency_key(operation_kind="video_send", delivery_id=delivery_id, target_id=str(target_id))
                    if await register_pending_single(
                        owner, key=key, delivery_id=delivery_id, rule_id=rule.id,
                        target_id=target_id, target_thread_id=target_thread_id,
                        source_channel=source_channel, source_message_id=message_id,
                        scheduled_id=sent_msg.returned_candidate_id,
                    ):
                        return {"ok": False, "accepted": True, "retryable": False, "publication_pending": True}
                error = "video_send_accepted_target_id_unresolved_non_retryable"
                logger.warning("VIDEO_LEGACY_ACCEPTED_UNRESOLVED | rule_id=%s | delivery_id=%s | returned_candidate_ids=%s | action=no_resend", rule.id, delivery_id, sent_msg.returned_candidate_ids)
                await run_db(
                    owner._finalize_video_failure_sync,
                    delivery_id=delivery_id, rule_id=rule.id, post_id=post_id,
                    source_channel=source_channel, target_id=target_id,
                    target_thread_id=target_thread_id, source_message_id=message_id,
                    error_text=error,
                )
                return {"ok": False, "accepted_unresolved": True, "retryable": False, "error_text": error, "candidate_sent_message_ids": [] if sent_msg.resolution_method == "video_processing_pending" else (sent_msg.returned_candidate_ids or [])}

            if sent_msg:
                sent_message_ids = (
                    list(sent_msg.authoritative_message_ids)
                    if isinstance(sent_msg, TelethonSendOutcome)
                    else owner._extract_sent_message_ids(sent_msg)
                )
                candidate_ids = sent_message_ids
                valid_sent_message_ids = await owner._confirm_target_delivery_message_ids_with_retry(
                    rule_id=rule.id,
                    delivery_id=delivery_id,
                    source_channel=str(source_channel or ""),
                    target_id=str(target_id),
                    source_message_ids=[int(message_id)],
                    candidate_sent_message_ids=sent_message_ids,
                    method="video_process",
                    max_age_seconds=900,
                )
                sent_message_id = valid_sent_message_ids[0] if valid_sent_message_ids else None
                if not sent_message_id:
                    error = "video_send_accepted_target_id_unresolved_non_retryable"
                    logger.warning("VIDEO_LEGACY_VERIFY_UNRESOLVED | rule_id=%s | delivery_id=%s | candidate_ids=%s | action=no_resend", rule.id, delivery_id, sent_message_ids)
                    await run_db(
                        owner._finalize_video_failure_sync,
                        delivery_id=delivery_id, rule_id=rule.id, post_id=post_id,
                        source_channel=source_channel, target_id=target_id,
                        target_thread_id=target_thread_id, source_message_id=message_id,
                        error_text=error,
                    )
                    return {"ok": False, "accepted_unresolved": True, "retryable": False, "error_text": error, "candidate_sent_message_ids": sent_message_ids}
                logger.info("DELIVERY_SENT_MESSAGE_IDS_EXTRACTED | rule_id=%s | delivery_id=%s | method=%s | source_message_ids=%s | sent_message_ids=%s | result_type=%s", rule.id, delivery_id, "video_process", [message_id], sent_message_ids, type(sent_msg).__name__)

                try:
                    if sent_message_id:
                        await owner._add_reaction_for_rule_if_possible(
                            rule=rule,
                            target_id=target_id,
                            sent_message_id=sent_message_id,
                            source_channel=source_channel,
                            source_message_ids=[message_id],
                            delivery_id=delivery_id,
                            max_age_seconds=900,
                        )
                    else:
                        logger.warning(
                            "VIDEO_REACTION | не удалось подтвердить sent_message_id после process_video | rule=%s | delivery=%s | target=%s",
                            rule.id,
                            delivery_id,
                            target_id,
                        )
                except Exception as exc:
                    logger.warning(
                        "Не удалось поставить реакцию под видео-сообщение %s в %s: %s",
                        sent_message_id,
                        target_id,
                        exc,
                    )

                await run_db(
                    owner._finalize_video_success_sync,
                    delivery_id=delivery_id,
                    rule_id=rule.id,
                    post_id=post_id,
                    source_channel=source_channel,
                    target_id=target_id,
                    target_thread_id=target_thread_id,
                    source_message_id=message_id,
                    sent_message_id=sent_message_id,
                    fallback_mode="deliver_single",
                    caption_delivery_mode=caption_delivery_mode,
                    selected_mode=selected_mode,
                    caption_requires_premium=requires_premium,
                    candidate_sent_message_ids=sent_message_ids,
                    valid_sent_message_ids=valid_sent_message_ids,
                )
                return {"ok": True, "sent_message_ids": valid_sent_message_ids} if intent is not None else True

            await run_db(
                owner._finalize_video_failure_sync,
                delivery_id=delivery_id,
                rule_id=rule.id,
                post_id=post_id,
                source_channel=source_channel,
                target_id=target_id,
                target_thread_id=target_thread_id,
                source_message_id=message_id,
                error_text="Обычная доставка внутри video-ветки не сработала",
                fallback_mode="deliver_single",
                caption_delivery_mode=caption_delivery_mode,
                selected_mode=selected_mode,
                caption_requires_premium=requires_premium,
            )
            return False

        except DocumentInvalidError as exc:
            if publication_returned:
                return await post_send_failure(exc)
            error_text = f"DocumentInvalidError: {exc}"
            if current_publication_intent() is None:
                # The direct scheduler has no attempt ledger or outer worker
                # to finalize this rejection.
                await run_db(
                    owner._finalize_video_failure_sync,
                    delivery_id=delivery_id, rule_id=rule.id, post_id=post_id,
                    source_channel=source_channel, target_id=target_id,
                    target_thread_id=target_thread_id, source_message_id=message_id,
                    error_text=error_text,
                )
                return False
            return {"ok": False, "retryable": False, "accepted": False,
                    "rejected_before_send": True, "error_text": error_text}
        except VideoPreSendError as exc:
            if publication_returned:
                return await post_send_failure(exc)
            logger.warning(
                "VIDEO_LEGACY_PREFLIGHT_FAILED | rule_id=%s | delivery_id=%s | action=safe_retry | reason=%s",
                rule.id, delivery_id, exc,
            )
            return {
                "ok": False, "retryable": True, "accepted": False,
                "rejected_before_send": True, "error_text": str(exc),
            }
        except TransportRateLimited as exc:
            if publication_returned:
                return await post_send_failure(exc)
            # An unaccepted source read/download must reach the worker's
            # defer path without consuming the last retry attempt.
            logger.warning(
                "VIDEO_LEGACY_RATE_LIMITED | rule_id=%s | delivery_id=%s | retry_after=%s | action=defer",
                rule.id, delivery_id, exc.retry_after_seconds,
            )
            raise
        except (TelegramRetryAfter, FloodWaitError) as exc:
            if publication_returned:
                return await post_send_failure(exc)
            delay = max(1, int(exc.seconds if isinstance(exc, FloodWaitError) else exc.retry_after))
            logger.warning(
                "VIDEO_LEGACY_RATE_LIMITED | rule_id=%s | delivery_id=%s | retry_after=%s | action=defer",
                rule.id, delivery_id, delay,
            )
            raise TransportRateLimited(
                retry_after_seconds=delay,
                backend="telethon" if isinstance(exc, FloodWaitError) else "bot",
                op_name="video_delivery",
                key=str(source_channel if isinstance(exc, FloodWaitError) else target_id),
            ) from exc
        except Exception as exc:
            if publication_returned:
                return await post_send_failure(exc)
            logger.exception("Ошибка video delivery rule=%s delivery=%s", rule.id, delivery_id)

            if isinstance(exc, VideoDownloadCleanupFailed):
                try:
                    await run_db(
                        owner.db.finalize_video_download_cleanup_failure,
                        delivery_id=delivery_id, rule_id=rule.id, source_channel=source_channel,
                        target_id=target_id, target_thread_id=target_thread_id,
                        source_message_id=message_id, error_text=str(exc),
                    )
                except Exception as persistence_error:
                    raise exc from persistence_error
                raise

            await run_db(
                owner._finalize_video_failure_sync,
                delivery_id=delivery_id,
                rule_id=rule.id,
                post_id=post_id,
                source_channel=source_channel,
                target_id=target_id,
                target_thread_id=target_thread_id,
                source_message_id=message_id,
                error_text=str(exc),
            )
            if isinstance(exc, TelegramEntityTooLarge):
                raise
            return False

