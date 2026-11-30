from __future__ import annotations
import logging, time, asyncio, json
from datetime import datetime, timezone, timedelta
from typing import Any
from telethon.tl import types as tl_types
from pathlib import Path
from .repository_models import GLOBAL_INTERVAL_GAP_SECONDS, utc_now_iso
from .telegram_client import ReactionClientInfo
from .video_processor import VideoProcessor
from .scheduler_service import SchedulerService
from .top_time_guard_service import TopTimeGuardService
from .delivery_idempotency import (
    TerminalRepostFenceUnavailable, build_delivery_idempotency_key,
    extract_sent_message_ids_from_attempt, normalize_valid_sent_message_ids,
)
from .delivery_content_helpers import (
    build_video_caption_delivery_payload,
    normalize_caption_entities,
    video_caption_requires_premium,
)
from .runtime_utils import run_db
from .send_intent import PublicationIntent, publication_scope
from .sender_primitives import (
    MAX_INVALID_MP4_RETRY,
    MAX_NORMAL_REACTION_ATTEMPTS,
    REACTION_POOL,
    NORMAL_REACTION_POOL,
    DEBUG_FORCE_DISABLE_BOTAPI_FALLBACK,
    _telethon_entities_to_bot,
    _build_text_with_entities,
    _utf16_text_length,
    _is_valid_entity_range_utf16,
    _markdownish_to_html,
    _prepare_html_text,
    _normalize_reaction_emoji,
    _detect_message_media_kind,
)

logger = logging.getLogger("forwarder")
POST_SEND_REACTION_TIMEOUT_SEC = 35.0

TERMINAL_NON_RETRYABLE_DELIVERY_REASONS = (
    "telethon_send_attempted_result_unknown_non_retryable",
    "copy_album_uncertain_no_fallback",
    "copy_single_uncertain_no_fallback",
    "telethon_send_accepted_target_id_unresolved_non_retryable",
    "telethon_one_by_one_send_accepted_target_id_unresolved_non_retryable",
    "self_loop_single_accepted_unverified_no_resend",
    "self_loop_album_accepted_unverified_no_resend",
)


def _is_terminal_non_retryable_delivery(row) -> bool:
    if not isinstance(row, dict):
        return False
    if str(row.get("status") or "") != "faulty":
        return False
    error_text = str(row.get("error_text") or "")
    return any(reason in error_text for reason in TERMINAL_NON_RETRYABLE_DELIVERY_REASONS)


def _repost_document_rejected_result() -> dict:
    return {
        "ok": False, "retryable": False, "accepted": False,
        "transport_accepted": False, "non_retryable": True,
        "error_text": "repost_original_document_invalid_non_retryable",
    }


def _terminal_non_retryable_result(error_text: str) -> dict:
    return {
        "ok": False,
        "retryable": False,
        "accepted": True,
        "error_text": error_text,
        "manual_review_required": True,
        "non_retryable": True,
        "transport_accepted": True,
        "authoritative_resolved": False,
    }

class SenderService:
    def __init__(
        self, bot, telethon_client, reaction_clients: list[ReactionClientInfo], db
    ):
        self.bot = bot
        self.telethon = telethon_client
        self.reaction_clients = reaction_clients or []
        self.db = db
        self.scheduler_service = SchedulerService(self.db)

        self.video_processor = VideoProcessor(
            bot=self.bot,
            telethon_client=self.telethon,
        )

    def _extract_sent_message_id(self, sent_msg) -> int | None:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return SenderPostSendHelpers(self).extract_sent_message_id(sent_msg)

    def _extract_sent_message_ids(self, sent_result) -> list[int]:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return SenderPostSendHelpers(self).extract_sent_message_ids(sent_result)

    async def _validate_reaction_target_message(
        self,
        *,
        rule_id: int | None,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        sent_message_id: int | None,
        delivery_id: int | None = None,
        max_age_seconds: int = 300,
    ) -> int | None:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return await SenderPostSendHelpers(self).validate_reaction_target_message(
            rule_id=rule_id,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            sent_message_id=sent_message_id,
            delivery_id=delivery_id,
            max_age_seconds=max_age_seconds,
        )

    async def _validate_sent_message_ids_for_delivery(
        self,
        *,
        rule_id: int | None,
        delivery_id: int | None,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        candidate_sent_message_ids: list[int],
        method: str,
        max_age_seconds: int = 300,
    ) -> list[int]:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return await SenderPostSendHelpers(self).validate_sent_message_ids_for_delivery(
            rule_id=rule_id,
            delivery_id=delivery_id,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            candidate_sent_message_ids=candidate_sent_message_ids,
            method=method,
            max_age_seconds=max_age_seconds,
        )

    async def _confirm_target_delivery_message_ids(
        self,
        *,
        rule_id: int | None,
        delivery_id: int | None,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        candidate_sent_message_ids: list[int],
        method: str,
        max_age_seconds: int = 300,
    ) -> list[int]:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return await SenderPostSendHelpers(self).confirm_target_delivery_message_ids(
            rule_id=rule_id,
            delivery_id=delivery_id,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            candidate_sent_message_ids=candidate_sent_message_ids,
            method=method,
            max_age_seconds=max_age_seconds,
        )

    async def _confirm_target_delivery_message_ids_with_retry(self, **kwargs) -> list[int]:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return await SenderPostSendHelpers(self).confirm_target_delivery_message_ids_with_retry(
            **kwargs,
        )

    async def _run_post_send_step_safe(
        self,
        *,
        step_name: str,
        rule_id: int | None,
        delivery_id: int | None,
        idempotency_key: str | None = None,
        accepted_sent_message_ids: list[int] | None = None,
        coro_factory=None,
    ) -> dict:
        from .sender_post_send_helpers import SenderPostSendHelpers

        return await SenderPostSendHelpers(self).run_post_send_step_safe(
            step_name=step_name,
            rule_id=rule_id,
            delivery_id=delivery_id,
            idempotency_key=idempotency_key,
            accepted_sent_message_ids=accepted_sent_message_ids,
            coro_factory=coro_factory,
        )


    def _caption_entity_counts(self, entities) -> dict[str, int]:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).caption_entity_counts(entities)
    def _log_caption_entity_inventory(self, *, source: str, rule_id=None, message_ids=None, entities=None) -> None:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).log_caption_entity_inventory(source=source, rule_id=rule_id, message_ids=message_ids, entities=entities)
    def _normalize_video_caption_entities(self, raw_entities) -> list[dict]:
        return normalize_caption_entities(raw_entities)

    def _content_from_message_or_post(self, message=None, post_row=None) -> dict:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).content_from_message_or_post(message=message, post_row=post_row)
    def _video_caption_requires_premium(self, caption: str | None, caption_entities) -> bool:
        return video_caption_requires_premium(caption_entities)

    def _build_video_caption_delivery_payload(self, rule) -> dict[str, Any]:
        payload = build_video_caption_delivery_payload(
            caption=getattr(rule, "video_caption", None),
            raw_caption_entities=getattr(rule, "video_caption_entities_json", None),
            caption_delivery_mode=self._get_rule_video_caption_delivery_mode(rule),
        )

        logger.info(
            "VIDEO_CAPTION_MODE | payload built | mode=%s | selected_mode=%s | has_caption=%s | entities=%s | requires_premium=%s",
            payload["caption_delivery_mode"],
            payload["selected_mode"],
            bool(payload["caption"]),
            len(payload["caption_entities"]),
            payload["requires_premium"],
        )

        return payload

    def _build_telethon_entities_from_content(self, content: dict | None, text: str) -> list:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).build_telethon_entities_from_content(content, text)
    def _build_text_and_entities_from_content(self, content: dict | None) -> tuple[str, list]:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).build_text_and_entities_from_content(content)
    def _serialize_pipeline_verify_result(self, verify_result: dict | None) -> dict:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return SenderDeliveryLoggingHelpers(self).serialize_pipeline_verify_result(
            verify_result,
        )

    def _schedule_video_event_log(
        self,
        *,
        event_type: str,
        delivery_id: int,
        rule_id: int,
        post_id: int | None,
        status: str | None = None,
        error_text: str | None = None,
        extra: dict | None = None,
    ) -> dict:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).schedule_video_event_log(
            event_type=event_type,
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            status=status,
            error_text=error_text,
            extra=extra,
        )

    def _get_post_row_for_rule_message_sync(
        self,
        rule,
        source_channel: str,
        message_id: int,
    ) -> dict | None:
        return self._get_post_row_for_rule_message(rule, source_channel, message_id)

    def _get_rule_intro_items_sync(self, rule):
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).get_rule_intro_items_sync(rule)

    def _resolve_repost_caption_delivery_strategy_sync(
        self,
        *,
        rule,
        source_channel: str,
        message_ids: list[int],
        is_album: bool,
    ) -> dict[str, Any]:
        return self._resolve_repost_caption_delivery_strategy(
            rule=rule,
            source_channel=source_channel,
            message_ids=message_ids,
            is_album=is_album,
        )

    def _mark_delivery_sent_sync(
        self,
        delivery_id: int,
        *,
        sent_message_id: int | None = None,
        sent_message_ids: list[int] | None = None,
        target_id: str | None = None,
        delivery_method: str | None = None,
    ) -> dict:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).mark_delivery_sent_sync(
            delivery_id,
            sent_message_id=sent_message_id,
            sent_message_ids=sent_message_ids,
            target_id=target_id,
            delivery_method=delivery_method,
        )

    def _mark_many_deliveries_sent_sync(self, delivery_ids: list[int]) -> None:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).mark_many_deliveries_sent_sync(delivery_ids)

    def _mark_album_deliveries_sent_sync(
        self,
        delivery_ids: list[int],
        *,
        sent_message_ids: list[int] | None = None,
        target_id: str | None = None,
        delivery_method: str | None = None,
    ) -> None:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).mark_album_deliveries_sent_sync(
            delivery_ids,
            sent_message_ids=sent_message_ids,
            target_id=target_id,
            delivery_method=delivery_method,
        )

    def _mark_delivery_faulty_sync(self, delivery_id: int, error_text: str) -> None:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).mark_delivery_faulty_sync(
            delivery_id,
            error_text,
        )

    def _get_post_id_by_delivery_sync(self, delivery_id: int) -> int | None:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).get_post_id_by_delivery_sync(delivery_id)

    def _log_video_event_sync(
        self,
        *,
        event_type: str,
        delivery_id: int,
        rule_id: int,
        post_id: int | None,
        status: str | None = None,
        error_text: str | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).log_video_event_sync(
            event_type=event_type,
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            status=status,
            error_text=error_text,
            extra=extra,
        )

    def _finalize_video_failure_sync(
        self,
        *,
        delivery_id: int,
        rule_id: int,
        post_id: int | None,
        source_channel: str,
        target_id: str,
        target_thread_id: int | None,
        source_message_id: int,
        error_text: str,
        fallback_mode: str | None = None,
        caption_delivery_mode: str | None = None,
        selected_mode: str | None = None,
        caption_requires_premium: bool | None = None,
    ) -> None:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).finalize_video_failure_sync(
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            source_channel=source_channel,
            target_id=target_id,
            target_thread_id=target_thread_id,
            source_message_id=source_message_id,
            error_text=error_text,
            fallback_mode=fallback_mode,
            caption_delivery_mode=caption_delivery_mode,
            selected_mode=selected_mode,
            caption_requires_premium=caption_requires_premium,
        )

    def _finalize_video_success_sync(
        self,
        *,
        delivery_id: int,
        rule_id: int,
        post_id: int | None,
        source_channel: str,
        target_id: str,
        target_thread_id: int | None,
        source_message_id: int,
        sent_message_id: int | None,
        fallback_mode: str,
        caption_delivery_mode: str,
        selected_mode: str,
        caption_requires_premium: bool,
        candidate_sent_message_ids: list[int] | None = None,
        valid_sent_message_ids: list[int] | None = None,
    ) -> None:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).finalize_video_success_sync(
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            source_channel=source_channel,
            target_id=target_id,
            target_thread_id=target_thread_id,
            source_message_id=source_message_id,
            sent_message_id=sent_message_id,
            fallback_mode=fallback_mode,
            caption_delivery_mode=caption_delivery_mode,
            selected_mode=selected_mode,
            caption_requires_premium=caption_requires_premium,
            candidate_sent_message_ids=candidate_sent_message_ids,
            valid_sent_message_ids=valid_sent_message_ids,
        )

    def _log_delivery_pipeline_step_sync(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        event_type: str,
        pipeline_stage: str,
        pipeline_result: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        error_text: str | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return SenderDeliveryLoggingHelpers(self).log_delivery_pipeline_step_sync(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            event_type=event_type,
            pipeline_stage=pipeline_stage,
            pipeline_result=pipeline_result,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            error_text=error_text,
            extra=extra,
        )

    async def _log_delivery_pipeline_step(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        event_type: str,
        pipeline_stage: str,
        pipeline_result: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        error_text: str | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return await SenderDeliveryLoggingHelpers(self).log_delivery_pipeline_step(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            event_type=event_type,
            pipeline_stage=pipeline_stage,
            pipeline_result=pipeline_result,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            error_text=error_text,
            extra=extra,
        )

    def _log_delivery_final_success_sync(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        final_method: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        sent_message_id: int | None = None,
        sent_message_ids: list[int] | None = None,
        reaction_message_id: int | None = None,
        verify_result: dict | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return SenderDeliveryLoggingHelpers(self).log_delivery_final_success_sync(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            final_method=final_method,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            sent_message_id=sent_message_id,
            sent_message_ids=sent_message_ids,
            reaction_message_id=reaction_message_id,
            verify_result=verify_result,
            extra=extra,
        )

    async def _log_delivery_final_success(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        final_method: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        sent_message_id: int | None = None,
        sent_message_ids: list[int] | None = None,
        reaction_message_id: int | None = None,
        verify_result: dict | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return await SenderDeliveryLoggingHelpers(self).log_delivery_final_success(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            final_method=final_method,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            sent_message_id=sent_message_id,
            sent_message_ids=sent_message_ids,
            reaction_message_id=reaction_message_id,
            verify_result=verify_result,
            extra=extra,
        )

    def _log_delivery_final_failure_sync(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        final_method: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        error_text: str,
        attempts_debug: list[dict] | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return SenderDeliveryLoggingHelpers(self).log_delivery_final_failure_sync(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            final_method=final_method,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            error_text=error_text,
            attempts_debug=attempts_debug,
            extra=extra,
        )

    async def _log_delivery_final_failure(
        self,
        *,
        rule_id: int,
        delivery_ids: list[int],
        final_method: str,
        source_channel: str,
        target_id: str,
        source_message_ids: list[int],
        error_text: str,
        attempts_debug: list[dict] | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_delivery_logging_helpers import SenderDeliveryLoggingHelpers

        return await SenderDeliveryLoggingHelpers(self).log_delivery_final_failure(
            rule_id=rule_id,
            delivery_ids=delivery_ids,
            final_method=final_method,
            source_channel=source_channel,
            target_id=target_id,
            source_message_ids=source_message_ids,
            error_text=error_text,
            attempts_debug=attempts_debug,
            extra=extra,
        )

    def _stage_name_ru(self, stage: str | None) -> str:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).stage_name_ru(stage)

    def _log_human_video_event(
        self,
        *,
        event_type: str,
        status: str | None = None,
        error_text: str | None = None,
        extra: dict | None = None,
    ) -> None:
        from .sender_video_logging_helpers import SenderVideoLoggingHelpers

        return SenderVideoLoggingHelpers(self).log_human_video_event(
            event_type=event_type,
            status=status,
            error_text=error_text,
            extra=extra,
        )

    def _get_rule_intro_items(self, rule):
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).get_rule_intro_items(rule)

    def _is_self_loop_rule(self, rule) -> bool:
        return (
            str(rule.source_id) == str(rule.target_id)
            and rule.source_thread_id == rule.target_thread_id
        )

    def _get_post_id_by_delivery(self, delivery_id: int) -> int | None:
        from .sender_state_sync_helpers import SenderStateSyncHelpers

        return SenderStateSyncHelpers(self).get_post_id_by_delivery(delivery_id)

    def _handle_process_rule_exception_sync(
        self,
        *,
        rule_id: int,
        delivery_id: int,
        post_id: int | None,
        message_id: int,
        source_channel: str,
        target_id: str,
        target_thread_id: int | None,
        media_group_id: str | None,
        schedule_mode: str,
        interval: int,
        error_text: str,
    ) -> None:
        self.db.log_delivery_event(
            event_type="delivery_process_exception",
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            status="faulty",
            error_text=error_text,
            extra={
                "message_id": message_id,
                "source_channel": source_channel,
                "target_id": target_id,
                "target_thread_id": target_thread_id,
                "media_group_id": media_group_id,
                "schedule_mode": schedule_mode,
            },
        )

        self.db.mark_delivery_faulty(delivery_id, error_text)

        if schedule_mode == "fixed":
            self.scheduler_service.touch_after_send(rule_id, interval)

    def _touch_rule_after_send_sync(self, rule_id: int, interval: int) -> None:
        self.scheduler_service.touch_after_send(rule_id, interval)

    def _prepare_album_delivery_sync(
        self,
        rule_id: int,
        source_channel: str,
        source_thread_id: int | None,
        media_group_id: str,
    ) -> dict[str, Any]:
        if self.db.is_album_already_sent(
            rule_id,
            source_channel,
            source_thread_id,
            media_group_id,
        ):
            album_rows = self.db.get_album_pending_for_rule(
                rule_id,
                source_channel,
                source_thread_id,
                media_group_id,
            )

            if album_rows:
                self.db.mark_many_deliveries_sent(
                    [int(r["delivery_id"]) for r in album_rows]
                )

            return {
                "already_sent": True,
                "album_rows": album_rows,
            }

        album_rows = self.db.get_album_pending_for_rule(
            rule_id,
            source_channel,
            source_thread_id,
            media_group_id,
        )

        if self.db.is_album_already_sent(
            rule_id,
            source_channel,
            source_thread_id,
            media_group_id,
        ):
            if album_rows:
                self.db.mark_many_deliveries_sent(
                    [int(r["delivery_id"]) for r in album_rows]
                )

            return {
                "already_sent": True,
                "album_rows": album_rows,
            }

        return {
            "already_sent": False,
            "album_rows": album_rows,
        }

    def _take_due_delivery_sync(self, rule_id: int, schedule_mode: str) -> dict[str, Any] | None:
        due = self.db.take_due_delivery(rule_id, utc_now_iso())
        if not due:
            return None

        delivery_id = int(due["delivery_id"])
        post_id = self.db.get_post_id_by_delivery(delivery_id)

        self.db.log_delivery_event(
            event_type="delivery_started",
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            status="processing",
            extra={
                "message_id": int(due["message_id"]),
                "source_channel": str(due["source_channel"]),
                "target_id": str(due["target_id"]),
                "target_thread_id": due["target_thread_id"],
                "media_group_id": str(due["media_group_id"]) if due["media_group_id"] is not None else None,
                "schedule_mode": schedule_mode,
            },
        )

        return {
            "due": due,
            "post_id": post_id,
        }

    def _clone_telethon_entities(self, entities, text: str | None = None) -> list:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).clone_telethon_entities(entities, text)
    async def _send_text_via_telethon(
        self,
        *,
        target_id,
        target_thread_id,
        text: str,
        entities,
        source_message_ids: set[int] | None = None,
        literal_caption: bool = False,
    ):
        from .sender_telethon_helpers import SenderTelethonHelpers

        kwargs = {"target_id": target_id, "target_thread_id": target_thread_id, "text": text, "entities": entities}
        if source_message_ids is not None:
            kwargs["source_message_ids"] = source_message_ids
        if literal_caption:
            kwargs["literal_caption"] = True
        return await SenderTelethonHelpers(self).send_text_via_telethon(**kwargs)

    async def _send_file_via_telethon(
        self,
        *,
        target_id,
        target_thread_id,
        message,
        file_path: Path | None = None,
        force_document: bool = False,
        post_row: dict | None = None,
        is_self_loop: bool = False,
        caption_override: dict | None = None,
        skip_original: bool = False,
    ):
        from .sender_telethon_helpers import SenderTelethonHelpers

        kwargs = {
            "target_id": target_id,
            "target_thread_id": target_thread_id,
            "message": message,
            "file_path": file_path,
            "force_document": force_document,
            "post_row": post_row,
        }
        if skip_original:
            kwargs["skip_original"] = True
        if is_self_loop:
            kwargs["is_self_loop"] = True
        if caption_override is not None:
            kwargs["caption_override"] = caption_override
        return await SenderTelethonHelpers(self).send_file_via_telethon(**kwargs)

    async def _send_album_via_telethon(
        self,
        *,
        messages,
        target_id,
        target_thread_id,
        post_rows: list[dict] | None = None,
        is_self_loop: bool = False,
        caption_override: dict | None = None,
    ) -> dict:
        from .sender_telethon_helpers import SenderTelethonHelpers

        kwargs = {"messages": messages, "target_id": target_id, "target_thread_id": target_thread_id, "post_rows": post_rows}
        if is_self_loop:
            kwargs["is_self_loop"] = True
        if caption_override is not None:
            kwargs["caption_override"] = caption_override
        return await SenderTelethonHelpers(self).send_album_via_telethon(**kwargs)

    def _build_video_stage_logger(
        self,
        *,
        rule,
        delivery_id: int,
        post_id: int | None,
        source_channel: str,
        target_id: str,
        source_message_id: int,
    ):
        progress_ui_last_emit_at: dict[str, float] = {}
        progress_ui_milestones: dict[str, set[int]] = {}
        progress_milestones = (0, 10, 25, 50, 75, 100)
        progress_ui_min_interval_sec = 20.0

        def should_emit_progress_ui(event_type: str, payload: dict) -> bool:
            if event_type not in {"video_download_progress", "video_ffmpeg_progress"}:
                return True

            now = time.monotonic()
            last_emit_at = progress_ui_last_emit_at.get(event_type, 0.0)
            percent_raw = payload.get("percent")
            try:
                percent = int(float(percent_raw))
            except (TypeError, ValueError):
                percent = None

            emitted = progress_ui_milestones.setdefault(event_type, set())
            if percent is not None:
                for milestone in progress_milestones:
                    if percent >= milestone and milestone not in emitted:
                        emitted.add(milestone)
                        progress_ui_last_emit_at[event_type] = now
                        return True

            if now - last_emit_at >= progress_ui_min_interval_sec:
                progress_ui_last_emit_at[event_type] = now
                return True

            return False

        def stage_logger(
            event_type: str,
            status: str | None = None,
            error_text: str | None = None,
            extra: dict | None = None,
        ):
            payload = dict(extra or {})
            payload.setdefault("source_channel", source_channel)
            payload.setdefault("target_id", target_id)
            payload.setdefault("source_message_id", source_message_id)

            if should_emit_progress_ui(event_type, payload):
                self._schedule_video_event_log(
                    event_type=event_type,
                    delivery_id=delivery_id,
                    rule_id=rule.id,
                    post_id=post_id,
                    status=status,
                    error_text=error_text,
                    extra=payload,
                )

            self._log_human_video_event(
                event_type=event_type,
                status=status,
                error_text=error_text,
                extra=payload,
            )

        return stage_logger

    def _get_album_primary_text(self, messages, post_rows: list[dict] | None = None) -> str | None:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).get_album_primary_text(messages, post_rows)
    def _get_rule_video_caption_delivery_mode(self, rule) -> str:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).get_rule_video_caption_delivery_mode(rule)
    def _resolve_repost_caption_delivery_strategy(
        self,
        *,
        rule,
        source_channel: str,
        message_ids: list[int],
        is_album: bool,
    ) -> dict[str, Any]:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).resolve_repost_caption_delivery_strategy(rule=rule, source_channel=source_channel, message_ids=message_ids, is_album=is_album)
    def _get_rule_caption_delivery_mode(self, rule) -> str:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).get_rule_caption_delivery_mode(rule)
    def _content_requires_builder(self, content: dict | None) -> bool:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).content_requires_builder(content)
    def _get_post_row_for_rule_message(
        self,
        rule,
        source_channel: str,
        message_id: int,
    ) -> dict | None:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).get_post_row_for_rule_message(rule, source_channel, message_id)
    def _single_requires_builder(
        self,
        rule,
        source_channel: str,
        message_id: int,
    ) -> bool | dict[str, object]:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).single_requires_builder(rule, source_channel, message_id)
    def _album_requires_builder(
        self,
        rule,
        source_channel: str,
        message_ids: list[int],
    ) -> bool:
        from .sender_content_helpers import SenderContentHelpers

        return SenderContentHelpers(self).album_requires_builder(rule, source_channel, message_ids)
    async def _fetch_album_messages(self, source_channel, message_ids):
        messages = []

        for mid in message_ids:
            msg = await self._fetch_message(source_channel, mid)
            if not msg:
                break
            messages.append(msg)

        return messages

    async def _verify_album_delivery(
        self,
        *,
        target_id,
        expected_count: int,
        sent_message_ids: list[int] | None,
        target_thread_id: int | None = None,
        target_grouped_id: int | None = None,
    ):
        from .sender_telethon_helpers import SenderTelethonHelpers

        return await SenderTelethonHelpers(self).verify_album_delivery(
            target_id=target_id,
            expected_count=expected_count,
            sent_message_ids=sent_message_ids,
            target_thread_id=target_thread_id,
            target_grouped_id=target_grouped_id,
        )

    async def _verify_self_loop_video_metadata(
        self,
        *,
        rule_id,
        source_message_id,
        target_id,
        sent_message_id,
    ) -> None:
        from .sender_telethon_helpers import SenderTelethonHelpers

        return await SenderTelethonHelpers(self).verify_self_loop_video_metadata(
            rule_id=rule_id,
            source_message_id=source_message_id,
            target_id=target_id,
            sent_message_id=sent_message_id,
        )

    async def _try_add_normal_reaction(
        self,
        client,
        entity,
        sent_message_id,
        session_name: str,
        rule_id: int | None = None,
    ) -> bool:
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._try_add_normal_reaction(
            client, entity, sent_message_id, session_name, rule_id=rule_id
        )

    async def _try_add_premium_reactions(
        self, client, entity, sent_message_id, session_name: str, fixed_reactions: list[str], rule_id: int | None = None
    ) -> bool:
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._try_add_premium_reactions(
            client, entity, sent_message_id, session_name, fixed_reactions, rule_id=rule_id
        )

    async def _confirm_reaction(self, client, entity, message_id: int, emoji: str) -> bool:
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._confirm_reaction(client, entity, message_id, emoji)

    async def _confirm_reaction_set(
        self, client, entity, message_id: int, emojis: list[str]
    ) -> tuple[bool, list[str]]:
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._confirm_reaction_set(client, entity, message_id, emojis)

    async def _select_reaction_message_id(
        self, target_id, sent_message_ids: list[int] | None
    ) -> tuple[int | None, str]:
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._select_reaction_message_id(target_id, sent_message_ids)

    async def _add_reaction_if_possible(self, target_id, sent_message_id, rule_id: int | None = None):
        from .reaction_delivery import ReactionDelivery

        return await ReactionDelivery(self)._add_reaction_if_possible(
            target_id, sent_message_id, rule_id=rule_id
        )

    async def _add_reaction_for_rule_if_possible(
        self,
        *,
        rule,
        target_id,
        sent_message_id,
        source_channel: str = "",
        source_message_ids: list[int] | None = None,
        delivery_id: int | None = None,
        max_age_seconds: int = 300,
        allow_unverified_self_loop_target: bool = False,
        publication_intent=None,
    ) -> dict:
        from .reaction_delivery import ReactionDelivery
        kwargs = {
            "rule": rule, "target_id": target_id, "sent_message_id": sent_message_id,
            "source_channel": source_channel,
            "source_message_ids": source_message_ids,
            "delivery_id": delivery_id,
            "max_age_seconds": max_age_seconds,
            **({"publication_intent": publication_intent} if publication_intent is not None else {}),
            **({"allow_unverified_self_loop_target": True} if allow_unverified_self_loop_target else {}),
        }
        try:
            return await asyncio.wait_for(
                ReactionDelivery(self)._add_reaction_for_rule_if_possible(**kwargs),
                timeout=POST_SEND_REACTION_TIMEOUT_SEC,
            )
        except asyncio.TimeoutError:
            logger.warning(
                "POST_SEND_REACTION_TIMEOUT | rule_id=%s | delivery_id=%s | target_id=%s | message_id=%s",
                getattr(rule, "id", None), delivery_id, target_id, sent_message_id,
            )
            return {"applied": False, "enqueued": False, "reason": "reaction_timeout"}

    async def process_rule_once(self, rule):
        schedule_mode = getattr(rule, "schedule_mode", "interval") or "interval"

        decision = TopTimeGuardService(self.db, logger=logger).build_guard_decision(rule, at_iso=utc_now_iso())
        if decision.get("blocked") is True and decision.get("resume_at"):
            resume_at = str(decision["resume_at"])
            resume_dt = datetime.fromisoformat(resume_at)
            if resume_dt.tzinfo is None:
                resume_dt = resume_dt.replace(tzinfo=timezone.utc)
            next_run_at = (resume_dt.astimezone(timezone.utc) + timedelta(seconds=GLOBAL_INTERVAL_GAP_SECONDS)).isoformat()
            await run_db(self.scheduler_service.set_next_run, int(rule.id), next_run_at)
            pause = decision.get("pause") or {}
            logger.info(
                "TOP_TIME_GUARD_BLOCKED_AUTO_POST | rule_id=%s | target_id=%s | target_thread_id=%s | pause_id=%s | resume_at=%s | next_run_at=%s",
                int(rule.id),
                str(getattr(rule, "target_id", "") or ""),
                getattr(rule, "target_thread_id", None),
                pause.get("id"),
                resume_at,
                next_run_at,
            )
            if hasattr(self.db, "log_event"):
                await run_db(
                    self.db.log_event,
                    event_type="top_time_auto_postponed",
                    rule_id=int(rule.id),
                    target_id=str(getattr(rule, "target_id", "") or ""),
                    target_thread_id=getattr(rule, "target_thread_id", None),
                    status="postponed",
                    extra={
                        "pause_id": pause.get("id"),
                        "target_id": str(getattr(rule, "target_id", "") or ""),
                        "target_thread_id": getattr(rule, "target_thread_id", None),
                        "resume_at": resume_at,
                        "next_run_at": next_run_at,
                        "reason": "top_time_pause",
                    },
                )
            return False

        taken = await run_db(self._take_due_delivery_sync, rule.id, schedule_mode)
        if not taken:
            return False

        due = taken["due"]
        post_id = taken["post_id"]

        delivery_id = int(due["delivery_id"])
        source_channel = str(due["source_channel"])
        message_id = int(due["message_id"])
        media_group_id = due["media_group_id"]
        target_id = str(due["target_id"])
        target_thread_id = due["target_thread_id"]
        interval = int(due["interval"])

        try:
            rule_mode = getattr(rule, "mode", "repost") or "repost"

            # VIDEO-РЕЖИМ:
            # Даже если сообщение пришло из альбома, обрабатываем его как отдельный пост.
            if rule_mode == "video":
                outcome = await self._deliver_single_video(
                    rule,
                    delivery_id,
                    message_id,
                    source_channel,
                    target_id,
                    target_thread_id,
                )
                ok = bool(outcome.get("ok")) if isinstance(outcome, dict) else bool(outcome)

                if ok or schedule_mode == "fixed":
                    await run_db(self._touch_rule_after_send_sync, rule.id, interval)

                return ok

            # REPOST-РЕЖИМ:
            # Старая стабильная логика альбомов сохраняется как есть.

            if media_group_id:
                prepared_album = await run_db(
                    self._prepare_album_delivery_sync,
                    rule.id,
                    source_channel,
                    due["source_thread_id"],
                    str(media_group_id),
                )

                album_rows = prepared_album["album_rows"]

                if prepared_album["already_sent"]:
                    logger.warning(
                        "⛔ Альбом media_group_id=%s уже был отправлен по правилу %s, пропускаю повторную доставку",
                        media_group_id,
                        rule.id,
                    )
                    return True

                ok = await self._deliver_album(
                    rule,
                    album_rows,
                    source_channel,
                    target_id,
                    target_thread_id,
                )

                if ok or schedule_mode == "fixed":
                    await run_db(self._touch_rule_after_send_sync, rule.id, interval)

                return ok

            # Обычный одиночный репост
            ok = await self._deliver_single(
                rule,
                delivery_id,
                message_id,
                source_channel,
                target_id,
                target_thread_id,
            )

            if ok or schedule_mode == "fixed":
                await run_db(self._touch_rule_after_send_sync, rule.id, interval)

            return ok

        except Exception as exc:
            logger.exception("Ошибка доставки rule=%s delivery=%s", rule.id, delivery_id)

            await run_db(
                self._handle_process_rule_exception_sync,
                rule_id=rule.id,
                delivery_id=delivery_id,
                post_id=post_id,
                message_id=message_id,
                source_channel=source_channel,
                target_id=target_id,
                target_thread_id=target_thread_id,
                media_group_id=str(media_group_id) if media_group_id is not None else None,
                schedule_mode=schedule_mode,
                interval=interval,
                error_text=str(exc),
            )
            return False

    async def execute_repost_single_from_job(
        self,
        *,
        rule_id: int,
        delivery_id: int,
        message_id: int,
        source_channel: str,
        source_thread_id: int | None = None,
        target_id: str,
        target_thread_id: int | None = None,
        mode: str = "repost",
        interval: int = 0,
        schedule_mode: str = "interval",
        media_group_id: str | None = None,
        job_type: str | None = None,
    ) -> bool:
        normalized_schedule_mode = str(schedule_mode or "interval")
        normalized_mode = str(mode or "repost")
        logger.info(
            "JOB EXECUTOR | repost_single | start | rule_id=%s | delivery_id=%s | message_id=%s | mode=%s | schedule_mode=%s",
            rule_id,
            delivery_id,
            message_id,
            normalized_mode,
            normalized_schedule_mode,
        )
        # A previous worker can quarantine a confirmed self-loop echo and
        # crash before completing its job. That delivery must never reach a
        # new Telegram RPC merely because no attempt was created.
        async def check_quarantined_echo() -> dict | bool | None:
            lookup = getattr(self.db, "get_delivery", None)
            if not callable(lookup):
                return None
            row = await run_db(lookup, int(delivery_id))
            if not isinstance(row, dict):
                return None
            status = str(row.get("status") or "").lower()
            reason = str(row.get("error_text") or "").lower()
            if status == "sent":
                return True
            if status == "faulty" and reason == "repost_original_document_invalid_non_retryable":
                return _repost_document_rejected_result()
            if status == "faulty" and (
                "self-loop: confirmed publication echo" in reason
                or "self_loop" in reason
            ):
                return {
                    "ok": False, "retryable": False, "accepted": False,
                    "manual_review_required": True, "non_retryable": True,
                    "error_text": "self_loop_echo_delivery_already_quarantined",
                }
            return None

        early_echo = await check_quarantined_echo()
        if early_echo is not None:
            return early_echo
        idempotency_key = build_delivery_idempotency_key(operation_kind="single", delivery_id=int(delivery_id), target_id=str(target_id))
        from .single_publication_reconciliation import reconcile_pending_publication
        pending_result = await reconcile_pending_publication(self, idempotency_key)
        if pending_result is not None:
            return pending_result
        attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, idempotency_key)
        cached_ids = extract_sent_message_ids_from_attempt(attempt)
        attempt_status = str((attempt or {}).get("status") or "").lower() if isinstance(attempt, dict) else ""
        if attempt_status == "failed_before_send" and attempt.get("error_text") == "repost_original_document_invalid_non_retryable":
            # Restore a terminal delivery if a scheduler has reopened its row.
            mark_faulty = getattr(self.db, "mark_delivery_faulty_if_attempt_unverified", None)
            if callable(mark_faulty):
                await run_db(mark_faulty, int(delivery_id), idempotency_key, "repost_original_document_invalid_non_retryable")
            return _repost_document_rejected_result()
        if attempt_status == "verified" and cached_ids:
            logger.info("DELIVERY_ATTEMPT_VERIFIED_CACHE_HIT | operation=single | key=%s | delivery_id=%s | sent_message_ids=%s", idempotency_key, delivery_id, cached_ids)
            await run_db(self._mark_delivery_sent_sync, int(delivery_id), sent_message_id=int(cached_ids[0]), sent_message_ids=cached_ids, target_id=str(target_id), delivery_method="idempotency_verified_cache")
            return True
        if attempt_status == "failed_after_send":
            # This is a terminal, ambiguous Telegram send. The same logical
            # attempt cannot safely be retried: neither Bot API nor the original
            # MTProto call guarantees that another send would be idempotent.
            # Do not spend all job retries rereading an immutable failed ledger.
            error = (
                "copy_single_uncertain_no_fallback: "
                "cached attempt awaiting authoritative target confirmation"
            )
            if hasattr(self.db, "mark_delivery_faulty_if_attempt_unverified"):
                await run_db(
                    self.db.mark_delivery_faulty_if_attempt_unverified,
                    int(delivery_id), idempotency_key, error,
                )
            logger.warning(
                "REPOST_SINGLE_CACHE_TERMINAL_MANUAL_REVIEW | rule_id=%s | "
                "delivery_id=%s | attempt_status=%s | action=no_second_send_no_job_retry",
                rule_id, delivery_id, attempt_status,
            )
            return {
                "ok": False, "retryable": False, "accepted": False,
                "manual_review_required": True, "non_retryable": True,
                "idempotency_key": idempotency_key, "error_text": error,
            }
        if attempt_status in {"sending", "accepted"}:
            # An accepted ID is not necessarily visible in this target. Never
            # issue another send after an ambiguous response or worker restart.
            verified_ids = []
            if attempt_status == "accepted" and cached_ids:
                verified_ids = await self._confirm_target_delivery_message_ids_with_retry(
                    rule_id=rule_id, delivery_id=delivery_id,
                    source_channel=str(source_channel), target_id=str(target_id),
                    source_message_ids=[int(message_id)],
                    candidate_sent_message_ids=cached_ids, method="repost_single_cache_reconcile",
                    max_age_seconds=86400 * 30,
                )
            if verified_ids:
                promoted = bool(
                    hasattr(self.db, "mark_delivery_attempt_verified")
                    and await run_db(
                        self.db.mark_delivery_attempt_verified, idempotency_key,
                        sent_message_ids=verified_ids,
                    )
                )
                if promoted:
                    await run_db(
                        self._mark_delivery_sent_sync, int(delivery_id),
                        sent_message_id=int(verified_ids[0]), sent_message_ids=verified_ids,
                        target_id=str(target_id), delivery_method="idempotency_cache_reconciled",
                    )
                    return True
                logger.warning(
                    "REPOST_SINGLE_CACHE_PROMOTION_REJECTED | rule_id=%s | delivery_id=%s | "
                    "candidate_ids=%s | action=defer_no_delivery_mutation",
                    rule_id, delivery_id, verified_ids,
                )
            error = "copy_single_uncertain_no_fallback: cached attempt awaiting authoritative target confirmation"
            logger.warning(
                "REPOST_SINGLE_CACHE_UNRESOLVED | rule_id=%s | delivery_id=%s | attempt_status=%s | "
                "candidate_ids=%s | action=read_only_retry_no_second_send",
                rule_id, delivery_id, attempt_status, cached_ids,
            )
            # Another worker may still own the send/verification. Do not
            # downgrade its successful delivery to faulty from this contender.
            return {"ok": False, "retryable": True, "accepted": False,
                    "error_text": error, "manual_review_required": True,
                    "idempotency_key": idempotency_key}
        await run_db(self.db.create_delivery_attempt, delivery_id=int(delivery_id), rule_id=int(rule_id), tenant_id=1, job_id=None, idempotency_key=idempotency_key, operation_kind="single", status="created", target_id=str(target_id), source_message_ids=[int(message_id)])
        logger.info("DELIVERY_ATTEMPT_CREATED | operation=single | key=%s | delivery_id=%s", idempotency_key, delivery_id)
        # Transport is chosen later (copy, Telethon or fallback). Marking it
        # as copy_single here falsely reports a copy even when caption policy
        # skips Bot API copying entirely.
        acquired = await run_db(
            self.db.mark_delivery_attempt_sending, idempotency_key,
            job_id=None, telegram_method="repost_single_transport_pending",
        )
        if not acquired:
            logger.warning("REPOST_SINGLE_SEND_ATTEMPT_NOT_ACQUIRED | rule_id=%s | delivery_id=%s | key=%s | action=no_send", rule_id, delivery_id, idempotency_key)
            return _terminal_non_retryable_result("copy_single_uncertain_no_fallback: concurrent attempt owns the write")
        logger.info("DELIVERY_ATTEMPT_SENDING | operation=single | key=%s | delivery_id=%s", idempotency_key, delivery_id)
        intent = PublicationIntent(self.db, idempotency_key)
        try:
            rule = await run_db(self.db.get_rule, int(rule_id))
            if not rule:
                raise RuntimeError(f"Правило #{rule_id} не найдено для repost_single")
            # A competing recovery may have fenced this delivery during
            # identity persistence. Recheck immediately before the transport.
            late_echo = await check_quarantined_echo()
            if late_echo is not None:
                await run_db(
                    self.db.mark_delivery_attempt_failed, idempotency_key,
                    status="failed_before_send",
                    error_text=(late_echo.get("error_text", "self_loop_echo_delivery_already_quarantined")
                                if isinstance(late_echo, dict) else "self_loop_echo_delivery_already_quarantined"),
                )
                return late_echo
            with publication_scope(intent):
                ok = await self._deliver_single(
                    rule,
                    int(delivery_id),
                    int(message_id),
                    str(source_channel),
                    str(target_id),
                    target_thread_id,
                    idempotency_key=idempotency_key,
                )
            if not ok:
                pending_result = await reconcile_pending_publication(self, idempotency_key)
                if pending_result is not None:
                    return pending_result
            if ok or normalized_schedule_mode == "fixed":
                await run_db(self._touch_rule_after_send_sync, int(rule_id), int(interval))
            if ok:
                logger.info(
                    "JOB EXECUTOR | repost_single | success | rule_id=%s | delivery_id=%s",
                    rule_id,
                    delivery_id,
                )
            else:
                delivery_row = await run_db(self.db.get_delivery, int(delivery_id))
                if (isinstance(delivery_row, dict)
                        and delivery_row.get("status") == "faulty"
                        and delivery_row.get("error_text") == "repost_original_document_invalid_non_retryable"
                        and not intent.possible_write):
                    error = "repost_original_document_invalid_non_retryable"
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text=error)
                    return _repost_document_rejected_result()
                if _is_terminal_non_retryable_delivery(delivery_row):
                    terminal_error = str(delivery_row.get("error_text") or "telethon_send_accepted_target_id_unresolved_non_retryable")
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=terminal_error)
                    logger.warning(
                        "JOB EXECUTOR | repost_single | terminal_non_retryable | rule_id=%s | delivery_id=%s | error=%s",
                        rule_id,
                        delivery_id,
                        terminal_error,
                    )
                    return _terminal_non_retryable_result(terminal_error)
                if intent.possible_write:
                    error = "telethon_send_attempted_result_unknown_non_retryable"
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=error)
                    return _terminal_non_retryable_result(error)
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text="executor returned unsuccessful result")
                logger.info("DELIVERY_ATTEMPT_FAILED_BEFORE_SEND | operation=single | key=%s | delivery_id=%s", idempotency_key, delivery_id)
                logger.warning(
                    "JOB EXECUTOR | repost_single | failed | rule_id=%s | delivery_id=%s | error=исполнитель вернул неуспешный результат",
                    rule_id,
                    delivery_id,
                )
            return bool(ok)
        except TerminalRepostFenceUnavailable:
            # Never turn a failed terminal-fence write into an ordinary retryable
            # attempt. The existing sending/accepted ledger fences recovery.
            raise
        except Exception as exc:
            if intent.possible_write:
                error = "telethon_send_attempted_result_unknown_non_retryable"
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=error)
                logger.exception("PUBLICATION_FAILED_AFTER_RPC | key=%s | action=no_resend", idempotency_key)
                return _terminal_non_retryable_result(error)
            await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text=str(exc))
            logger.info("DELIVERY_ATTEMPT_FAILED_BEFORE_SEND | operation=single | key=%s | delivery_id=%s", idempotency_key, delivery_id)
            logger.warning(
                "JOB EXECUTOR | repost_single | failed | rule_id=%s | delivery_id=%s | error=%s",
                rule_id,
                delivery_id,
                exc,
            )
            logger.exception(
                "JOB EXECUTOR | repost_single | ошибка выполнения rule_id=%s delivery_id=%s",
                rule_id,
                delivery_id,
            )
            raise

    async def execute_repost_album_from_job(
        self,
        *,
        rule_id: int,
        delivery_id: int | None = None,
        message_id: int | None = None,
        source_channel: str,
        source_thread_id: int | None,
        media_group_id: str | None = None,
        target_id: str,
        target_thread_id: int | None,
        mode: str = "repost",
        interval: int = 0,
        schedule_mode: str = "interval",
        job_type: str | None = None,
        delivery_ids: list[int] | None = None,
        pre_send_echo_guard=None,
    ) -> bool:
        normalized_schedule_mode = str(schedule_mode or "interval")
        normalized_mode = str(mode or "repost")
        logger.info(
            "JOB EXECUTOR | repost_album | start | rule_id=%s | delivery_id=%s | message_id=%s | mode=%s | schedule_mode=%s",
            rule_id,
            delivery_id,
            message_id,
            normalized_mode,
            normalized_schedule_mode,
        )
        album_delivery_ids = [int(x) for x in (delivery_ids or [])]
        if not album_delivery_ids and delivery_id is not None:
            album_delivery_ids = [int(delivery_id)]
        album_source_ids = list(album_delivery_ids)
        idempotency_key = build_delivery_idempotency_key(
            operation_kind="album", rule_id=int(rule_id), target_id=str(target_id),
            media_group_id=media_group_id, source_message_ids=album_source_ids,
        )
        # Existing production attempts used a group-only key. Reuse it only
        # for exactly the same immutable delivery vector, never for a changed
        # album that could otherwise inherit another member's sent IDs.
        if media_group_id:
            old_key = build_delivery_idempotency_key(
                operation_kind="album", rule_id=int(rule_id), target_id=str(target_id),
                media_group_id=media_group_id,
            )
            if old_key != idempotency_key:
                old_attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, old_key)
                if isinstance(old_attempt, dict) and str(old_attempt.get("status") or "") not in {"failed_before_send", ""}:
                    old_members = old_attempt.get("source_message_ids_json") or []
                    if isinstance(old_members, str):
                        try:
                            old_members = json.loads(old_members)
                        except (TypeError, ValueError):
                            old_members = []
                    if (
                        isinstance(old_members, list)
                        and sorted(old_members) == sorted(album_delivery_ids)
                    ):
                        idempotency_key = old_key
                    else:
                        error = "album_member_set_changed_manual_review_no_resend"
                        for album_id in album_delivery_ids:
                            await run_db(self._mark_delivery_faulty_sync, album_id, error)
                        return _terminal_non_retryable_result(error)
            conflict_lookup = getattr(self.db, "find_conflicting_album_attempt", None)
            if callable(conflict_lookup):
                conflict = await run_db(
                    conflict_lookup, rule_id=int(rule_id), target_id=str(target_id),
                    media_group_id=str(media_group_id), current_key=idempotency_key,
                    current_delivery_ids=album_delivery_ids,
                )
                if conflict:
                    if (conflict.get("status") == "failed_before_send"
                            and conflict.get("error_text") == "repost_original_document_invalid_non_retryable"):
                        # The old member vector is fenced. Quarantine this
                        # mixed cohort rather than publishing an incomplete album.
                        for album_id in album_delivery_ids:
                            await run_db(self.db.mark_delivery_faulty_if_attempt_unverified,
                                         album_id, conflict["idempotency_key"], "repost_original_document_invalid_non_retryable")
                        return _repost_document_rejected_result()
                    error = "album_conflicting_member_vector_manual_review_no_resend"
                    logger.warning(
                        "ALBUM_MEMBER_VECTOR_CONFLICT | rule=%s | target=%s | old_key=%s | new_key=%s",
                        rule_id, target_id, conflict.get("idempotency_key"), idempotency_key,
                    )
                    for album_id in album_delivery_ids:
                        await run_db(self._mark_delivery_faulty_sync, album_id, error)
                    return _terminal_non_retryable_result(error)
        from .single_publication_reconciliation import reconcile_pending_publication
        pending_result = await reconcile_pending_publication(self, idempotency_key)
        if pending_result is not None:
            return pending_result
        attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, idempotency_key)
        cached_ids = extract_sent_message_ids_from_attempt(attempt)
        attempt_status = str((attempt or {}).get("status") or "").lower() if isinstance(attempt, dict) else ""
        if attempt_status == "failed_before_send" and attempt.get("error_text") == "repost_original_document_invalid_non_retryable":
            mark_faulty = getattr(self.db, "mark_delivery_faulty_if_attempt_unverified", None)
            if callable(mark_faulty):
                for album_id in album_delivery_ids:
                    await run_db(mark_faulty, album_id, idempotency_key, "repost_original_document_invalid_non_retryable")
            return _repost_document_rejected_result()
        ledger_members = (attempt or {}).get("source_message_ids_json") if isinstance(attempt, dict) else None
        if isinstance(ledger_members, str):
            try:
                ledger_members = json.loads(ledger_members)
            except (TypeError, ValueError):
                ledger_members = None
        ledger_cached_ids = list(cached_ids)
        if attempt_status in {"verified", "accepted"} and cached_ids and len(cached_ids) == len(album_delivery_ids):
            # The album key fingerprints a SET of members. A legacy verified
            # attempt may store those members in a different order. Align
            # each target ID with its source delivery, never by positional zip.
            if (not isinstance(ledger_members, list)
                    or len(ledger_members) != len(album_delivery_ids)
                    or any(type(member_id) is not int for member_id in ledger_members)
                    or len(set(ledger_members)) != len(ledger_members)
                    or set(ledger_members) != set(album_delivery_ids)
                    or len(set(cached_ids)) != len(cached_ids)):
                error = "album_cache_member_provenance_unavailable_no_resend"
                return _terminal_non_retryable_result(error)
            cached_map = dict(zip(ledger_members, cached_ids))
            cached_ids = [cached_map[member_id] for member_id in album_delivery_ids]
        if attempt_status == "verified" and len(cached_ids) == len(album_delivery_ids) and len(set(cached_ids)) == len(cached_ids):
            logger.info("DELIVERY_ATTEMPT_VERIFIED_CACHE_HIT | operation=album | key=%s | sent_message_ids=%s", idempotency_key, cached_ids)
            await run_db(
                self._mark_album_deliveries_sent_sync,
                album_delivery_ids,
                sent_message_ids=cached_ids,
                target_id=str(target_id),
                delivery_method="idempotency_cache",
            )
            logger.info(
                "DELIVERY_ATTEMPT_CACHE_HIT | operation=album | marked deliveries sent | rule_id=%s | delivery_ids=%s",
                rule_id,
                album_delivery_ids,
            )
            return True
        if attempt_status == "accepted" and cached_ids and len(cached_ids) == len(album_delivery_ids):
            # A previously accepted copy may already exist in Telegram. Only
            # READ the target history; never send the album a second time.
            verification = await self._verify_album_delivery(
                target_id=str(target_id),
                expected_count=len(album_delivery_ids),
                sent_message_ids=cached_ids,
                target_thread_id=target_thread_id,
            )
            verified_ids = normalize_valid_sent_message_ids(
                verification.get("sent_message_ids") if verification.get("ok") else []
            )
            # The verifier reports a set of Telegram IDs, often sorted by
            # ID. It does not provide a new delivery-to-message association.
            if (verification.get("ok")
                    and len(verified_ids) == len(cached_ids)
                    and set(verified_ids) == set(cached_ids)):
                promoted = await run_db(
                    self.db.mark_delivery_attempt_verified,
                    idempotency_key,
                    sent_message_ids=ledger_cached_ids,
                )
                if promoted:
                    await run_db(
                        self._mark_album_deliveries_sent_sync,
                        album_delivery_ids, sent_message_ids=cached_ids,
                        target_id=str(target_id), delivery_method="idempotency_album_cache_reconciled",
                    )
                    logger.info(
                        "REPOST_ALBUM_CACHE_RECONCILED | rule_id=%s | delivery_ids=%s | target_ids=%s",
                        rule_id, album_delivery_ids, cached_ids,
                    )
                    return True
        if attempt_status in {"sending", "accepted", "failed_after_send"}:
            error = "telethon_send_accepted_target_id_unresolved_non_retryable: album cache awaiting confirmation"
            logger.warning(
                "REPOST_ALBUM_CACHE_UNRESOLVED | rule_id=%s | delivery_ids=%s | status=%s | "
                "candidate_ids=%s | action=read_only_retry_no_second_send",
                rule_id, album_delivery_ids, attempt_status, cached_ids,
            )
            # Never mutate another live worker's deliveries on a cache miss.
            return {"ok": False, "retryable": True, "accepted": False,
                    "error_text": error, "manual_review_required": True,
                    "idempotency_key": idempotency_key}
        await run_db(self.db.create_delivery_attempt, delivery_id=int(delivery_id or 0), rule_id=int(rule_id), tenant_id=1, job_id=None, idempotency_key=idempotency_key, operation_kind="album", status="created", target_id=str(target_id), source_message_ids=album_source_ids)
        logger.info("DELIVERY_ATTEMPT_CREATED | operation=album | key=%s | delivery_id=%s", idempotency_key, delivery_id)
        acquired = await run_db(self.db.mark_delivery_attempt_sending, idempotency_key, job_id=None, telegram_method="copy_album")
        if not acquired:
            logger.warning("REPOST_ALBUM_SEND_ATTEMPT_NOT_ACQUIRED | rule_id=%s | delivery_id=%s | action=no_send", rule_id, delivery_id)
            return _terminal_non_retryable_result("telethon_send_accepted_target_id_unresolved_non_retryable: concurrent album attempt")
        logger.info("DELIVERY_ATTEMPT_SENDING | operation=album | key=%s | delivery_id=%s", idempotency_key, delivery_id)
        intent = PublicationIntent(self.db, idempotency_key)
        try:
            # INSERT ON CONFLICT preserves the original vector. Re-read it
            # after acquiring the send right, including a concurrent insert
            # between the initial lookup and creation. Never infer its order
            # from the retried job or the membership fingerprint.
            claimed_attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, idempotency_key)
            claimed_members = claimed_attempt.get("source_message_ids_json") if isinstance(claimed_attempt, dict) else None
            if isinstance(claimed_members, str):
                try:
                    claimed_members = json.loads(claimed_members)
                except (TypeError, ValueError):
                    claimed_members = None
            if (not isinstance(claimed_members, list)
                    or len(claimed_members) != len(album_delivery_ids)
                    or any(type(member_id) is not int for member_id in claimed_members)
                    or len(set(claimed_members)) != len(claimed_members)
                    or set(claimed_members) != set(album_delivery_ids)):
                error = "album_cache_member_provenance_unavailable_no_resend"
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key,
                             status="failed_before_send", error_text=error)
                return _terminal_non_retryable_result(error)
            album_delivery_ids = list(claimed_members)
            rule = await run_db(self.db.get_rule, int(rule_id))
            if not rule:
                raise RuntimeError(f"Правило #{rule_id} не найдено для repost_album")
            if not media_group_id:
                raise RuntimeError("Не указан media_group_id для repost_album")

            album_rows = await run_db(
                self.db.get_processing_album_for_rule,
                int(rule_id),
                str(source_channel),
                source_thread_id,
                str(media_group_id),
            )
            if not album_rows:
                raise RuntimeError(f"Не найден processing-альбом media_group_id={media_group_id}")
            actual_delivery_ids = [int(r["delivery_id"]) for r in album_rows]
            if sorted(actual_delivery_ids) != sorted(album_delivery_ids):
                # No RPC was entered. Return a terminal, explicitly fenced
                # result rather than requeueing the now-stale job forever.
                error = "album_membership_changed_pre_send_manual_review"
                await run_db(
                    self.db.mark_delivery_attempt_failed, idempotency_key,
                    status="failed_before_send", error_text=error,
                )
                return {
                    "ok": False, "retryable": False, "accepted": False,
                    "manual_review_required": True,
                    "album_membership_changed_pre_send": True,
                    "idempotency_key": idempotency_key, "error_text": error,
                }
            # Preserve the attempt's immutable delivery vector ordering
            # throughout the RPC and target-ID ledger, even if DB rows arrive
            # in a different order.
            rows_by_delivery = {int(row["delivery_id"]): row for row in album_rows}
            if len(rows_by_delivery) != len(album_delivery_ids):
                raise RuntimeError("Album rows have duplicate delivery IDs")
            album_rows = [rows_by_delivery[member_id] for member_id in album_delivery_ids]

            if pre_send_echo_guard is not None:
                echoes = await pre_send_echo_guard(album_delivery_ids)
                if echoes is None or echoes:
                    error = "self_loop_album_echo_fenced_before_send"
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key,
                                 status="failed_before_send", error_text=error)
                    return {"ok": False, "retryable": False, "self_loop_echo_fenced": True}
            with publication_scope(intent):
                ok = await self._deliver_album(
                    rule,
                    album_rows,
                    str(source_channel),
                    str(target_id),
                    target_thread_id,
                    idempotency_key=idempotency_key,
                )
            if not ok:
                pending_result = await reconcile_pending_publication(self, idempotency_key)
                if pending_result is not None:
                    return pending_result
            if ok or normalized_schedule_mode == "fixed":
                await run_db(self._touch_rule_after_send_sync, int(rule_id), int(interval))
            if ok:
                latest_attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, idempotency_key)
                sent_ids = extract_sent_message_ids_from_attempt(latest_attempt)
                try:
                    await run_db(
                        self._mark_album_deliveries_sent_sync,
                        album_delivery_ids,
                        sent_message_ids=sent_ids,
                        target_id=str(target_id),
                        delivery_method="repost_album",
                    )
                except Exception as mark_exc:
                    logger.warning(
                        "JOB EXECUTOR | repost_album | cannot mark deliveries sent | rule_id=%s | delivery_ids=%s | error=%s",
                        rule_id,
                        album_delivery_ids,
                        mark_exc,
                    )
                    raise
                logger.info(
                    "JOB EXECUTOR | repost_album | marked deliveries sent | rule_id=%s | delivery_ids=%s",
                    rule_id,
                    album_delivery_ids,
                )
                logger.info(
                    "JOB EXECUTOR | repost_album | success | rule_id=%s | delivery_id=%s | delivery_ids=%s",
                    rule_id,
                    delivery_id,
                    album_delivery_ids,
                )
            else:
                delivery_rows = [await run_db(self.db.get_delivery, int(row_id)) for row_id in album_delivery_ids]
                if (delivery_rows and not intent.possible_write
                        and all(isinstance(row, dict) and row.get("status") == "faulty"
                                and row.get("error_text") == "repost_original_document_invalid_non_retryable" for row in delivery_rows)):
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key,
                                 status="failed_before_send", error_text="repost_original_document_invalid_non_retryable")
                    return _repost_document_rejected_result()
                terminal_rows = [row for row in delivery_rows if _is_terminal_non_retryable_delivery(row)]
                if delivery_rows and len(terminal_rows) == len(delivery_rows):
                    terminal_error = str(terminal_rows[0].get("error_text") or "telethon_send_accepted_target_id_unresolved_non_retryable")
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=terminal_error)
                    logger.warning(
                        "JOB EXECUTOR | repost_album | terminal_non_retryable | rule_id=%s | delivery_ids=%s | error=%s",
                        rule_id,
                        album_delivery_ids,
                        terminal_error,
                    )
                    return _terminal_non_retryable_result(terminal_error)
                if intent.possible_write:
                    error = "telethon_send_attempted_result_unknown_non_retryable"
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=error)
                    return _terminal_non_retryable_result(error)
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text="executor returned unsuccessful result")
                logger.info("DELIVERY_ATTEMPT_FAILED_BEFORE_SEND | operation=album | key=%s | delivery_id=%s", idempotency_key, delivery_id)
                logger.warning(
                    "JOB EXECUTOR | repost_album | failed | rule_id=%s | delivery_id=%s | error=исполнитель вернул неуспешный результат",
                    rule_id,
                    delivery_id,
                )
            return bool(ok)
        except TerminalRepostFenceUnavailable:
            # Never turn a failed terminal-fence write into an ordinary retryable
            # attempt. The existing sending/accepted ledger fences recovery.
            raise
        except Exception as exc:
            if intent.possible_write:
                error = "telethon_send_attempted_result_unknown_non_retryable"
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=error)
                logger.exception("PUBLICATION_FAILED_AFTER_RPC | key=%s | action=no_resend", idempotency_key)
                return _terminal_non_retryable_result(error)
            await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text=str(exc))
            logger.info("DELIVERY_ATTEMPT_FAILED_BEFORE_SEND | operation=album | key=%s | delivery_id=%s", idempotency_key, delivery_id)
            logger.warning(
                "JOB EXECUTOR | repost_album | failed | rule_id=%s | delivery_id=%s | error=%s",
                rule_id,
                delivery_id,
                exc,
            )
            logger.exception(
                "JOB EXECUTOR | repost_album | ошибка выполнения rule_id=%s delivery_id=%s",
                rule_id,
                delivery_id,
            )
            raise

    async def execute_video_delivery_from_job(
        self,
        *,
        rule_id: int,
        delivery_id: int,
        message_id: int,
        source_channel: str,
        source_thread_id: int | None = None,
        target_id: str,
        target_thread_id: int | None = None,
        mode: str = "video",
        interval: int = 0,
        schedule_mode: str = "interval",
        media_group_id: str | None = None,
        job_type: str | None = None,
    ) -> bool:
        normalized_schedule_mode = str(schedule_mode or "interval")
        normalized_mode = str(mode or "video")
        idempotency_key = build_delivery_idempotency_key(operation_kind="video_send", delivery_id=int(delivery_id), target_id=str(target_id))
        from .single_publication_reconciliation import reconcile_pending_publication
        pending_result = await reconcile_pending_publication(self, idempotency_key)
        if pending_result is not None:
            return pending_result
        logger.info(
            "JOB EXECUTOR | video_delivery | start | rule_id=%s | delivery_id=%s | message_id=%s | mode=%s | schedule_mode=%s",
            rule_id,
            delivery_id,
            message_id,
            normalized_mode,
            normalized_schedule_mode,
        )
        has_attempt_ledger = all(
            hasattr(self.db, name)
            for name in (
                "get_delivery_attempt_by_idempotency_key",
                "create_delivery_attempt",
                "mark_delivery_attempt_sending",
                "mark_delivery_attempt_accepted",
                "mark_delivery_attempt_failed",
            )
        )
        acquired = False
        publication_possible = False
        intent = PublicationIntent(self.db, idempotency_key)
        try:
            attempt = await run_db(self.db.get_delivery_attempt_by_idempotency_key, idempotency_key) if has_attempt_ledger else None
            cached_sent_ids = extract_sent_message_ids_from_attempt(attempt)
            status = str((attempt or {}).get("status") or "").lower()
            if status in {"sending", "accepted", "verified", "failed_after_send"}:
                valid_cached_ids = []
                if status == "verified" and cached_sent_ids:
                    try:
                        valid_cached_ids = await self._confirm_target_delivery_message_ids_with_retry(
                            rule_id=rule_id, delivery_id=delivery_id,
                            source_channel=source_channel, target_id=target_id,
                            source_message_ids=[int(message_id)],
                            candidate_sent_message_ids=cached_sent_ids,
                            method="video_delivery_cache_verify",
                            max_age_seconds=86400 * 30,
                        )
                    except Exception as exc:
                        logger.warning("VIDEO_DELIVERY_CACHE_VERIFY_FAILED | rule_id=%s | delivery_id=%s | error=%s", rule_id, delivery_id, exc)
                if valid_cached_ids:
                    if hasattr(self.db, "mark_delivery_attempt_verified"):
                        await run_db(self.db.mark_delivery_attempt_verified, idempotency_key, sent_message_ids=valid_cached_ids)
                    rule = await run_db(self.db.get_rule, rule_id)
                    if rule:
                        await self._run_post_send_step_safe(
                            step_name="reaction_after_video_delivery_cache_verify",
                            rule_id=rule_id, delivery_id=delivery_id,
                            idempotency_key=idempotency_key,
                            accepted_sent_message_ids=valid_cached_ids,
                            coro_factory=lambda: self._add_reaction_for_rule_if_possible(
                                rule=rule, target_id=target_id, sent_message_id=int(valid_cached_ids[0]),
                                source_channel=source_channel, source_message_ids=[int(message_id)],
                                delivery_id=delivery_id,
                            ),
                        )
                    await run_db(self._mark_delivery_sent_sync, int(delivery_id), sent_message_id=int(valid_cached_ids[0]), sent_message_ids=valid_cached_ids, target_id=str(target_id), delivery_method="video_delivery_cache_verified")
                    return True
                error = "video_send_accepted_target_id_unresolved_non_retryable"
                logger.warning("VIDEO_DELIVERY_CACHE_UNRESOLVED | rule_id=%s | delivery_id=%s | status=%s | candidate_ids=%s | action=no_resend", rule_id, delivery_id, status, cached_sent_ids)
                await run_db(self._mark_delivery_faulty_sync, delivery_id, error)
                return {"ok": False, "retryable": False, "accepted": True, "error_text": error, "manual_review_required": True}

            if has_attempt_ledger:
                await run_db(self.db.create_delivery_attempt, delivery_id=int(delivery_id), rule_id=int(rule_id), tenant_id=1, job_id=None, idempotency_key=idempotency_key, operation_kind="video_send", status="created", telegram_method=None, target_id=str(target_id), source_message_ids=[int(message_id)] if message_id else None, sent_message_ids=None, error_text=None)
                logger.info("DELIVERY_ATTEMPT_CREATED | operation=video_send | job_type=video_delivery | delivery_id=%s | rule_id=%s | target_id=%s | idempotency_key=%s", delivery_id, rule_id, target_id, idempotency_key)
                acquired = await run_db(self.db.mark_delivery_attempt_sending, idempotency_key, job_id=None, telegram_method="video_delivery")
                if not acquired:
                    return {"ok": False, "retryable": False, "accepted": True, "error_text": "video_delivery_attempt_not_acquired"}
                logger.info("DELIVERY_ATTEMPT_SENDING | operation=video_send | job_type=video_delivery | delivery_id=%s | rule_id=%s | target_id=%s | idempotency_key=%s", delivery_id, rule_id, target_id, idempotency_key)

            rule = await run_db(self.db.get_rule, int(rule_id))
            if not rule:
                raise RuntimeError(f"Правило #{rule_id} не найдено для video_delivery")
            # The transport scope records entry into a publication RPC.
            with publication_scope(intent):
                outcome = await self._deliver_single_video(rule, int(delivery_id), int(message_id), str(source_channel), str(target_id), target_thread_id)
            if not (outcome.get("ok") if isinstance(outcome, dict) else outcome) and not (
                isinstance(outcome, dict) and outcome.get("publication_pending")
            ):
                from .video_send_diagnostics import persist_video_failure
                await persist_video_failure(
                    self, intent, delivery_id=int(delivery_id), rule_id=int(rule_id),
                    error_text=str(outcome.get("error_text") or "video_delivery_unsuccessful")
                    if isinstance(outcome, dict) else "video_delivery_unsuccessful",
                )
            if isinstance(outcome, dict) and outcome.get("publication_pending"):
                pending_result = await reconcile_pending_publication(self, idempotency_key)
                return pending_result or {"ok": False, "accepted": True, "retryable": False,
                                          "manual_review_required": True, "error_text": "publication_receipt_missing_no_resend"}
            if isinstance(outcome, dict) and outcome.get("accepted_unresolved"):
                publication_possible = True
                # The media may already be published. Never turn this into a
                # retryable download/send job or a second upload.
                if has_attempt_ledger:
                    await run_db(
                        self.db.mark_delivery_attempt_accepted, idempotency_key,
                        sent_message_ids=normalize_valid_sent_message_ids(outcome.get("candidate_sent_message_ids") or []),
                        telegram_method="video_delivery_unresolved",
                    )
                error = str(outcome.get("error_text") or "video_send_accepted_target_id_unresolved_non_retryable")
                logger.warning("VIDEO_DELIVERY_ACCEPTED_UNRESOLVED | rule_id=%s | delivery_id=%s | action=manual_review_no_resend", rule_id, delivery_id)
                return {"ok": False, "retryable": False, "accepted": True, "transport_accepted": True, "authoritative_resolved": False, "error_text": error, "manual_review_required": True}
            if isinstance(outcome, dict) and outcome.get("rejected_before_send") and not intent.possible_write:
                publication_possible = False
                # A definite rejection may be terminal (invalid document) or
                # transient (rate limit/preflight); preserve that distinction.
                if has_attempt_ledger:
                    await run_db(
                        self.db.mark_delivery_attempt_failed,
                        idempotency_key, status="failed_before_send",
                        error_text=str(outcome.get("error_text") or "telegram rate limited"),
                    )
                logger.info(
                    "VIDEO_DELIVERY_PRE_SEND_REJECTED | delivery_id=%s | rule_id=%s | retry_after=%s",
                    delivery_id, rule_id, outcome.get("retry_after_seconds"),
                )
                error_text = str(outcome.get("error_text") or "telegram rate limited")
                if outcome.get("retryable") is False:
                    await run_db(self._mark_delivery_faulty_sync, int(delivery_id), error_text)
                    return {"ok": False, "retryable": False, "accepted": False,
                            "fallback_to_legacy": False, "error_text": error_text}
                return {
                    "ok": False, "retryable": True, "accepted": False,
                    "fallback_to_legacy": False,
                    "retry_after_seconds": int(outcome.get("retry_after_seconds") or 1),
                    "error_text": error_text,
                }
            ok = bool(outcome.get("ok")) if isinstance(outcome, dict) else bool(outcome)
            raw_sent_ids = outcome.get("sent_message_ids") if isinstance(outcome, dict) else None
            valid_sent_ids = normalize_valid_sent_message_ids(raw_sent_ids)
            post_send_accepted = bool(valid_sent_ids)
            publication_possible = bool(ok or post_send_accepted or intent.possible_write)
            if valid_sent_ids and has_attempt_ledger:
                await run_db(self.db.mark_delivery_attempt_accepted, idempotency_key, sent_message_ids=valid_sent_ids, telegram_method="video_delivery")
                if ok and hasattr(self.db, "mark_delivery_attempt_verified"):
                    await run_db(self.db.mark_delivery_attempt_verified, idempotency_key, sent_message_ids=valid_sent_ids)
                logger.info("DELIVERY_ATTEMPT_ACCEPTED | operation=video_send | job_type=video_delivery | delivery_id=%s | rule_id=%s | target_id=%s | idempotency_key=%s | sent_message_ids=%s", delivery_id, rule_id, target_id, idempotency_key, valid_sent_ids)
            elif raw_sent_ids is not None and has_attempt_ledger:
                logger.warning("DELIVERY_ATTEMPT_ACCEPTED_SKIPPED_INVALID_IDS | operation=video_send | job_type=video_delivery | delivery_id=%s | idempotency_key=%s | raw_sent_message_ids=%s", delivery_id, idempotency_key, raw_sent_ids)
            if post_send_accepted and not ok:
                error = "video_send_accepted_target_id_unresolved_non_retryable"
                logger.warning(
                    "VIDEO_DELIVERY_ACCEPTED_UNVERIFIED | delivery_id=%s | rule_id=%s | target_id=%s | candidate_ids=%s | action=no_resend",
                    delivery_id, rule_id, target_id, valid_sent_ids,
                )
                await run_db(self._mark_delivery_faulty_sync, delivery_id, error)
                return {"ok": False, "retryable": False, "accepted": True, "error_text": error, "manual_review_required": True}
            if ok or normalized_schedule_mode == "fixed":
                await run_db(self._touch_rule_after_send_sync, int(rule_id), int(interval))
            if not ok and intent.possible_write:
                error = "video_send_accepted_target_id_unresolved_non_retryable"
                if has_attempt_ledger:
                    await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_after_send", error_text=error)
                return _terminal_non_retryable_result(error)
            if not ok and has_attempt_ledger:
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status="failed_before_send", error_text="executor returned unsuccessful result")
                logger.info("DELIVERY_ATTEMPT_FAILED_BEFORE_SEND | operation=video_send | job_type=video_delivery | delivery_id=%s | rule_id=%s | target_id=%s | idempotency_key=%s", delivery_id, rule_id, target_id, idempotency_key)
            if ok:
                logger.info("JOB EXECUTOR | video_delivery | success | rule_id=%s | delivery_id=%s", rule_id, delivery_id)
            else:
                logger.warning("JOB EXECUTOR | video_delivery | failed | rule_id=%s | delivery_id=%s | error=исполнитель вернул неуспешный результат", rule_id, delivery_id)
            return bool(ok)
        except Exception as exc:
            from .video_send_diagnostics import persist_video_failure
            await persist_video_failure(self, intent, delivery_id=int(delivery_id), rule_id=int(rule_id),
                                        error_text=f"{type(exc).__name__}: {exc}")
            if has_attempt_ledger and acquired:
                failure_status = "failed_after_send" if publication_possible or intent.possible_write else "failed_before_send"
                await run_db(self.db.mark_delivery_attempt_failed, idempotency_key, status=failure_status, error_text=str(exc))
                logger.info("DELIVERY_ATTEMPT_FAILED | operation=video_send | delivery_id=%s | key=%s | status=%s", delivery_id, idempotency_key, failure_status)
            logger.warning(
                "JOB EXECUTOR | video_delivery | failed | rule_id=%s | delivery_id=%s | error=%s",
                rule_id,
                delivery_id,
                exc,
            )
            logger.exception(
                "JOB EXECUTOR | video_delivery | ошибка выполнения rule_id=%s delivery_id=%s",
                rule_id,
                delivery_id,
            )
            raise

    async def execute_video_download_from_job(
        self,
        *,
        job_id: int | None = None,
        job_attempt: int | None = None,
        rule_id: int,
        delivery_id: int,
        message_id: int,
        source_channel: str,
        target_id: str,
        invalid_file_attempts: int | None = None,
        **payload: object,
    ) -> dict:
        from .video_pipeline_stages import VideoPipelineStages

        return await VideoPipelineStages(self).execute_download_from_job(
            job_id=job_id, job_attempt=job_attempt, rule_id=rule_id, delivery_id=delivery_id,
            message_id=message_id, source_channel=source_channel, target_id=target_id,
            invalid_file_attempts=invalid_file_attempts, **payload,
        )

    async def execute_video_process_from_job(
        self,
        *,
        job_id: int | None = None,
        job_attempt: int | None = None,
        rule_id: int,
        delivery_id: int,
        source_video_path: str | None = None,
        artifact_version: int | None = None,
        invalid_file_attempts: int | None = None,
        **payload: object,
    ) -> dict:
        from .video_pipeline_stages import VideoPipelineStages

        return await VideoPipelineStages(self).execute_process_from_job(
            job_id=job_id, job_attempt=job_attempt, rule_id=rule_id, delivery_id=delivery_id,
            source_video_path=source_video_path, artifact_version=artifact_version,
            invalid_file_attempts=invalid_file_attempts, **payload,
        )

    async def _validate_mp4_file_for_pipeline(
        self,
        file_path: Path,
        *,
        delivery_id: int,
        job_id: int | None,
        stage: str,
    ) -> tuple[bool, str | None]:
        from .video_pipeline_stages import VideoPipelineStages

        return await VideoPipelineStages(self).validate_mp4_file_for_pipeline(
            file_path, delivery_id=delivery_id, job_id=job_id, stage=stage,
        )

    async def execute_video_send_from_job(
        self,
        *,
        processed_video_path: str | None = None,
        thumbnail_path: str | None = None,
        **payload: object,
    ) -> dict:
        return await self.execute_video_send_from_processed_job(
            processed_video_path=processed_video_path or payload.get("processed_file_path"),
            thumbnail_path=thumbnail_path,
            **payload,
        )

    async def execute_video_send_from_processed_job(
        self,
        *,
        processed_video_path: str | None = None,
        thumbnail_path: str | None = None,
        artifact_version: int | None = None,
        pipeline_version: int | None = None,
        **payload: object,
    ) -> dict:
        from .video_send_delivery import VideoSendDelivery

        return await VideoSendDelivery(self).execute_from_processed_job(
            processed_video_path=processed_video_path,
            thumbnail_path=thumbnail_path,
            artifact_version=artifact_version,
            pipeline_version=pipeline_version,
            **payload,
        )

    async def _deliver_single(self, rule, delivery_id, message_id, source_channel, target_id, target_thread_id, idempotency_key: str | None = None):
        from .repost_single_delivery import RepostSingleDelivery

        return await RepostSingleDelivery(self).deliver(
            rule,
            delivery_id,
            message_id,
            source_channel,
            target_id,
            target_thread_id,
            idempotency_key=idempotency_key,
        )

    async def _deliver_single_video(self, rule, delivery_id, message_id, source_channel, target_id, target_thread_id):
        from .video_single_delivery import VideoSingleDelivery

        return await VideoSingleDelivery(self).deliver(
            rule,
            delivery_id,
            message_id,
            source_channel,
            target_id,
            target_thread_id,
        )

    async def _deliver_album(self, rule, album_rows, source_channel, target_id, target_thread_id, idempotency_key: str | None = None):
        from .repost_album_delivery import RepostAlbumDelivery

        return await RepostAlbumDelivery(self).deliver(
            rule,
            album_rows,
            source_channel,
            target_id,
            target_thread_id,
            idempotency_key=idempotency_key,
        )

    async def _copy_single_via_bot(self, source_channel, target_id, message_id, target_thread_id, *, caption=None):
        from .sender_botapi_copy_helpers import SenderBotApiCopyHelpers

        return await SenderBotApiCopyHelpers(self).copy_single_via_bot(
            source_channel,
            target_id,
            message_id,
            target_thread_id,
            **({"caption": caption} if caption is not None else {}),
        )

    async def _copy_album_via_bot(self, source_channel, target_id, message_ids, target_thread_id):
        from .sender_botapi_copy_helpers import SenderBotApiCopyHelpers

        return await SenderBotApiCopyHelpers(self).copy_album_via_bot(
            source_channel,
            target_id,
            message_ids,
            target_thread_id,
        )

    async def _send_album_one_by_one(self, messages, target_id, target_thread_id, post_rows: list[dict] | None = None, caption_override: dict | None = None):
        from .sender_reupload_helpers import SenderReuploadHelpers

        return await SenderReuploadHelpers(self).send_album_one_by_one(
            messages,
            target_id,
            target_thread_id,
            post_rows=post_rows,
            **({"caption_override": caption_override} if caption_override is not None else {}),
        )

    async def _reupload_album(self, messages, target_id, target_thread_id, post_rows: list[dict] | None = None, is_self_loop: bool = False, caption_override: dict | None = None):
        from .sender_reupload_helpers import SenderReuploadHelpers

        kwargs = {"post_rows": post_rows}
        if is_self_loop:
            kwargs["is_self_loop"] = True
        if caption_override is not None:
            kwargs["caption_override"] = caption_override
        return await SenderReuploadHelpers(self).reupload_album(messages, target_id, target_thread_id, **kwargs)

    async def _fetch_message(self, source_channel, message_id):
        from .sender_fetch_download_helpers import SenderFetchDownloadHelpers

        return await SenderFetchDownloadHelpers(self).fetch_message(
            source_channel,
            message_id,
        )

    async def _download_video_source(
        self,
        message,
        *,
        delivery_id: int | None = None,
        rule_id: int | None = None,
        post_id: int | None = None,
        source_channel: str | None = None,
        target_id: str | None = None,
        source_message_id: int | None = None,
    ):
        from .sender_fetch_download_helpers import SenderFetchDownloadHelpers

        return await SenderFetchDownloadHelpers(self).download_video_source(
            message,
            delivery_id=delivery_id,
            rule_id=rule_id,
            post_id=post_id,
            source_channel=source_channel,
            target_id=target_id,
            source_message_id=source_message_id,
        )

    async def _reupload_message(self, message, target_id, target_thread_id, post_row: dict | None = None, is_self_loop: bool = False, caption_override: dict | None = None):
        from .sender_reupload_helpers import SenderReuploadHelpers

        kwargs = {"post_row": post_row}
        if is_self_loop:
            kwargs["is_self_loop"] = True
        if caption_override is not None:
            kwargs["caption_override"] = caption_override
        return await SenderReuploadHelpers(self).reupload_message(message, target_id, target_thread_id, **kwargs)

    async def execute_repost_campaign_send_copy_from_job(self, *, copy_id: int, **kwargs) -> dict:
        from .sender_campaign_copy_helpers import SenderCampaignCopyHelpers

        return await SenderCampaignCopyHelpers(self).execute_send_copy_from_job(
            copy_id=copy_id,
            **kwargs,
        )

    async def execute_repost_campaign_delete_copy_from_job(self, *, copy_id: int, **kwargs) -> dict:
        from .sender_campaign_copy_helpers import SenderCampaignCopyHelpers

        return await SenderCampaignCopyHelpers(self).execute_delete_copy_from_job(
            copy_id=copy_id,
            **kwargs,
        )
