#!/usr/bin/env python3
from __future__ import annotations

import asyncio
import argparse
import json
import os
import re
import secrets
import time
from html import escape
from dataclasses import dataclass
from types import SimpleNamespace
from weakref import WeakValueDictionary
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramRetryAfter
from app.bot_api_session import create_bot_api_session
from app.background_tasks import start_background_task, stop_background_tasks
from app.channel_title_sync import channel_title_sync_loop
from aiogram.filters import Command
from aiogram.types import (
    BotCommand,
    BotCommandScopeDefault,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    PreCheckoutQuery,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
)

from app.config import settings
from app.runtime_utils import (
    UiDatabaseMiddleware, create_background_task, run_db as run_runtime_db,
    shutdown_ui_db_executor, wait_for_db_task,
)
from app.video_emoji_validation import VideoEmojiValidator, format_validation_result, utf16_length
from app.repository_models import utc_now_iso
from app.rule_folder_handlers import register_rule_folder_handlers, consume_new_rule_folder, clear_new_rule_folder, clear_folder_input
from app.rule_folders_ui import root_view, rule_catalog_view, additional_functions_view, _button as rule_ui_button
from app.rule_catalog import CATALOG_PAGE_SIZE, RulePage
from app.user_handlers.rules import build_user_rules_keyboard as build_user_rules_keyboard_view
from app.repository import RepositoryProtocol
from app.rescan_safety import RescanBlocked, RescanSourceWriter
from app.rescan_runtime import RescanTelegramReader, maintain_rescan_lease, rescan_db
from app.repository_factory import create_repository
from app.transport import wrap_bot, wrap_telethon_client
from app.transport_policy import (
    build_reaction_policy,
    build_sender_bot_policy,
    build_sender_telethon_policy,
)
from app.keyboards import (
    format_rule_channel_choice,
    get_cancel_keyboard,
    get_channel_type_keyboard,
    get_channels_menu,
    get_diagnostics_menu,
    get_entity_kind_keyboard,
    get_main_menu,
    get_rules_menu,
    get_start_keyboard,
    get_system_menu,
)
from app.logging_setup import setup_logging
from app.parser import parse_channel_history, parse_group_history
from app.sender import SenderService
from app.rule_card_schedule import rule_schedule_label, rule_fixed_times_label, rule_next_send_label
from app.delivery_error_text import describe_delivery_error
telethon_client = None
video_emoji_validator = VideoEmojiValidator()
video_caption_save_locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
from app.telegram_client import create_telethon_client, create_reaction_clients
from app.ui_error_policy import UIActionResult, UIErrorPolicy
from app.ui_navigation import CallbackNavigationMiddleware, edit_result_status, callback_locks
from app.rich_rule_buttons import try_edit_rich_catalog
from app import live_status_repository as live_status_repo, live_status_ui
from app.reaction_auth_state import is_reaction_auth_state, is_reaction_account_reactions_input_state
from app.scheduler_service import SchedulerService
from app.runtime_roles import ForwardingControlUnavailable, RuntimeOwnership, normalize_runtime_role, run_role as run_runtime_role
from app.job_worker_lifecycle import JobWorkerLifecycle
from app.health_service import get_system_health, update_heartbeat
from app.ops_health_service import build_operational_snapshot
from app.preflight_checks import PreflightError, run_preflight_checks
from app.runtime_context import RuntimeContext
from app.worker_runtime import run_heavy_worker, run_light_worker
from app.delivery_job_fence import cancel_local_rule_delivery_jobs
from app.worker_resource_policy import POLICY as WORKER_RESOURCE_POLICY
from app.reaction_worker import ReactionWorker
from app.scheduler_runtime import run_scheduler_loop
from app.job_watchdog import run_watchdog_loop
from app.tenant_service import TenantService
from app.subscription_service import SubscriptionService
from app.usage_service import UsageService
from app.limit_service import LimitService
from app.invoice_service import InvoiceService
from app.billing_service import BillingService
from app.payment_service import PaymentService
from app.recovery_service import RecoveryService
from app.saas_bootstrap import ensure_owner_and_default_tenant_bootstrap
from app.i18n import get_user_language, set_user_language, t as tr
from app.reaction_ui import (
    build_rule_reaction_accounts_keyboard_with_items,
    build_rule_reaction_accounts_text,
)
from app.video_clip_duration import (
    format_duration_ru,
    is_video_clip_duration_in_bounds,
    parse_video_clip_duration_input,
)
from app.repost_campaign_service import format_campaign_show_seconds_ru
from app.repost_campaign_context import (
    RepostCampaignHandlersContext,
    build_repost_campaign_runtime as build_repost_campaign_runtime_from_context,
)
from app.repost_campaign_handlers import register_repost_campaign_handlers
from app.repost_campaign_scheduled_post_handlers import register_repost_campaign_scheduled_post_handlers
from app.repost_campaign_report_handlers import register_repost_campaign_report_handlers
from app.repost_campaign_schedule_handlers import register_repost_campaign_schedule_handlers
from app.repost_campaign_message_handlers import (
    handle_repost_campaign_stateful_private_input,
    handle_vip_scheduled_post_material_message,
    register_repost_campaign_message_handlers,
)
from app.saved_post_album_service import SavedPostAlbumCaptureBuffer
from app.repost_campaign_runtime_service import RepostCampaignRuntimeService
from app.repost_campaign_runtime_tasks import RepostCampaignRuntimeTasks
from app import product_ui
from app import access_control, user_ui
from app.user_menu_handlers import UserMenuHandlersContext, register_user_menu_handlers
from app.user_status_handlers import UserStatusHandlersContext, register_user_status_handlers
from app.user_channel_handlers import UserChannelHandlersContext, handle_user_channel_state_message, register_user_channel_handlers
from app.user_handlers import (
    UserHandlersContext,
    register_user_payment_handlers,
    register_user_recovery_handlers,
    register_user_reaction_handlers,
    register_user_rule_handlers,
)

from app.intro_handlers import IntroHandlersContext, register_intro_handlers

from app.admin_handlers.system import show_billing_home
from app.admin_handlers import (
    AdminHandlersContext,
    register_admin_menu_handlers,
    register_admin_channel_handlers,
    register_admin_diagnostics_handlers,
    register_admin_system_handlers,
)

logger = setup_logging(settings.log_level)

dp = Dispatcher()
bot: Bot | None = None
db: RepositoryProtocol = create_repository()
scheduler_service = SchedulerService(db)
tenant_service = TenantService(db)
subscription_service = SubscriptionService(db)
usage_service = UsageService(db)
limit_service = LimitService(db, subscription_service, usage_service)
invoice_service = InvoiceService(db)
billing_service = BillingService(db)
payment_service = PaymentService(db)
recovery_service = RecoveryService(db, subscription_service)
telethon_client = None
reaction_clients = []
sender_service = None
runtime_context: RuntimeContext | None = None
posting_active = False
runtime_ownership = RuntimeOwnership()
job_workers = JobWorkerLifecycle(runtime_ownership, logger)
reaction_worker_task: asyncio.Task | None = None
reaction_worker_stop: asyncio.Event | None = None
scheduler_runtime_task: asyncio.Task | None = None
job_watchdog_task: asyncio.Task | None = None
user_states: dict[int, dict[str, Any]] = {}
saved_post_album_buffer = SavedPostAlbumCaptureBuffer(delay_seconds=1.2)
dashboard_tasks: dict[int, asyncio.Task] = {}
ui_policy: UIErrorPolicy | None = None
last_notifications: dict[str, datetime] = {}
rule_ui_tasks: dict[str, asyncio.Task] = {}
rescan_recovery_task: asyncio.Task | None = None
rescan_recovery_stop: asyncio.Event | None = None
live_status_notification_stop: asyncio.Event | None = None
live_status_notification_task: asyncio.Task | None = None
live_status_snapshot_cache: dict | None = None
live_status_snapshot_lock = asyncio.Lock()
rescan_recovery_job: asyncio.Task | None = None
user_handlers_ctx: UserHandlersContext | None = None
admin_handlers_ctx: AdminHandlersContext | None = None
repost_campaign_runtime_tasks: RepostCampaignRuntimeTasks | None = None
channel_title_sync_task: asyncio.Task | None = None

preview_queue_cache: dict[int, dict[str, Any]] = {}
preview_busy_users: set[int] = set()
PREVIEW_CACHE_TTL_SECONDS = 300

USER_TZ = timezone(timedelta(hours=3))
RULES_PAGE_SIZE = 8
TG_TEXT_SOFT_LIMIT = 3900
DEFAULT_TELEGRAM_COMMANDS = [
    BotCommand(command="start", description="Старт"),
    BotCommand(command="menu", description="Главное меню"),
    BotCommand(command="help", description="Помощь"),
]

MENU_NAVIGATION_TEXTS = {
    "📋 Меню",
    "🔙 Главное меню",
    "⬅️ Назад в меню",
    "❌ Отмена",
    "📈 Живой статус",
    "🔄 Правила",
    "📡 Каналы",
    "📦 Очередь",  # retired reply keyboard, navigation only
    "📋 Очередь",
    "📋 Общая очередь",
    "⚠️ Диагностика",
    "⚙️ Система",
    "💳 Финансы",
    "💳 Биллинг и тарифы",  # legacy billing reply keyboard
    "💱 Курсы валют",
    "💵 Цены тарифов",
    "💫 Фикс-цены Stars/Crypto",
    "💎 Тарифы",
    "👤 Мой аккаунт",
    "📡 Источники",
    "🎯 Получатели",
    "⚙️ Мои правила",
    "📊 Статус",
    "🌐 Язык",
    "📈 Использование",
    "🧾 Счета",
    "🧾 Мои счета",
    "💳 Оплата",
    "🆘 Поддержка",
    "📜 Список",
    "📜 Список правил",
    "📜 Список каналов",
    "📜 Мои источники",
    "📜 Мои получатели",
    "➕ Добавить канал",
    "➕ Добавить источник",
    "➕ Добавить получатель",
    "➖ Канал",
    "➖ Удалить канал",
    "➖ Удалить источник",
    "➖ Удалить получатель",
    "➕ Добавить правило",
    "⚠️ Центр ошибок",
    "📊 Журнал событий",
    "⚠️ Проблемные доставки",
    "📊 Диагностика доставки",
    "🧯 Зависшие задачи",
    "📊 Журнал системы",
    "🎨 Тест styled-кнопок",
    "▶️ Запуск",
    "▶️ Запустить пересылку",
    "⏸ Стоп",
    "⏸ Остановить пересылку",
    "Запуск",
    "Запустить пересылку",
    "Стоп",
    "Остановить пересылку",
    "🔄 Сброс",
    "🔄 Сбросить всё",
    "📊 Сброс по источнику",
}

MENU_NAVIGATION_PREFIXES = (
    "📤 ",
    "📥 ",
)


def normalize_reply_text(text: str | None) -> str:
    return (text or "").replace("\ufe0f", "").strip()


ADMIN_REPLY_KEYBOARD_ALIASES = {
    "📈 Живой статус": "📈 Живой статус",
    "🔄 Правила": "🔄 Правила",
    "📡 Каналы": "📡 Каналы",
    "💳 Финансы": "💳 Финансы",
    "💳 Биллинг и тарифы": "💳 Финансы",
    # Old keyboards must never fall through to stateful inputs or bulk reset.
    "📦 Очередь": "📋 Меню",
    "📋 Очередь": "📋 Меню",
    "📋 Общая очередь": "📋 Меню",
    "🔄 Сброс": "📋 Меню",
    "🔄 Сбросить всё": "📋 Меню",
    "📊 Сброс по источнику": "📋 Меню",
    "⚠ Диагностика": "⚠️ Диагностика",
    "⚙ Система": "⚙️ Система",
    "▶ Запустить пересылку": "▶️ Запустить пересылку",
    "▶ Запуск": "▶️ Запустить пересылку",
    "Запуск": "▶️ Запустить пересылку",
    "Запустить пересылку": "▶️ Запустить пересылку",
    "⏸ Остановить пересылку": "⏸ Остановить пересылку",
    "⏸ Стоп": "⏸ Остановить пересылку",
    "Стоп": "⏸ Остановить пересылку",
    "Остановить пересылку": "⏸ Остановить пересылку",
    "⬅ Назад в меню": "⬅️ Назад в меню",
    "📋 Меню": "📋 Меню",
    "🔙 Главное меню": "🔙 Главное меню",
}


def is_menu_navigation_text(text: str | None) -> bool:
    value = (text or "").strip()
    if not value:
        return False
    if value in MENU_NAVIGATION_TEXTS:
        return True
    return any(value.startswith(prefix) for prefix in MENU_NAVIGATION_PREFIXES)


# A token is kept alive by each in-flight input, not by an unbounded rule cache.
class _VideoCaptionRevision:
    pass


video_caption_revisions: WeakValueDictionary[int, _VideoCaptionRevision] = WeakValueDictionary()


async def _finish_caption_write(func, *args):
    """A cancelled handler must not release its rule lock ahead of the DB write."""
    return await wait_for_db_task(asyncio.create_task(run_db(func, *args)))


def reset_user_state(user_id: int | None) -> None:
    if user_id is None:
        return
    user_states.pop(user_id, None)


def _get_user_state(user_id: int | None) -> dict[str, Any]:
    if user_id is None:
        return {}
    return user_states.get(int(user_id)) or {}



def _rule_ui_task_key(kind: str, rule_id: int) -> str:
    return f"{kind}:{rule_id}"


def _schedule_rule_ui_task(task_key: str, coro) -> bool:
    if not runtime_ownership.can_poll:
        if asyncio.iscoroutine(coro):
            coro.close()
        return False
    existing = rule_ui_tasks.get(task_key)
    if existing and not existing.done():
        if asyncio.iscoroutine(coro):
            coro.close()
        return False

    task = create_background_task(coro)
    rule_ui_tasks[task_key] = task

    def _cleanup(done_task: asyncio.Task) -> None:
        current = rule_ui_tasks.get(task_key)
        if current is done_task:
            rule_ui_tasks.pop(task_key, None)

        try:
            done_task.result()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.exception("Фоновая UI-задача %s завершилась с ошибкой: %s", task_key, exc)

    task.add_done_callback(_cleanup)
    return True

@dataclass(slots=True)
class RuleCardCacheEntry:
    text: str
    keyboard: InlineKeyboardMarkup
    created_at_monotonic: float


RULE_CARD_CACHE_TTL_SEC = 15.0
rule_card_cache: dict[int, RuleCardCacheEntry] = {}
rule_card_build_locks: dict[int, asyncio.Lock] = {}
# Only in-flight renders need a generation marker; do not retain deleted IDs.
rule_card_render_tokens: dict[int, object] = {}

def invalidate_rule_card_cache(rule_id: int) -> None:
    rule_id = int(rule_id)
    rule_card_render_tokens.pop(rule_id, None)
    rule_card_cache.pop(rule_id, None)


def invalidate_rule_card_cache_many(rule_ids: list[int] | tuple[int, ...] | set[int]) -> None:
    for rule_id in rule_ids:
        invalidate_rule_card_cache(int(rule_id))


def _get_rule_card_build_lock(rule_id: int) -> asyncio.Lock:
    rule_id = int(rule_id)
    lock = rule_card_build_locks.get(rule_id)
    if lock is None:
        lock = asyncio.Lock()
        rule_card_build_locks[rule_id] = lock
    return lock


def _get_cached_rule_card(rule_id: int) -> RuleCardCacheEntry | None:
    entry = rule_card_cache.get(int(rule_id))
    if not entry:
        return None

    age = time.monotonic() - entry.created_at_monotonic
    if age > RULE_CARD_CACHE_TTL_SEC:
        rule_card_cache.pop(int(rule_id), None)
        return None

    return entry

def _cancel_dashboard_task(user_id: int) -> None:
    task = dashboard_tasks.pop(user_id, None)
    if task and not task.done():
        task.cancel()


async def _stop_dashboard_view(user_id: int) -> None:
    task = dashboard_tasks.get(user_id)
    _cancel_dashboard_task(user_id)
    if task and task is not asyncio.current_task():
        await asyncio.gather(task, return_exceptions=True)


def _start_dashboard_task(user_id: int, message: Message) -> None:
    _cancel_dashboard_task(user_id)
    task = create_background_task(dashboard_worker(user_id, message))
    task._dashboard_message_key = (message.chat.id, message.message_id)
    dashboard_tasks[user_id] = task


def _dashboard_running(user_id: int, message: Message) -> bool:
    task = dashboard_tasks.get(user_id)
    return bool(task and not task.done() and
                getattr(task, "_dashboard_message_key", None) == (message.chat.id, message.message_id))


class DashboardNavigationMiddleware:
    """Stop only a dashboard whose message is being repurposed."""
    async def __call__(self, handler, event, data):
        message = getattr(event, "message", None)
        actor = getattr(event, "from_user", None)
        if (actor and message and actor.id == settings.admin_id
                and getattr(event, "data", None) not in {"dashboard_refresh", "dashboard_resume"}
                and _dashboard_running(actor.id, message)):
            await _stop_dashboard_view(actor.id)
        return await handler(event, data)


async def run_db(callable_obj, *args, **kwargs):
    """
    Уводит sync DB/CPU работу из event loop в thread pool.
    """
    return await run_runtime_db(callable_obj, *args, **kwargs)


async def heartbeat_loop(role: str, repo: RepositoryProtocol):
    while True:
        try:
            await run_db(update_heartbeat, repo, role)
        except Exception as exc:
            logger.warning("HEARTBEAT | ошибка обновления роли %s: %s", role, exc)
        await asyncio.sleep(5)


def _fmt_health_status(status: str) -> str:
    return "🟢 работает" if status == "ok" else "🔴 не отвечает"


async def watchdog_loop(
    repo: RepositoryProtocol,
    *,
    startup_grace_seconds: float = 20.0,
):
    last_state: dict[str, str] = {}
    started_at = time.monotonic()

    while True:
        try:
            health = await run_db(get_system_health, repo)
            roles = health.get("roles") or {}
            in_startup_grace = (time.monotonic() - started_at) < startup_grace_seconds

            for role, state in roles.items():
                if state == "down" and last_state.get(role) != "down" and not in_startup_grace:
                    role_name = {"bot": "Бот", "scheduler": "Планировщик",
                                 "worker": "Обработчик публикаций"}.get(role, "Сервис")
                    await notify_admin_once(
                        f"role_{role}_down",
                        f"🚨 {role_name} не отвечает. Проверьте состояние системы.",
                        problem_type="runtime_role_down",
                    )

            last_state = dict(roles)
        except Exception as exc:
            logger.warning("WATCHDOG | ошибка проверки health: %s", exc)

        await asyncio.sleep(10)

async def build_rule_card_payload_cached(rule_id: int) -> tuple[str | None, InlineKeyboardMarkup | None, str]:
    cached = _get_cached_rule_card(rule_id)
    if cached:
        return cached.text, cached.keyboard, "cache_hit"

    lock = _get_rule_card_build_lock(rule_id)

    async with lock:
        cached = _get_cached_rule_card(rule_id)
        if cached:
            return cached.text, cached.keyboard, "cache_hit_after_wait"

        key = int(rule_id)
        token = object()
        rule_card_render_tokens[key] = token
        try:
            render = await _build_rule_card_render_async(rule_id)
            if not render:
                return None, None, "rule_not_found"

            entry = RuleCardCacheEntry(
                text=render["text"],
                keyboard=render["reply_markup"],
                created_at_monotonic=time.monotonic(),
            )
            if rule_card_render_tokens.get(key) is token:
                rule_card_cache[key] = entry
            return entry.text, entry.keyboard, "rebuilt"
        finally:
            rule_card_render_tokens.pop(key, None)

async def _show_rule_processing_screen(
    *,
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup=None,
    parse_mode: str | None = None,
    terminal: bool = True,
) -> None:
    try:
        if ui_policy:
            for attempt in range(3):
                result = await ui_policy.edit_text(
                    chat_id=chat_id, message_id=message_id, text=text,
                    reply_markup=reply_markup, parse_mode=parse_mode,
                )
                if result is None:
                    break
                if result.ok or result.reason in {"same_message_signature", "message_not_modified"}:
                    return
                if attempt == 2:
                    break
                if result.reason == "message_edit_throttled":
                    await asyncio.sleep(ui_policy.MESSAGE_EDIT_THROTTLE_SECONDS)
                elif terminal and result.reason in {"retry_after", "chat_retry_after_active"}:
                    await asyncio.sleep(max(0.0, ui_policy.chat_cooldown_left(chat_id)) + 0.05)
                else:
                    break
    except Exception as exc:
        logger.exception("Не удалось показать экран обработки chat_id=%s message_id=%s: %s", chat_id, message_id, exc)
    if not terminal:
        return
    # Only terminal screens may wait for a chat flood lock. The database
    # rescan owner is released before we wait for a terminal notification.
    sent = await send_message_safe(chat_id=chat_id, text=text,
                                   reply_markup=reply_markup, parse_mode=parse_mode)
    if sent is None and ui_policy:
        remaining = ui_policy.chat_cooldown_left(chat_id)
        if remaining > 0:
            await asyncio.sleep(remaining + 0.05)
            sent = await send_message_safe(chat_id=chat_id, text=text,
                                           reply_markup=reply_markup, parse_mode=parse_mode)
        if sent is None:
            logger.warning("RESCAN_STATUS_NOT_DELIVERED | chat_id=%s | message_id=%s", chat_id, message_id)


class _RescanReleaseFailed(RuntimeError):
    """The scan owner release could not be confirmed."""


async def _finish_rule_rescan_with_retry(rule_id: int, *, was_active: bool,
                                         owner_token: str, queue_rebuilt: bool) -> bool:
    # The repository UPDATE checks the exact owner token on every attempt.
    for attempt in range(2):
        try:
            restored = await rescan_db(run_db, db.finish_rule_rescan, rule_id, was_active=was_active,
                                       owner_token=owner_token, queue_rebuilt=queue_rebuilt)
            return bool(restored)
        except Exception as exc:
            if attempt:
                raise _RescanReleaseFailed("Не подтверждено снятие блокировки") from exc
            logger.warning("RESCAN_RELEASE_RETRY | rule_id=%s", rule_id, exc_info=True)
            await asyncio.sleep(1.0)


def _rescan_wait_keyboard(rule_id: int):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="⬅️ Назад к правилу", callback_data=f"rule_card:{rule_id}")
    ]])


async def _report_rescan_release_failure(*, rule_id: int, chat_id: int,
                                          message_id: int, scan_complete: bool) -> None:
    logger.exception("RESCAN_RELEASE_FAILED | rule_id=%s | rebuilt=%s", rule_id, scan_complete)
    invalidate_preview_cache(rule_id)
    invalidate_rule_card_cache(rule_id)
    status = "Очередь перестроена." if scan_complete else "Пересканирование прервано."
    await _show_rule_processing_screen(
        chat_id=chat_id, message_id=message_id,
        text=(f"⚠️ Правило #{rule_id}. {status}\n"
              "Не удалось подтвердить восстановление статуса правила. "
              "Продолжение проверит автоматическое восстановление; не запускайте повторно."),
        reply_markup=_rescan_wait_keyboard(rule_id),
    )


async def _scan_rule_source(rule, rule_id: int, owner_token: str):
    """Shared full-history scan; every parser write carries the durable fence."""
    writer = RescanSourceWriter(db, rule_id, owner_token)
    reader = RescanTelegramReader(telethon_client)
    if rule.source_thread_id is None:
        return await parse_channel_history(
            reader, writer, str(rule.source_id), clean_start=False,
            preserve_existing_deliveries=True, collect_seen_message_ids=True,
        )
    return await parse_group_history(
        reader, writer, str(rule.source_id), int(rule.source_thread_id),
        clean_start=False, preserve_existing_deliveries=True, collect_seen_message_ids=True,
    )


async def _verify_rescan_live_arrivals(rule_id: int, rule, watermark: int,
                                       observed: set[int]) -> set[int]:
    """Verify cached live candidates in bounded Telegram batches before committing."""
    candidates = sorted(await run_db(db.get_rule_rescan_live_message_ids, rule_id, watermark))
    missing: set[int] = set()
    if not candidates:
        return missing
    source = str(rule.source_id)
    entity = int(source) if source.lstrip("-").isdigit() else source
    reader = RescanTelegramReader(telethon_client)
    chat = await reader.get_entity(entity)
    for start in range(0, len(candidates), 100):
        batch = candidates[start:start + 100]
        messages = await reader.get_messages(chat, ids=batch)
        if len(messages) != len(batch):
            raise RuntimeError("Неполный ответ Telegram при сверке новых записей")
        for mid, message in zip(batch, messages):
            if message is None:
                observed.discard(mid)
                missing.add(mid)
            elif int(message.id) != mid:
                raise RuntimeError("Telegram вернул неожиданный ID при сверке")
            else:
                observed.add(mid)
    return missing


async def _write_rescan_audit(rule_id: int, admin_id: int, audit: dict) -> None:
    try:
        await rescan_db(run_db, db.log_rule_change, rule_id=rule_id, admin_id=admin_id, **audit)
    except Exception:
        logger.exception("RESCAN_AUDIT_FAILED | rule_id=%s", rule_id)


async def _report_rescan_unknown(*, rule_id: int, chat_id: int, message_id: int) -> None:
    logger.exception("RESCAN_COMMIT_UNKNOWN | rule_id=%s", rule_id)
    invalidate_preview_cache(rule_id)
    invalidate_rule_card_cache(rule_id)
    await _show_rule_processing_screen(
        chat_id=chat_id, message_id=message_id,
        text=(f"⚠️ Правило #{rule_id}. Результат перестройки очереди неизвестен.\n"
              "Правило остановлено. Автоматическое восстановление проверит результат; не запускайте повторно."),
        reply_markup=_rescan_wait_keyboard(rule_id),
    )


async def _complete_rescan_job(
    *, rule_id: int, rule, was_active: bool, chat_id: int, message_id: int,
    summary: str, fallback_text: str | None = None,
) -> None:
    """Post-commit actions cannot turn a completed rescan into a failed reset."""
    invalidate_preview_cache(rule_id)
    invalidate_rule_card_cache(rule_id)
    try:
        await ensure_rule_workers()
    except Exception:
        logger.exception("RESCAN_WORKERS_FAILED | rule_id=%s", rule_id)
    try:
        refreshed = await refresh_rule_card_by_ids(
            chat_id=chat_id, message_id=message_id, rule_id=rule_id,
            prefix_text=summary,
        )
        if refreshed in {"updated", "resent"}:
            return
    except Exception:
        logger.exception("RESCAN_CARD_REFRESH_FAILED | rule_id=%s", rule_id)
    await _show_rule_processing_screen(
        chat_id=chat_id, message_id=message_id, text=fallback_text or summary,
        reply_markup=build_rule_card_keyboard(
            rule_id, was_active, rule.schedule_mode or "interval", rule.mode or "repost",
        ),
    )


async def _run_rescan_rule_fresh_job(*, rule_id: int, chat_id: int, message_id: int, admin_id: int) -> None:
    await _run_rescan_rule_job(
        rule_id=rule_id, chat_id=chat_id, message_id=message_id, admin_id=admin_id, fresh=True,
    )


async def _run_rescan_rule_keep_job(*, rule_id: int, chat_id: int, message_id: int, admin_id: int) -> None:
    await _run_rescan_rule_job(
        rule_id=rule_id, chat_id=chat_id, message_id=message_id, admin_id=admin_id, fresh=False,
    )


def _rule_rescan_scope(rule) -> tuple:
    return (str(rule.source_id), rule.source_thread_id,
            str(rule.target_id), rule.target_thread_id, rule.mode)


async def _run_rescan_rule_job(
    *, rule_id: int, fresh: bool = False, admin_id: int = 0,
    chat_id: int = 0, message_id: int = 0, recovery: bool = False,
    recovery_phase: str | None = None,
) -> None:
    """Both UI modes and the recovery loop use the same durable operation."""
    owner_token = None
    operation = None
    scan_complete = False
    commit_pending = False
    parsed_count = rebuilt_count = 0
    try:
        rule = None
        if recovery:
            claim_kwargs = {"phase": recovery_phase} if recovery_phase else {}
            claimed = await rescan_db(run_db, db.claim_interrupted_rule_rescan, rule_id, **claim_kwargs)
            if claimed is None:
                return
            owner_token, operation = claimed
            fresh = operation["mode"] == "fresh"
            admin_id = int(operation["actor_id"])
            was_active = bool(operation["was_active"])
        else:
            rule = await run_db(db.get_rule, rule_id)
            if not rule:
                await _show_rule_processing_screen(
                    chat_id=chat_id, message_id=message_id,
                    text=f"❌ Правило #{rule_id} не найдено",
                )
                return
            was_active, owner_token = await rescan_db(
                run_db, db.begin_rule_rescan, rule_id, fresh=fresh,
                actor_id=admin_id, expected_scope=_rule_rescan_scope(rule),
            )
            operation = await run_db(db.get_rule_rescan_operation, rule_id, owner_token)
            if operation is None:
                raise RescanBlocked("Не найдена сохранённая операция пересканирования")

        if operation["phase"] == "rebuilt":
            # The previous transaction committed, but its response or
            # owner release was lost. Never create another publication cycle.
            scan_complete = True
            await _finish_rule_rescan_with_retry(
                rule_id, was_active=was_active, owner_token=owner_token, queue_rebuilt=True,
            )
            # Recovery audit is committed atomically with owner release.
            invalidate_preview_cache(rule_id)
            invalidate_rule_card_cache(rule_id)
            return
        if operation["phase"] != "scanning":
            raise RescanBlocked("Неизвестный этап пересканирования")

        if int(operation["attempt"]) > 3:
            # Claim has established that no rebuild transaction committed.
            # Do not leave a permanently failing scan in an infinite loop.
            await _finish_rule_rescan_with_retry(
                rule_id, was_active=False, owner_token=owner_token, queue_rebuilt=False,
            )
            # Exhausted recovery is audited by the release transaction.
            invalidate_preview_cache(rule_id)
            invalidate_rule_card_cache(rule_id)
            logger.error("RESCAN_RECOVERY_EXHAUSTED | rule_id=%s | rule_paused", rule_id)
            return

        async with maintain_rescan_lease(db, run_db, rule_id, owner_token):
            if rule is None:
                rule = await run_db(db.get_rule, rule_id)
            scope = tuple(operation["scope"])
            if rule is None or _rule_rescan_scope(rule) != scope:
                raise RescanBlocked("Настройки источника или получателя изменились")

            cancel_local_rule_delivery_jobs(rule_id)
            watermark = int(operation["watermark"])
            before_message_id = operation["before_message_id"]
            if not recovery:
                mode_text = "Начать заново" if fresh else "Сохранить позицию"
                await _show_rule_processing_screen(
                    chat_id=chat_id, message_id=message_id,
                    text=f"🔄 Пересканирование правила #{rule_id}\n\nРежим: {mode_text}\nЧитаем историю источника.",
                    reply_markup=_rescan_wait_keyboard(rule_id),
                    terminal=False,
                )
            parsed_count, seen_message_ids = await _scan_rule_source(rule, rule_id, owner_token)
            missing = await _verify_rescan_live_arrivals(rule_id, rule, watermark, seen_message_ids)

            commit_pending = True
            kwargs = dict(owner_token=owner_token, allowed_message_ids=seen_message_ids,
                          include_newer_than_message_id=watermark, checked_missing_message_ids=missing,
                          expected_scope=scope)
            if fresh:
                archived, old_count, rebuilt_count = await rescan_db(
                    run_db, db.restart_rule_queue, rule_id, **kwargs,
                )
                audit = {
                    "event_type": "rule_rescanned_fresh", "old_value": None,
                    "new_value": {"next_run_at": utc_now_iso()},
                    "extra": {"mode": "fresh", "rebuilt_count": rebuilt_count,
                              "archived_attempts": archived, "replayed_deliveries": old_count},
                }
            else:
                rebuilt_count, removed_stale, removed_before, quarantined = await rescan_db(
                    run_db, db.rebuild_rule_keep_position, rule_id,
                    before_message_id=before_message_id, **kwargs,
                )
                old_next_run_at = operation["old_next_run_at"]
                audit = {
                    "event_type": "rule_rescanned_keep_position",
                    "old_value": {"preserved_sent_history": True,
                                  "saved_first_pending_message_id": before_message_id,
                                  "old_next_run_at": old_next_run_at},
                    "new_value": None,
                    "extra": {"mode": "keep_position", "rebuilt_count": rebuilt_count,
                              "preserved_sent_history": True, "excluded_before": removed_before,
                              "removed_stale": removed_stale, "quarantined": quarantined,
                              "source_id": str(rule.source_id), "source_thread_id": rule.source_thread_id},
                }
            scan_complete = True
            commit_pending = False
            audit["extra"].update(parsed_count=parsed_count, seen_message_count=len(seen_message_ids),
                                  recovered=recovery)
            await _write_rescan_audit(rule_id, admin_id, audit)
        was_active = await _finish_rule_rescan_with_retry(
            rule_id, was_active=was_active, owner_token=owner_token, queue_rebuilt=True,
        )
    except _RescanReleaseFailed:
        if not recovery:
            await _report_rescan_release_failure(rule_id=rule_id, chat_id=chat_id,
                                                 message_id=message_id, scan_complete=scan_complete)
        else:
            logger.exception("RESCAN_RECOVERY_RELEASE_FAILED | rule_id=%s", rule_id)
        return
    except Exception as exc:
        # A cancelled task is deliberately not caught. A lost transaction
        # response, owner, or transient parser failure is resolved by a fresh
        # DB claim after the lease expires, not by clearing a possibly live lock.
        if isinstance(exc, RescanBlocked):
            commit_pending = False  # Deterministic transaction rejection, not a lost commit.
            logger.warning("RESCAN_BLOCKED | rule_id=%s | reason=%s", rule_id, exc)
        else:
            logger.exception("RESCAN_FAILED | rule_id=%s | automatic_recovery=%s",
                             rule_id, owner_token is not None)
        invalidate_preview_cache(rule_id)
        invalidate_rule_card_cache(rule_id)
        if recovery:
            return
        if commit_pending:
            await _report_rescan_unknown(rule_id=rule_id, chat_id=chat_id, message_id=message_id)
        elif owner_token is not None:
            await _show_rule_processing_screen(
                chat_id=chat_id, message_id=message_id,
                text=f"⚠️ Пересканирование правила #{rule_id} прервано.\n\n"
                     "Правило остановлено до автоматического восстановления."
                     + (f"\nПричина: {str(exc)[:300]}" if isinstance(exc, RescanBlocked) else ""),
                reply_markup=_rescan_wait_keyboard(rule_id),
            )
        else:
            await _show_rule_processing_screen(
                chat_id=chat_id, message_id=message_id,
                text=f"❌ Не удалось запустить пересканирование правила #{rule_id}.\n\n"
                     "Возможно, операция уже выполняется. Проверьте карточку правила.",
                reply_markup=build_rescan_rule_keyboard(rule_id),
            )
        return

    if recovery:
        # The original message may now show an unrelated screen. Never edit it
        # after restart; refresh the existing card cache and audit instead.
        invalidate_preview_cache(rule_id)
        invalidate_rule_card_cache(rule_id)
        logger.info("RESCAN_RECOVERY_COMPLETE | rule_id=%s", rule_id)
        return
    summary = (
        f"✅ Правило #{rule_id}: очередь начата заново.\nНовых сообщений источника: {parsed_count}"
        if fresh else
        f"✅ Правило #{rule_id} пересканировано с сохранением позиции.\n"
        f"Новых записей источника: {parsed_count}\nГотовых записей в новой очереди: {rebuilt_count}"
    )
    await _complete_rescan_job(
        rule_id=rule_id, rule=rule, was_active=was_active,
        chat_id=chat_id, message_id=message_id, summary=summary,
        fallback_text=summary + f"\nЗаписей в новой очереди: {rebuilt_count}" if fresh else None,
    )


async def _rescan_recovery_loop(stop_event: asyncio.Event) -> None:
    """Release committed queues independently of the single history reader."""
    global rescan_recovery_job
    try:
        while not stop_event.is_set() and runtime_ownership.can_poll:
            try:
                # A rebuilt operation only needs a DB claim/release. Never
                # let a long Telegram history read hold these rules paused.
                for rule_id in await run_db(db.list_expired_rule_rescans, phase="rebuilt"):
                    if stop_event.is_set() or not runtime_ownership.can_poll:
                        return
                    await _run_rescan_rule_job(rule_id=rule_id, recovery=True, recovery_phase="rebuilt")
                if stop_event.is_set() or not runtime_ownership.can_poll:
                    return
                if rescan_recovery_job is not None and rescan_recovery_job.done():
                    await asyncio.gather(rescan_recovery_job, return_exceptions=True)
                    rescan_recovery_job = None
                if rescan_recovery_job is None:
                    pending = await run_db(db.list_expired_rule_rescans, phase="scanning", limit=1)
                    if pending and not stop_event.is_set() and runtime_ownership.can_poll:
                        rescan_recovery_job = create_background_task(
                            _run_rescan_rule_job(rule_id=pending[0], recovery=True, recovery_phase="scanning"),
                            name=f"rescan-recover:{pending[0]}",
                        )
            except Exception:
                logger.exception("RESCAN_RECOVERY_LOOP_FAILED")
            # DB-clock lease expiry requires periodic inspection.
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=15)
            except TimeoutError:
                pass
    finally:
        if rescan_recovery_job is not None:
            if not rescan_recovery_job.done() and not rescan_recovery_job.cancelling():
                rescan_recovery_job.cancel()
            await asyncio.gather(rescan_recovery_job, return_exceptions=True)
            rescan_recovery_job = None


def _start_rescan_recovery_runtime() -> None:
    global rescan_recovery_task, rescan_recovery_stop
    if runtime_ownership.can_poll and (rescan_recovery_task is None or rescan_recovery_task.done()):
        rescan_recovery_stop = asyncio.Event()
        rescan_recovery_task = create_background_task(
            _rescan_recovery_loop(rescan_recovery_stop), name="rescan-recovery",
        )


@dataclass(slots=True)
class ChannelChoice:
    channel_id: str
    thread_id: int | None
    title: str


async def is_admin(message: Message) -> bool:
    if message.from_user and message.from_user.id == settings.admin_id:
        return True

    await reply_message_safe(message, "⛔ Нет прав")
    return False


async def is_admin_callback(callback: CallbackQuery) -> bool:
    if callback.from_user and callback.from_user.id == settings.admin_id:
        return True

    await answer_callback_safe(callback, "⛔ Нет прав", show_alert=True)
    return False


def _resolve_language(user_id: int | None) -> str:
    if user_id is None:
        return "ru"
    return get_user_language(int(user_id), db)


def _is_admin_user(user_id: int | None) -> bool:
    return access_control.is_admin_user(user_id)

def is_admin_user(user_id: int | None) -> bool:
    return access_control.is_admin_user(user_id)


def is_non_admin_user(user_id: int | None) -> bool:
    return not is_admin_user(user_id)


async def answer_user_inline_message(
    message: Message,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
    parse_mode: str | None = None,
) -> Message | None:
    user_id = message.from_user.id if message.from_user else None
    if is_non_admin_user(user_id):
        await send_message_safe(chat_id=message.chat.id, text=" ", reply_markup=ReplyKeyboardRemove())
        logger.info("inline ui cleanup для user_id=%s", user_id)
    return await send_message_safe(chat_id=message.chat.id, text=text, parse_mode=parse_mode, reply_markup=reply_markup)


def _cancel_reply_markup_for_user(user_id: int | None):
    if is_admin_user(user_id):
        return get_cancel_keyboard()
    return ReplyKeyboardRemove()


def get_current_tenant_for_user(user_id: int) -> int:
    return access_control.get_current_tenant_for_user(user_id, tenant_service)


def ensure_user_tenant(user_id: int) -> int:
    return access_control.ensure_user_tenant(user_id, tenant_service)


def is_rule_owned_by_user(rule_id: int, user_id: int) -> bool:
    return access_control.is_rule_owned_by_user(rule_id, user_id, db, tenant_service)


async def ensure_rule_callback_access(callback: CallbackQuery, rule_id: int) -> bool:
    user_id = callback.from_user.id if callback.from_user else 0
    if _is_admin_user(user_id):
        return True
    owned = await run_db(is_rule_owned_by_user, rule_id, user_id)
    if owned:
        return True
    logger.warning("попытка доступа к чужому правилу user_id=%s rule_id=%s", user_id, rule_id)
    await answer_callback_safe(callback, "⛔ Нет доступа к этому правилу", show_alert=True)
    return False


def is_channel_owned_by_user(
    channel_id: str,
    thread_id: int | None,
    channel_type: str,
    user_id: int,
) -> bool:
    return access_control.is_channel_owned_by_user(
        channel_id,
        thread_id,
        channel_type,
        user_id,
        db,
        tenant_service,
    )


async def build_user_main_payload(user_id: int) -> dict[str, Any]:
    tenant = await run_db(tenant_service.ensure_tenant_exists, int(user_id))
    tenant_id = int(tenant.get("id") or 1)
    subscription = await run_db(subscription_service.get_active_subscription, tenant_id) or _get_plan_info("FREE", "ru")
    usage_today = await run_db(usage_service.get_today_usage, tenant_id)
    rules_count = await run_db(db.count_rules_for_tenant, tenant_id) if hasattr(db, "count_rules_for_tenant") else 0
    return {
        "tenant_id": tenant_id,
        "subscription": subscription,
        "usage_today": usage_today,
        "rules_count": int(rules_count or 0),
        "timezone_label": "Europe/Moscow · UTC+3",
    }


def _public_user_menu_text(payload: dict[str, Any]) -> str:
    return user_ui.build_user_main_text(
        subscription=payload.get("subscription"),
        usage_today=payload.get("usage_today"),
        rules_count=int(payload.get("rules_count") or 0),
        timezone_label=str(payload.get("timezone_label") or "Europe/Moscow · UTC+3"),
    )


def _public_user_menu_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_main_keyboard()


def _public_user_back_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_back_keyboard()


async def _show_public_user_menu_message(message: Message) -> None:
    user_id = message.from_user.id if message.from_user else 0
    payload = await build_user_main_payload(user_id)
    await reply_message_safe(message, _public_user_menu_text(payload), reply_markup=_public_user_menu_keyboard())


def _build_public_account_text(
    *,
    user_id: int,
    tenant_id: int,
    subscription: dict[str, Any] | None,
    usage_today: dict[str, Any] | None,
    rules_count: int,
) -> str:
    return user_ui.build_user_account_text(
        user_id=user_id,
        tenant_id=tenant_id,
        subscription=subscription,
        usage_today=usage_today,
        rules_count=rules_count,
    )


def _public_account_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_account_keyboard()


def _build_public_usage_text(
    *,
    subscription: dict[str, Any] | None,
    usage_today: dict[str, Any] | None,
    rules_count: int,
) -> str:
    return user_ui.build_user_usage_text(subscription, usage_today, rules_count)


def _public_usage_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_usage_keyboard()


def _recovery_has_items(summary: dict[str, Any] | None) -> bool:
    payload = summary or {}
    return bool(
        int(payload.get("pending_deliveries_count") or 0) > 0
        or int(payload.get("failed_limit_jobs_count") or 0) > 0
        or int(payload.get("failed_limit_video_jobs_count") or 0) > 0
        or len(payload.get("last_blocked_events") or []) > 0
    )


def _is_subscription_blocked_status(status: str | None) -> bool:
    return str(status or "").strip().lower() in {"expired", "canceled"}


def _write_billing_event(
    tenant_id: int,
    event_type: str,
    *,
    action: str,
    reason: str | None = None,
    plan_name: str | None = None,
    usage_today: dict[str, Any] | None = None,
) -> None:
    if not hasattr(db, "create_billing_event"):
        return
    metadata: dict[str, Any] = {
        "tenant_id": int(tenant_id),
        "action": str(action),
    }
    if plan_name:
        metadata["plan_name"] = str(plan_name)
    if reason:
        metadata["reason"] = str(reason)
    if usage_today is not None:
        metadata["usage_snapshot"] = {
            "jobs_count": int((usage_today or {}).get("jobs_count") or 0),
            "video_count": int((usage_today or {}).get("video_count") or 0),
        }
    db.create_billing_event(
        int(tenant_id),
        str(event_type),
        event_source="ui_enforcement",
        metadata=metadata,
    )


def _user_sources_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_sources_keyboard()


def _user_targets_keyboard() -> InlineKeyboardMarkup:
    return user_ui.build_user_targets_keyboard()


def _user_channel_add_type_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📤 Источник", callback_data="user_channel_add_type:source")],
            [InlineKeyboardButton(text="📥 Получатель", callback_data="user_channel_add_type:target")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="user_channels")],
        ]
    )


def _user_channel_add_entity_keyboard(channel_type: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📢 Канал", callback_data=f"user_channel_add_entity:{channel_type}:channel")],
            [InlineKeyboardButton(text="💬 Группа с темой", callback_data=f"user_channel_add_entity:{channel_type}:forum_topic")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="user_channels_add")],
        ]
    )


def _user_channel_add_text_input_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Отмена", callback_data="user_cancel")]]
    )


def _build_public_plans_text(current_subscription: dict[str, Any] | None = None) -> str:
    plans = [item for item in _default_plan_catalog("ru") if str(item.get("name")).upper() != "OWNER"]
    return user_ui.build_user_plans_text(plans, current_subscription=current_subscription)


def _public_plans_keyboard(current_plan_name: str | None = None) -> InlineKeyboardMarkup:
    return user_ui.build_user_plans_keyboard(current_plan_name)


def _public_invoice_keyboard(invoice_id: int) -> InlineKeyboardMarkup:
    return user_ui.build_user_invoice_keyboard(invoice_id)


def _invoice_plan_name(invoice: dict[str, Any], items: list[dict[str, Any]]) -> str:
    for item in items:
        meta = item.get("metadata_json") or {}
        if isinstance(meta, dict) and meta.get("plan_name"):
            return str(meta.get("plan_name")).upper()
    for key in ("plan_name", "selected_plan"):
        if invoice.get(key):
            return str(invoice.get(key)).upper()
    return "UNKNOWN"


def _build_user_invoice_payload(invoice: dict[str, Any]) -> dict[str, Any]:
    invoice_id = int(invoice.get("id") or 0)
    items = db.list_invoice_items(invoice_id) if hasattr(db, "list_invoice_items") else []
    return {"invoice": invoice, "items": items}


def _get_user_invoices_payload(tenant_id: int, limit: int = 10) -> list[dict[str, Any]]:
    if not hasattr(db, "list_invoices_for_tenant"):
        last_invoice = db.get_last_invoice(int(tenant_id)) if hasattr(db, "get_last_invoice") else None
        invoices = [last_invoice] if last_invoice else []
    else:
        invoices = db.list_invoices_for_tenant(int(tenant_id), limit=int(limit))
    payload: list[dict[str, Any]] = []
    for invoice in invoices:
        item_rows = db.list_invoice_items(int(invoice.get("id") or 0)) if hasattr(db, "list_invoice_items") else []
        payload.append({**invoice, "items": item_rows})
    return payload


def _default_plan_catalog(lang: str) -> list[dict[str, Any]]:
    return [
        {
            "name": "FREE",
            "description": "Для теста и маленьких каналов" if lang == "ru" else "For testing and small channels",
            "max_rules": 3,
            "max_video_per_day": 5,
            "max_jobs_per_day": 100,
            "price": 0,
        },
        {
            "name": "BASIC",
            "description": "Для стабильной автопубликации" if lang == "ru" else "For stable autopublishing",
            "max_rules": 15,
            "max_video_per_day": 30,
            "max_jobs_per_day": 1000,
            "price": 9,
        },
        {
            "name": "PRO",
            "description": "Для больших каналов и видео" if lang == "ru" else "For large channels and video workflows",
            "max_rules": 50,
            "max_video_per_day": 100,
            "max_jobs_per_day": 5000,
            "price": 29,
        },
    ]


def _get_plan_info(plan_name: str, lang: str) -> dict[str, Any]:
    normalized = str(plan_name or "FREE").upper()
    for item in _default_plan_catalog(lang):
        if item["name"] == normalized:
            return item
    return _default_plan_catalog(lang)[0]


MANUAL_PAYMENT_PROVIDERS = {"manual_bank_card", "card_provider", "sbp_provider", "crypto_manual"}
MANUAL_PAYMENT_ACTIVE_STATUSES = {"created", "pending", "waiting_confirmation"}
RECEIPT_ALLOWED_MIME_TYPES = {"application/pdf", "image/jpeg", "image/png", "image/webp"}
RECEIPT_ALLOWED_EXTENSIONS = {".pdf", ".jpg", ".jpeg", ".png", ".webp"}


async def find_active_manual_payment_intent_for_invoice(invoice_id: int) -> dict[str, Any] | None:
    if hasattr(db, "get_active_manual_payment_intent_for_invoice"):
        return await run_db(db.get_active_manual_payment_intent_for_invoice, int(invoice_id))
    intent = await run_db(db.get_payment_intent_by_invoice, int(invoice_id)) if hasattr(db, "get_payment_intent_by_invoice") else None
    if not intent:
        return None
    if str(intent.get("provider") or "") not in MANUAL_PAYMENT_PROVIDERS:
        return None
    if str(intent.get("status") or "") not in MANUAL_PAYMENT_ACTIVE_STATUSES:
        return None
    return intent


def _receipt_extension(file_name: str) -> str:
    normalized = str(file_name or "").strip().lower()
    if "." not in normalized:
        return ""
    return "." + normalized.rsplit(".", 1)[1]


def _is_supported_receipt_document(document: Any) -> bool:
    mime_type = str(getattr(document, "mime_type", "") or "").lower()
    file_name = str(getattr(document, "file_name", "") or "")
    extension = _receipt_extension(file_name)
    if mime_type in RECEIPT_ALLOWED_MIME_TYPES:
        return True
    if extension in RECEIPT_ALLOWED_EXTENSIONS:
        return True
    return False


async def _find_latest_payment_intent_for_invoice(invoice_id: int, tenant_id: int) -> dict[str, Any] | None:
    latest_intent: dict[str, Any] | None = None
    latest_receipt_intent: dict[str, Any] | None = None
    if hasattr(db, "get_payment_intent_by_invoice"):
        latest_intent = await run_db(db.get_payment_intent_by_invoice, int(invoice_id))
    if hasattr(db, "list_payment_intents_for_tenant"):
        intents = await run_db(db.list_payment_intents_for_tenant, int(tenant_id), 50)
        for intent in intents:
            if int(intent.get("invoice_id") or 0) != int(invoice_id):
                continue
            if latest_intent is None:
                latest_intent = intent
            if str(intent.get("provider") or "") not in MANUAL_PAYMENT_PROVIDERS:
                continue
            payload = intent.get("confirmation_payload_json") if isinstance(intent.get("confirmation_payload_json"), dict) else {}
            if not bool(payload.get("receipt_uploaded")):
                continue
            latest_receipt_intent = intent
            break
    return latest_receipt_intent or latest_intent


def _build_invoice_for_plan_sync(tenant_id: int, plan_name: str) -> dict[str, Any] | None:
    sub = subscription_service.get_active_subscription(int(tenant_id))
    if not sub:
        return None
    sub = billing_service.ensure_billing_period(sub)
    plan = _get_plan_info(plan_name, "ru")
    invoice_id = invoice_service.create_draft_invoice(
        int(tenant_id),
        int(sub.get("id") or 0),
        str(sub.get("current_period_start")),
        str(sub.get("current_period_end")),
        currency="USD",
    )
    if not invoice_id:
        return None
    flow_item = product_ui.build_upgrade_invoice_flow(plan_name=plan_name, price=float(plan.get("price") or 0))
    invoice_service.add_invoice_item(
        int(invoice_id),
        item_type=str(flow_item["item_type"]),
        description=str(flow_item["description"]),
        quantity=int(flow_item["quantity"]),
        unit_price=float(flow_item["unit_price"]),
        metadata={"plan_name": str(plan_name).upper()},
    )
    invoice_service.finalize_invoice(int(invoice_id))
    invoice = db.get_invoice(int(invoice_id)) if hasattr(db, "get_invoice") else None
    items = db.list_invoice_items(int(invoice_id)) if hasattr(db, "list_invoice_items") else []
    return {"invoice": invoice, "items": items}


def interval_to_text(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds}с"
    if seconds < 3600:
        return f"{seconds // 60}м"
    if seconds % 3600 == 0:
        return f"{seconds // 3600}ч"
    return f"{seconds}s"


def build_user_rules_keyboard(rules, page: int = 0) -> InlineKeyboardMarkup:
    return build_user_rules_keyboard_view(
        rules, page=page, rules_page_size=RULES_PAGE_SIZE,
        compact_rule_text=compact_rule_text,
    )


def _with_recovery_button(keyboard: InlineKeyboardMarkup, *, enabled: bool) -> InlineKeyboardMarkup:
    rows = [list(row) for row in keyboard.inline_keyboard]
    if enabled:
        rows.insert(0, [InlineKeyboardButton(text="🔄 Восстановить работу", callback_data="user_recovery")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _filter_user_rule_card_keyboard(keyboard: InlineKeyboardMarkup, rule_id: int) -> InlineKeyboardMarkup:
    callback_map = {
        f"rule_refresh:{rule_id}": f"user_rule_refresh:{rule_id}",
        f"enable_rule:{rule_id}": f"user_rule_toggle:{rule_id}",
        f"disable_rule:{rule_id}": f"user_rule_toggle:{rule_id}",
        f"change_interval:{rule_id}": f"user_rule_interval:{rule_id}",
        f"change_fixed_times:{rule_id}": f"user_rule_fixed_times:{rule_id}",
        f"set_interval_mode:{rule_id}": f"user_rule_schedule_mode:{rule_id}:interval",
        f"change_next_run:{rule_id}": f"user_rule_time:{rule_id}",
        f"toggle_rule_mode:{rule_id}": f"user_rule_switch_mode:{rule_id}:video",
        f"video_intro_menu:{rule_id}": f"user_rule_intros:{rule_id}",
        f"video_caption_menu:{rule_id}": f"user_rule_caption:{rule_id}",
        f"repost_caption_menu:{rule_id}": f"user_rule_repost_caption:{rule_id}",
        f"trigger_now:{rule_id}": f"user_rule_send_now:{rule_id}",
        f"delete_rule:{rule_id}": f"user_rule_delete:{rule_id}",
        f"rule_extra_menu:{rule_id}": f"user_rule_extra:{rule_id}",
    }
    filtered_rows: list[list[InlineKeyboardButton]] = []
    for row in keyboard.inline_keyboard:
        filtered_row: list[InlineKeyboardButton] = []
        for button in row:
            callback_data = button.callback_data or ""
            mapped = callback_map.get(callback_data)
            if mapped:
                filtered_row.append(rule_ui_button(
                    button.text, mapped,
                    style=getattr(button, "style", None) or "primary",
                ))
        if filtered_row:
            filtered_rows.append(filtered_row)

    filtered_rows.append(
        [
            rule_ui_button("⬅️ К правилам", f"rf:back:{rule_id}", style="primary"),
            rule_ui_button("🏠 Главное меню", "user_main", style="primary"),
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=filtered_rows)


def build_user_rule_extra_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    base = build_rule_extra_keyboard(rule_id)
    callback_map = {
        f"caption_mode_menu:{rule_id}": f"user_rule_caption_mode:{rule_id}",
        f"trigger_now:{rule_id}": f"user_rule_send_now:{rule_id}",
        f"start_from_number:{rule_id}": f"user_rule_start_from:{rule_id}",
        f"rescan_rule_menu:{rule_id}": f"user_rule_rescan:{rule_id}",
        f"rollback:{rule_id}": f"user_rule_rollback:{rule_id}",
        f"rule_logs:{rule_id}": f"user_rule_logs:{rule_id}",
        f"delete_rule:{rule_id}": f"user_rule_delete:{rule_id}",
        f"rule_card:{rule_id}": f"user_rule_open:{rule_id}",
    }
    filtered_rows: list[list[InlineKeyboardButton]] = []
    for row in base.inline_keyboard:
        filtered_row: list[InlineKeyboardButton] = []
        for button in row:
            callback_data = button.callback_data or ""
            if callback_data == f"toggle_rule_mode:{rule_id}":
                target_mode = "repost" if "Репост" in (button.text or "") else "video"
                mapped = f"user_rule_switch_mode:{rule_id}:{target_mode}"
            else:
                mapped = callback_map.get(callback_data)
            if mapped:
                filtered_row.append(InlineKeyboardButton(text=button.text, callback_data=mapped))
        if filtered_row:
            filtered_rows.append(filtered_row)
    filtered_rows.append([InlineKeyboardButton(text="⬅️ Назад к правилу", callback_data=f"user_rule_open:{rule_id}")])
    return InlineKeyboardMarkup(inline_keyboard=filtered_rows)


async def build_user_rule_card_payload(rule_id: int) -> tuple[str | None, InlineKeyboardMarkup | None]:
    text, keyboard, _cache_status = await build_rule_card_payload_cached(rule_id)
    if not text or not keyboard:
        return None, None
    return text, _filter_user_rule_card_keyboard(keyboard, rule_id)


async def refresh_rule_card_for_actor(
    callback: CallbackQuery,
    rule_id: int,
    *,
    prefix_text: str | None = None,
    force: bool = False,
) -> str:
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        return await refresh_rule_card_message(callback, rule_id, prefix_text=prefix_text, force=force)
    if force:
        invalidate_rule_card_cache(rule_id)
    text, keyboard = await build_user_rule_card_payload(rule_id)
    if not text or not keyboard:
        return "failed"
    if prefix_text:
        text = f"{prefix_text}\n\n{text}"
    result = await edit_message_text_safe_result(
        message=callback.message,
        text=text,
        parse_mode="HTML",
        reply_markup=keyboard,
    )
    status = edit_result_status(result)
    return status if status in {"updated", "not_modified"} else "failed"


def rule_label(row) -> str:
    src = row["source_title"] or row["source_id"]
    tgt = row["target_title"] or row["target_id"]
    if row["source_thread_id"]:
        src = f"{src} (тема {row['source_thread_id']})"
    if row["target_thread_id"]:
        tgt = f"{tgt} (тема {row['target_thread_id']})"
    state = "▶️" if row["is_active"] else "⏸"
    return f"{state} #{row['id']} {src} → {tgt} [{interval_to_text(int(row['interval']))}]"

def video_caption_delivery_mode_to_text(mode: str | None) -> str:
    normalized = (mode or "copy_first").strip().lower()
    return "💎 Премиум" if normalized == "builder_first" else "⚡ Обычный"

def build_repost_caption_menu_text(rule_id: int) -> str:
    rule = db.get_rule(rule_id)
    if not rule:
        return "❌ Правило не найдено"
    has_caption = bool(str(getattr(rule, "repost_caption", None) or "").strip())
    enabled = bool(getattr(rule, "repost_caption_enabled", False)) and has_caption
    caption_status = "✅ Задана" if has_caption else "— Не задана"
    status = "🟢 ON · своя подпись" if enabled else "⚪ OFF · оригинальный текст"
    mode = video_caption_delivery_mode_to_text(
        getattr(rule, "repost_caption_delivery_mode", "copy_first")
    )
    return (
        "✍️ <b>Подпись репостов</b>\n\n"
        f"📝 <b>Текущая подпись:</b> {caption_status}\n"
        f"📌 <b>Статус:</b> {status}\n"
        f"🎛 <b>Оформление:</b> {mode}\n\n"
        "Если подпись включена, она заменяет оригинальный текст поста.\n"
        "При выключении или очистке автоматически возвращается оригинал."
    )


def build_repost_caption_menu_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    rule = db.get_rule(rule_id)
    has_caption = bool(str(getattr(rule, "repost_caption", None) or "").strip())
    enabled = has_caption and bool(getattr(rule, "repost_caption_enabled", False))
    rows = [
        [InlineKeyboardButton(text="✏️ Изменить", callback_data=f"repost_caption_edit:{rule_id}")],
        [InlineKeyboardButton(text="🎛 Режим подписи", callback_data=f"repost_caption_mode_menu:{rule_id}")],
    ]
    if has_caption:
        rows.append([InlineKeyboardButton(
            text="⏸ Выключить" if enabled else "▶️ Включить",
            callback_data=f"repost_caption_toggle:{rule_id}",
        )])
    rows.extend([
        [InlineKeyboardButton(text="🗑 Очистить", callback_data=f"repost_caption_clear:{rule_id}")],
        [InlineKeyboardButton(text="⬅️ Назад к правилу", callback_data=f"rule_card:{rule_id}")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_repost_caption_mode_menu_text(rule_id: int) -> str:
    rule = db.get_rule(rule_id)
    if not rule:
        return "❌ Правило не найдено"
    mode = video_caption_delivery_mode_to_text(
        getattr(rule, "repost_caption_delivery_mode", "copy_first")
    )
    return (
        "🎛 <b>Режим подписи репоста</b>\n\n"
        "⚡ <b>Обычный</b> — текст и обычные смайлики.\n"
        "💎 <b>Премиум</b> — жирный текст, ссылки и premium emoji.\n\n"
        f"Текущий режим: {mode}"
    )


def build_repost_caption_mode_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⚡ Обычный", callback_data=f"set_repost_caption_mode_copy_first:{rule_id}")],
        [InlineKeyboardButton(text="💎 Премиум", callback_data=f"set_repost_caption_mode_builder_first:{rule_id}")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data=f"repost_caption_menu:{rule_id}")],
    ])


def build_video_caption_menu_text(rule_id: int) -> str:
    rule = db.get_rule(rule_id)
    if not rule:
        return "❌ Правило не найдено"

    current_caption = (getattr(rule, "video_caption", None) or "").strip()
    current_mode = video_caption_delivery_mode_to_text(
        getattr(rule, "video_caption_delivery_mode", "copy_first")
    )

    if current_caption:
        caption_state = "— задана"
    else:
        caption_state = "— не задана"

    return (
        "📝 <b>Подпись видео</b>\n\n"
        f"Текущая подпись:\n"
        f"{caption_state}\n\n"
        f"Текущий режим:\n"
        f"{current_mode}\n\n"
        "Выберите действие:"
    )

def build_video_caption_menu_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✏️ Изменить",
                    callback_data=f"video_caption_edit:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🎛 Режим подписи",
                    callback_data=f"video_caption_mode_menu:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🔍 Проверить Premium-эмодзи",
                    callback_data=f"video_caption_validate:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🗑 Очистить",
                    callback_data=f"video_caption_clear:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Назад к правилу",
                    callback_data=f"rule_card:{rule_id}",
                )
            ],
        ]
    )

def compact_rule_text(rule) -> str:
    src = rule.source_title or rule.source_id
    tgt = rule.target_title or rule.target_id
    if rule.source_thread_id:
        src = f"{src} ({rule.source_thread_id})"
    if rule.target_thread_id:
        tgt = f"{tgt} ({rule.target_thread_id})"
    base = f"{src} → {tgt}"
    return (base[:57] + "...") if len(base) > 60 else base


def parse_next_run_user_time(text: str) -> str | None:
    text = text.strip()

    try:
        hour, minute = map(int, text.split(":"))
    except Exception:
        return None

    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None

    now_local = datetime.now(USER_TZ)
    target_local = now_local.replace(hour=hour, minute=minute, second=0, microsecond=0)

    if target_local <= now_local:
        target_local = target_local + timedelta(days=1)

    target_utc = target_local.astimezone(timezone.utc)
    return target_utc.isoformat()

def detect_message_media_kind_for_storage(message: Message) -> str:
    if message.video:
        return "video"

    if message.photo:
        return "image"

    if message.animation:
        return "video"

    if message.document:
        mime = (message.document.mime_type or "").lower()
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("image/"):
            return "image"
        return "document"

    if message.audio:
        return "audio"

    return "text"

def normalize_fixed_times(times: list[str]) -> list[str]:
    normalized = []

    for raw in times:
        value = raw.strip()
        if not value:
            continue

        parts = value.split(":")
        if len(parts) != 2:
            continue

        try:
            hour = int(parts[0])
            minute = int(parts[1])
        except Exception:
            continue

        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            continue

        normalized.append(f"{hour:02d}:{minute:02d}")

    return sorted(set(normalized))

def build_video_caption_mode_menu_text(rule_id: int) -> str:
    rule = db.get_rule(rule_id)
    if not rule:
        return "❌ Правило не найдено"

    current_mode = video_caption_delivery_mode_to_text(
        getattr(rule, "video_caption_delivery_mode", "copy_first")
    )

    return (
        "🎛 <b>Режим подписи</b>\n\n"
        "Выберите, как сохранить оформление подписи под видео.\n\n"
        "⚡ <b>Обычный</b>\n"
        "Простая подпись: текст и обычные смайлики. Premium-оформление не сохраняется.\n\n"
        "💎 <b>Премиум</b>\n"
        "Сохраняется оригинальное оформление: жирный текст, ссылки, premium emoji и другие элементы форматирования.\n\n"
        f"Текущий режим: {current_mode}"
    )

def _rich_live_status_enabled() -> bool:
    return os.getenv("VIMI_RICH_LIVE_STATUS", "1").strip().lower() not in {"0", "false", "off", "no"}


async def _read_dashboard_snapshot():
    global live_status_snapshot_cache
    # Opening, refreshing and pagination share one cache and one DB reader.
    async with live_status_snapshot_lock:
        snapshot = await run_db(
            live_status_repo.read_live_status, db, previous=live_status_snapshot_cache,
            max_rules=live_status_repo.DASHBOARD_SCAN_BATCH,
        )
        live_status_snapshot_cache = snapshot
        return snapshot


async def _dashboard_view(running: bool, *, automatic: bool = False):
    try:
        snapshot = await _read_dashboard_snapshot()
        return live_status_ui.home_view(
            snapshot, running=running,
            forwarding_active=posting_active if runtime_ownership.can_control_forwarding else None,
        )
    except Exception:
        logger.exception("LIVE_STATUS_SNAPSHOT_FAILED")
        view = live_status_ui.View()
        view.line("📊 <b>ЖИВОЙ СТАТУС</b>")
        view.line("⚠️ Не удалось получить актуальные данные. Попробуйте обновить экран.")
        view.buttons(("🔄 Обновить", "dashboard_refresh", "primary"),
                     ("⏸ Пауза" if running else "▶️ Возобновить",
                      "dashboard_stop" if running else "dashboard_resume", None), footer=True)
        view.buttons(("⬅️ Назад", "dashboard_back", None), footer=True)
        return view


async def _edit_live_status(message, view, *, rich_state=None):
    attempt_rich = (_rich_live_status_enabled() and view.rich_html
                    and not (rich_state is not None and rich_state.get("classic")))
    if attempt_rich:
        if await try_edit_rich_catalog(
            bot=bot, message=message, html=view.rich_html, footer=view.footer,
            logger=logger, invalidate_cache=invalidate_rule_rich_edit_cache, policy=ui_policy,
        ):
            return UIActionResult(ok=True)
    result = await edit_message_text_safe_result(
        message=message, text=view.text, parse_mode="HTML", reply_markup=view.keyboard,
    )
    if (attempt_rich and rich_state is not None
            and edit_result_status(result) in {"updated", "not_modified"}):
        rich_state["classic"] = True
    return result


async def dashboard_worker(user_id: int, message: Message):
    current_task = asyncio.current_task()
    # Scope fallback to this running view; manual navigation can retry Rich.
    rich_state = {}
    delay = 5
    try:
        while True:
            await asyncio.sleep(delay)
            try:
                # Same per-message lock as navigation. Recheck ownership after
                # waiting so an old refresh cannot overwrite the next screen.
                async with callback_locks.get(message.chat.id, message.message_id):
                    if dashboard_tasks.get(user_id) is not current_task:
                        return
                    view = await _dashboard_view(True, automatic=True)
                    delay = getattr(view, "refresh_delay", 30)
                    result = await _edit_live_status(message, view, rich_state=rich_state)
                    if edit_result_status(result) == "gone":
                        break
                    # A temporary Telegram cooldown is not a permanent pause.
            except Exception:
                logger.exception("DASHBOARD | ошибка автообновления")
    except asyncio.CancelledError:
        raise
    finally:
        if dashboard_tasks.get(user_id) is current_task:
            dashboard_tasks.pop(user_id, None)


async def _deliver_live_status_notification(event):
    view = live_status_ui.notification_view(event)
    if ui_policy is None:
        sent = await send_message_safe(
            chat_id=settings.admin_id, text=view.text, parse_mode="HTML", reply_markup=view.keyboard,
        )
        return "sent" if sent is not None else "uncertain"
    result = await ui_policy.send_message(
        chat_id=settings.admin_id, text=view.text, parse_mode="HTML", reply_markup=view.keyboard,
    )
    if result.ok and result.result is not None:
        return "sent"
    if result.reason in {"retry_after", "chat_retry_after_active"}:
        # A confirmed rate-limit rejection (or a local cooldown) did not send.
        return "pending"
    return live_status_repo.notification_failure_status(result.reason)


async def _send_live_status_until_stop(event, stop_event):
    """Bound Telegram work, cancel and join it before persisting an unknown result."""
    if stop_event.is_set():
        return "pending"  # No send has started.
    sending = asyncio.create_task(_deliver_live_status_notification(event))
    stopping = asyncio.create_task(stop_event.wait())
    try:
        done, _ = await asyncio.wait(
            (sending, stopping), timeout=20, return_when=asyncio.FIRST_COMPLETED,
        )
        if sending in done:
            return sending.result()
        return "uncertain"
    finally:
        for task in (sending, stopping):
            if not task.done():
                task.cancel()
        await asyncio.gather(sending, stopping, return_exceptions=True)


async def live_status_notification_loop(stop_event: asyncio.Event):
    """Observe committed DB states until the polling runtime signals shutdown."""
    while not stop_event.is_set() and runtime_ownership.can_poll:
        try:
            await run_db(live_status_repo.observe_completions, db)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("LIVE_STATUS_OBSERVATION_FAILED")
        try:
            for _ in range(10):
                if stop_event.is_set() or not runtime_ownership.can_poll:
                    return
                event = await run_db(live_status_repo.claim_notification, db)
                if not event:
                    break
                if stop_event.is_set() or not runtime_ownership.can_poll:
                    await run_db(live_status_repo.finish_notification, db, event["id"], event["claim_token"], "pending")
                    return
                if not await run_db(live_status_repo.begin_notification, db, event["id"], event["claim_token"]):
                    continue
                try:
                    outcome = await _send_live_status_until_stop(event, stop_event)
                except asyncio.CancelledError:
                    await wait_for_db_task(asyncio.create_task(run_db(
                        live_status_repo.finish_notification, db, event["id"], event["claim_token"], "uncertain",
                    )))
                    raise
                except Exception:
                    logger.exception("LIVE_STATUS_NOTIFICATION_SEND_FAILED")
                    outcome = "uncertain"
                await wait_for_db_task(asyncio.create_task(run_db(
                    live_status_repo.finish_notification, db, event["id"], event["claim_token"], outcome,
                )))
                if outcome != "sent":
                    break
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("LIVE_STATUS_NOTIFICATION_FAILED")
        # DB changes may originate in a separate process. Keep a timed
        # reconciliation, but let shutdown wake the loop immediately.
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=30)
        except TimeoutError:
            pass


def _start_live_status_notification_runtime():
    global live_status_notification_stop, live_status_notification_task
    if runtime_ownership.can_poll and (
            live_status_notification_task is None or live_status_notification_task.done()):
        live_status_notification_stop = asyncio.Event()
        live_status_notification_task = start_background_task(
            live_status_notification_loop(live_status_notification_stop),
            name="live-status-notifications",
        )


def format_next_run_user_time(next_run_at: str | None) -> str:
    if not next_run_at:
        return "не запланирован"

    try:
        dt_utc = datetime.fromisoformat(next_run_at)
        dt_local = dt_utc.astimezone(USER_TZ)
        return dt_local.strftime("%d.%m.%Y %H:%M")
    except Exception:
        return "ошибка времени"

def schedule_mode_to_text(row) -> str:
    mode = row["schedule_mode"] or "interval"

    if mode == "fixed":
        raw = row["fixed_times_json"]
        try:
            times = json.loads(raw) if raw else []
        except Exception:
            times = []

        if times:
            return f"Фиксированное ({', '.join(times)})"
        return "Фиксированное"

    return "Плавающее"

def rule_mode_label(row) -> str:
    mode = row["mode"] if "mode" in row.keys() else "repost"
    return "Видеоредактор" if mode == "video" else "Репост"

def rule_mode_to_text(row) -> str:
    mode = row["mode"] if "mode" in row.keys() else "repost"
    return "🎬 Видеоредактор" if mode == "video" else "🔁 Репост"

def caption_delivery_mode_to_text(mode: str | None) -> str:
    normalized = (mode or "auto").strip().lower()

    if normalized == "copy_first":
        return "Обычный"
    if normalized == "builder_first":
        return "Премиум"
    return "Автоматический"


def get_rule_caption_mode_value(rule_id: int, row=None) -> str:
    """
    Единая точка чтения режима подписи.

    ВАЖНО:
    - сначала читаем живое правило через db.get_rule(rule_id)
    - только если по какой-то причине не получилось, пробуем row
    - fallback всегда auto
    """
    try:
        rule = db.get_rule(rule_id)
        mode = getattr(rule, "caption_delivery_mode", None) if rule else None
        if mode:
            return str(mode).strip().lower()
    except Exception:
        logger.exception("Не удалось получить caption_delivery_mode из db.get_rule(rule_id=%s)", rule_id)

    try:
        if row is not None:
            if hasattr(row, "keys") and "caption_delivery_mode" in row.keys():
                mode = row["caption_delivery_mode"]
                if mode:
                    return str(mode).strip().lower()
    except Exception:
        logger.exception("Не удалось получить caption_delivery_mode из row для rule_id=%s", rule_id)

    return "auto"

def build_caption_mode_text(current_mode: str | None) -> str:
    current = caption_delivery_mode_to_text(current_mode)

    return (
        "✍️ <b>Режим подписи</b>\n\n"
        f"Текущий режим: <b>{safe_html(current)}</b>\n\n"
        "Обычный — сначала быстрый copy, потом fallback.\n"
        "Премиум — сразу builder / reupload для сохранения premium formatting.\n"
        "Автоматический — бот сам выбирает путь по содержимому поста."
    )

def build_rule_status_line(row) -> str:
    mode_label = rule_mode_label(row)
    is_active = bool(row["is_active"])
    processing = int(row["processing"] or 0)

    if not is_active:
        return f"⏸ Остановлен · {mode_label}"

    if processing > 0:
        return f"🟡 Обрабатывает · {mode_label}"

    return f"🟢 Работает · {mode_label}"

def build_rule_wait_line(row) -> str:
    is_active = bool(row["is_active"])
    pending = int(row["pending"] or 0)
    next_run_at = row["next_run_at"]

    if not is_active:
        return "⏸ Правило выключено"

    if pending <= 0:
        return "📭 Очередь закончена"

    if not next_run_at:
        return "⚡ Готов к отправке"

    try:
        dt_utc = datetime.fromisoformat(next_run_at)
        now_utc = datetime.now(timezone.utc)

        if dt_utc <= now_utc:
            return "⚡ Готов к отправке"

        dt_local = dt_utc.astimezone(USER_TZ)
        return f"🕒 Ждёт до {dt_local.strftime('%H:%M')}"
    except Exception:
        return "⚠️ Ошибка времени"

def video_intro_status_text(row) -> tuple[str, str]:
    horizontal_name = "—"
    vertical_name = "—"

    horizontal_id = row["video_intro_horizontal_id"] if "video_intro_horizontal_id" in row.keys() else None
    vertical_id = row["video_intro_vertical_id"] if "video_intro_vertical_id" in row.keys() else None

    if horizontal_id:
        intro = db.get_intro(int(horizontal_id))
        if intro:
            horizontal_name = intro.display_name

    if vertical_id:
        intro = db.get_intro(int(vertical_id))
        if intro:
            vertical_name = intro.display_name

    return horizontal_name, vertical_name

def video_caption_status_text(row) -> str:
    caption = row["video_caption"] if "video_caption" in row.keys() else None
    if caption and str(caption).strip():
        return "задана"
    return "не задана"

def safe_html(value: Any) -> str:
    return escape("" if value is None else str(value))

async def notify_admin_once(
    key: str,
    text: str,
    cooldown_sec: int = 300,
    problem_type: str = "generic",
    rule_id: int | None = None,
    delivery_id: int | None = None,
    extra: dict[str, Any] | None = None,
):
    state = await run_db(
        db.register_problem,
        problem_key=key,
        problem_type=problem_type,
        rule_id=rule_id,
        delivery_id=delivery_id,
        extra=extra,
    )

    if int(state.get("is_muted") or 0) == 1:
        return

    last_notified_at = state.get("last_notified_at")
    if last_notified_at:
        try:
            last_dt = datetime.fromisoformat(last_notified_at)
            now_dt = datetime.now(timezone.utc)
            if (now_dt - last_dt).total_seconds() < cooldown_sec:
                return
        except Exception:
            pass

    try:
        if ui_policy is None:
            # Legacy fallback has no reliable distinction between rejection
            # and an unknown outcome. Keep the existing cooldown.
            await send_message_safe(chat_id=settings.admin_id, text=text)
        else:
            result = await ui_policy.send_message(chat_id=settings.admin_id, text=text)
            if result.reason in {"retry_after", "chat_retry_after_active"}:
                return
            if not result.ok:
                logger.warning("ADMIN_ALERT_UNDELIVERED | key=%s | reason=%s", key, result.reason)
        # problem_state uses this timestamp as a legacy attempt throttle.
        # Unlike completion outbox delivery, it is not proof of receipt.
        await run_db(db.mark_problem_notified, key)
    except Exception as e:
        logger.exception("Ошибка отправки уведомления админу: %s", e)

def serialize_message_entities(entities) -> str | None:
    if not entities:
        return None

    payload = []
    for entity in entities:
        item = {
            "type": entity.type,
            "offset": entity.offset,
            "length": entity.length,
        }

        if getattr(entity, "url", None):
            item["url"] = entity.url
        if getattr(entity, "user", None):
            item["user_id"] = entity.user.id
        if getattr(entity, "language", None):
            item["language"] = entity.language
        if getattr(entity, "custom_emoji_id", None):
            item["custom_emoji_id"] = entity.custom_emoji_id

        payload.append(item)

    return json.dumps(payload, ensure_ascii=False)

def get_rule_wait_reason(row) -> str:
    if not row["is_active"]:
        return "⏸ Правило выключено"

    pending = int(row["pending"] or 0)
    faulty = int(row["faulty"] or 0)
    next_run_at = row["next_run_at"]

    if pending <= 0:
        if faulty > 0:
            return "⚠️ Нет pending, есть ошибки"
        return "✅ Очередь по правилу закончилась"

    if not next_run_at:
        return "⚡ Готов к отправке"

    try:
        next_run_dt = datetime.fromisoformat(next_run_at)
        now_utc = datetime.now(timezone.utc)

        if next_run_dt <= now_utc:
            return "⚡ Готов к отправке"

        next_run_text = format_next_run_user_time(next_run_at)
        return f"🕒 Ждёт до {next_run_text}"
    except Exception:
        return "⚠️ Ошибка расчёта времени"

def paginate_items(items, page: int, page_size: int = RULES_PAGE_SIZE):
    if isinstance(items, RulePage):
        return items.rules, items.page, items.pages
    total = len(items)
    if total == 0:
        return [], 0, 0

    total_pages = (total + page_size - 1) // page_size
    page = max(0, min(page, total_pages - 1))

    start = page * page_size
    end = start + page_size
    return items[start:end], page, total_pages

def rules_inline_keyboard(rules, action: str, page: int = 0) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    prefix = {
        "disable": "disable_rule",
        "enable": "enable_rule",
        "delete": "delete_rule",
    }[action]

    page_rules, page, total_pages = paginate_items(rules, page)

    for rule in page_rules:
        rows.append([
            InlineKeyboardButton(
                text=compact_rule_text(rule),
                callback_data=f"{prefix}:{rule.id}",
            )
        ])

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️",
                    callback_data=f"rules_page:{action}:{page-1}",
                )
            )
        nav_row.append(
            InlineKeyboardButton(
                text=f"{page+1}/{total_pages}",
                callback_data="rules_page_info",
            )
        )
        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(
                    text="➡️",
                    callback_data=f"rules_page:{action}:{page+1}",
                )
            )
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="rules_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def rules_next_run_keyboard(rules, page: int = 0) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    page_rules, page, total_pages = paginate_items(rules, page)

    for rule in page_rules:
        rows.append([
            InlineKeyboardButton(
                text=compact_rule_text(rule),
                callback_data=f"change_next_run:{rule.id}",
            )
        ])

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️",
                    callback_data=f"rules_page:next_run:{page-1}",
                )
            )
        nav_row.append(
            InlineKeyboardButton(
                text=f"{page+1}/{total_pages}",
                callback_data="rules_page_info",
            )
        )
        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(
                    text="➡️",
                    callback_data=f"rules_page:next_run:{page+1}",
                )
            )
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="rules_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def rules_interval_keyboard(rules, page: int = 0) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    page_rules, page, total_pages = paginate_items(rules, page)

    for rule in page_rules:
        rows.append([
            InlineKeyboardButton(
                text=compact_rule_text(rule),
                callback_data=f"change_interval:{rule.id}",
            )
        ])

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️",
                    callback_data=f"rules_page:interval:{page-1}",
                )
            )
        nav_row.append(
            InlineKeyboardButton(
                text=f"{page+1}/{total_pages}",
                callback_data="rules_page_info",
            )
        )
        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(
                    text="➡️",
                    callback_data=f"rules_page:interval:{page+1}",
                )
            )
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="rules_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def rules_trigger_now_keyboard(rules, page: int = 0) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    page_rules, page, total_pages = paginate_items(rules, page)

    for rule in page_rules:
        rows.append([
            InlineKeyboardButton(
                text=compact_rule_text(rule),
                callback_data=f"trigger_now:{rule.id}",
            )
        ])

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️",
                    callback_data=f"rules_page:trigger:{page-1}",
                )
            )
        nav_row.append(
            InlineKeyboardButton(
                text=f"{page+1}/{total_pages}",
                callback_data="rules_page_info",
            )
        )
        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(
                    text="➡️",
                    callback_data=f"rules_page:trigger:{page+1}",
                )
            )
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="rules_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def rules_list_keyboard(rules, page: int = 0) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    page_rules, page, total_pages = paginate_items(rules, page)

    for rule in page_rules:
        rows.append([
            InlineKeyboardButton(
                text=rule_label({
                    "id": rule.id,
                    "source_id": rule.source_id,
                    "source_thread_id": rule.source_thread_id,
                    "target_id": rule.target_id,
                    "target_thread_id": rule.target_thread_id,
                    "interval": rule.interval,
                    "is_active": rule.is_active,
                    "source_title": rule.source_title,
                    "target_title": rule.target_title,
                })[:60],
                callback_data=f"rule_card:{rule.id}",
            )
        ])

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(
                    text="⬅️",
                    callback_data=f"rules_page:list:{page-1}",
                )
            )
        nav_row.append(
            InlineKeyboardButton(
                text=f"{page+1}/{total_pages}",
                callback_data="rules_page_info",
            )
        )
        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(
                    text="➡️",
                    callback_data=f"rules_page:list:{page+1}",
                )
            )
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="rules_back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def build_rescan_rule_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="♻️ Сохранить позицию",
                    callback_data=f"rescan_rule_keep:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🆕 Начать заново",
                    callback_data=f"rescan_rule_fresh:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Назад к правилу",
                    callback_data=f"rule_card:{rule_id}",
                )
            ],
        ]
    )

async def ensure_rule_workers() -> None:
    # Историческое имя функции: теперь в проекте используются только job workers.
    await start_job_workers_runtime()

async def stop_all_workers() -> None:
    # Историческое имя функции: останавливаем текущий runtime job workers.
    await stop_job_workers_runtime()


def _require_forwarding_control() -> None:
    if not runtime_ownership.can_control_forwarding:
        raise ForwardingControlUnavailable("Глобальное управление пересылкой доступно только в режиме all.")


async def start_forwarding() -> bool:
    global posting_active
    _require_forwarding_control()
    if sender_service is None:
        raise RuntimeError("Sender runtime не инициализирован")
    was_active = posting_active
    await start_job_workers_runtime(resume=True)
    posting_active = True
    return not was_active


async def stop_forwarding() -> bool:
    global posting_active
    _require_forwarding_control()
    # Stop scheduling immediately, but always allow another drain attempt.
    was_active = posting_active or job_workers.live_count > 0
    posting_active = False
    await stop_all_workers()
    return was_active

@dp.message(Command("start"))
async def cmd_start(message: Message):
    user_id = message.from_user.id if message.from_user else settings.admin_id
    text = (message.text or "").strip()
    payload = text[len("/start"):].strip() if text.startswith("/start") else ""
    deeplink_match = re.fullmatch(r"reaction_accounts_(\d+)", payload)
    if deeplink_match:
        rule_id = int(deeplink_match.group(1))
        owned = await run_db(is_rule_owned_by_user, rule_id, user_id)
        if not owned:
            await send_message_safe(chat_id=message.chat.id, text="⛔ Нет доступа к этому правилу")
            return
        tenant_id = await run_db(ensure_user_tenant, user_id)
        accounts = await run_db(db.list_reaction_accounts_for_tenant, tenant_id, False)
        logger.info(
            "USER_REACTION_ACCOUNTS_DEEPLINK_OPENED | tenant_id=%s | rule_id=%s | user_id=%s",
            tenant_id,
            rule_id,
            user_id,
        )
        await send_message_safe(chat_id=message.chat.id, text=build_rule_reaction_accounts_text(accounts), reply_markup=build_rule_reaction_accounts_keyboard_with_items(rule_id, accounts))
        return

    if _is_admin_user(user_id):
        reset_user_state(user_id)
        await reply_message_safe(message, "📋 Главное меню", reply_markup=get_main_menu())
        return

    tenant_before = await run_db(tenant_service.get_tenant_by_admin, user_id)
    tenant = await run_db(tenant_service.ensure_tenant_exists, user_id)
    tenant_id = int(tenant.get("id") or 0)
    if tenant_before is None:
        logger.info("Создан tenant для user_id=%s tenant_id=%s", user_id, tenant_id)
    else:
        logger.info("Получен tenant для user_id=%s tenant_id=%s", user_id, tenant_id)
    await send_message_safe(chat_id=message.chat.id, text="Открываю меню…", reply_markup=ReplyKeyboardRemove())
    await _show_public_user_menu_message(message)


@dp.message(Command("language"))
async def cmd_language(message: Message):
    if not await is_admin(message):
        return
    lang = _resolve_language(message.from_user.id if message.from_user else None)
    await send_message_safe(chat_id=message.chat.id, text=tr("language.select", lang), reply_markup=product_ui.language_keyboard())


@dp.message(Command("help"))
async def cmd_help(message: Message):
    if not await is_admin(message):
        return
    lang = _resolve_language(message.from_user.id if message.from_user else None)
    await send_message_safe(chat_id=message.chat.id, text=product_ui.help_screen(lang))


@dp.message(Command("plans"))
async def cmd_plans(message: Message):
    if not await is_admin(message):
        return
    lang = _resolve_language(message.from_user.id if message.from_user else None)
    await send_message_safe(chat_id=message.chat.id, text=product_ui.plans_screen(lang=lang, plans=_default_plan_catalog(lang)), reply_markup=product_ui.plans_keyboard(lang))


@dp.message(Command("account"))
async def cmd_account(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    lang = _resolve_language(admin_id)
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    subscription = await run_db(subscription_service.get_active_subscription, tenant_id) or _get_plan_info("FREE", lang)
    usage_today = await run_db(usage_service.get_today_usage, tenant_id)
    billing = await run_db(billing_service.build_billing_summary, tenant_id)
    usage_period = billing.get("usage") or {}
    last_invoice = billing.get("last_invoice_summary")
    rules_count = await run_db(db.count_rules_for_tenant, tenant_id) if hasattr(db, "count_rules_for_tenant") else 0
    await send_message_safe(chat_id=message.chat.id, text=product_ui.account_screen(
            lang=lang,
            subscription=subscription,
            usage_today=usage_today,
            usage_period=usage_period,
            last_invoice=last_invoice,
            rules_count=int(rules_count or 0),
        ), reply_markup=product_ui.account_keyboard(lang))


@dp.message(Command("plan"))
async def cmd_plan(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    subscription = await run_db(subscription_service.get_active_subscription, int(tenant.get("id") or 1))
    if not subscription:
        await send_message_safe(chat_id=message.chat.id, text="❌ Подписка не назначена.")
        return
    await send_message_safe(chat_id=message.chat.id, text="\n".join(
            [
                f"🏷 Тариф: {subscription.get('plan_name', 'UNKNOWN')}",
                f"📌 Статус подписки: {subscription.get('status', 'unknown')}",
                f"🧱 Лимит правил: {subscription.get('max_rules', '∞')}",
                f"⚙️ Лимит задач/день: {subscription.get('max_jobs_per_day', '∞')}",
                f"🎬 Лимит видео/день: {subscription.get('max_video_per_day', '∞')}",
            ]
        ))


@dp.message(Command("usage"))
async def cmd_usage(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    lang = _resolve_language(admin_id)
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    today = await run_db(usage_service.get_today_usage, tenant_id)
    billing = await run_db(billing_service.build_billing_summary, tenant_id)
    limits = await run_db(subscription_service.get_active_subscription, tenant_id) or {}
    await send_message_safe(chat_id=message.chat.id, text=product_ui.usage_screen(lang=lang, today=today, period=billing.get("usage") or {}, limits=limits))


@dp.message(Command("limits"))
async def cmd_limits(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    can_rule, reason_rule = await run_db(limit_service.can_create_rule, tenant_id)
    can_job, reason_job = await run_db(limit_service.can_enqueue_job, tenant_id)
    can_video, reason_video = await run_db(limit_service.can_process_video, tenant_id)
    await send_message_safe(chat_id=message.chat.id, text="\n".join(
            [
                "🚦 Статус лимитов:",
                f"• rules: {'ok' if can_rule else 'blocked'} {'' if can_rule else '- ' + str(reason_rule)}",
                f"• jobs/day: {'ok' if can_job else 'blocked'} {'' if can_job else '- ' + str(reason_job)}",
                f"• video/day: {'ok' if can_video else 'blocked'} {'' if can_video else '- ' + str(reason_video)}",
            ]
        ))


@dp.message(Command("subscription"))
async def cmd_subscription(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    subscription = await run_db(subscription_service.get_active_subscription, tenant_id)
    if not subscription and hasattr(db, "get_latest_subscription"):
        subscription = await run_db(db.get_latest_subscription, tenant_id)
    if not subscription:
        await send_message_safe(chat_id=message.chat.id, text="❌ Подписка не назначена.")
        return
    await send_message_safe(chat_id=message.chat.id, text="\n".join(
            [
                "🧾 Подписка tenant:",
                f"• План: {subscription.get('plan_name', 'UNKNOWN')}",
                f"• Статус: {subscription.get('status', 'unknown')}",
                f"• Старт: {subscription.get('started_at', '—')}",
                f"• Окончание: {subscription.get('expires_at', '—')}",
                f"• Grace до: {subscription.get('grace_ends_at', '—')}",
            ]
        ))


@dp.message(Command("billing"))
async def cmd_billing(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    summary = await run_db(billing_service.build_billing_summary, tenant_id)
    events = await run_db(billing_service.get_recent_billing_events, tenant_id, 5)
    event_lines = [f"• {event.get('event_type')} ({event.get('created_at')})" for event in events] or ["• событий пока нет"]
    usage_snapshot = summary.get("usage") or {}
    overage_items = summary.get("overage_items") or []
    overage_lines = [f"• {item.get('description')}: {item.get('amount')} USD" for item in overage_items] or ["• нет"]
    await send_message_safe(chat_id=message.chat.id, text="\n".join(
            [
                "💳 Billing summary:",
                f"• Период: {summary.get('period_start')} — {summary.get('period_end')}",
                f"• Тариф: {summary.get('plan_name')}",
                f"• Базовая цена: {summary.get('base_price')} USD",
                f"• jobs: {usage_snapshot.get('jobs_count', 0)}",
                f"• video: {usage_snapshot.get('video_count', 0)}",
                f"• storage_mb: {usage_snapshot.get('storage_used_mb', 0)}",
                "• Overage:",
                *overage_lines,
                f"• Прогноз суммы: {summary.get('forecast_total', 0)} USD",
                "🕘 Последние события:",
                *event_lines,
            ]
        ))


@dp.message(Command("invoice"))
async def cmd_invoice(message: Message):
    if not await is_admin(message):
        return
    admin_id = message.from_user.id if message.from_user else settings.admin_id
    lang = _resolve_language(admin_id)
    tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
    tenant_id = int(tenant.get("id") or 1)
    summary = await run_db(billing_service.get_last_invoice_summary, tenant_id)
    if not summary:
        await send_message_safe(chat_id=message.chat.id, text="🧾 Счёт за текущий период ещё не создан." if lang == "ru" else "🧾 There is no invoice yet.")
        return
    invoice = summary.get("invoice") or {}
    items = summary.get("items") or []
    await send_message_safe(chat_id=message.chat.id, text=product_ui.invoice_screen(lang=lang, invoice=invoice, items=items), reply_markup=product_ui.invoice_keyboard(lang))

@dp.message(lambda m: m.text == "👤 Мой аккаунт")
async def handle_account_button(message: Message):
    if not _is_admin_user(message.from_user.id if message.from_user else None):
        await _show_public_user_menu_message(message)
        return
    await cmd_account(message)


@dp.message(lambda m: m.text == "💎 Тарифы")
async def handle_plans_button(message: Message):
    if not _is_admin_user(message.from_user.id if message.from_user else None):
        await _show_public_user_menu_message(message)
        return
    await cmd_plans(message)


@dp.message(lambda m: m.text == "🌐 Язык")
async def handle_language_button(message: Message):
    await cmd_language(message)


@dp.message(lambda m: m.text == "📈 Использование")
async def handle_usage_button(message: Message):
    await cmd_usage(message)


@dp.message(lambda m: m.text == "🧾 Счета")
async def handle_invoices_button(message: Message):
    await cmd_invoice(message)

@dp.message(lambda m: m.text == "❌ Отмена")
async def handle_cancel(message: Message):
    user_id = message.from_user.id if message.from_user else None
    if user_id:
        clear_new_rule_folder(user_id)
        clear_folder_input(user_id)
    state = user_states.get(user_id) if user_id else None

    if not state:
        reset_user_state(user_id)
        if _is_admin_user(user_id):
            await send_message_safe(chat_id=message.chat.id, text="❌ Отменено", reply_markup=get_main_menu())
        else:
            await send_message_safe(chat_id=message.chat.id, text="❌ Отменено", reply_markup=ReplyKeyboardRemove())
            await _show_public_user_menu_message(message)
        return

    rule_id = state.get("rule_id")
    card_chat_id = state.get("card_chat_id")
    card_message_id = state.get("card_message_id")
    prompt_chat_id = state.get("prompt_chat_id")
    prompt_message_id = state.get("prompt_message_id")

    await try_delete_message_safe(message.chat.id, message.message_id)

    if prompt_chat_id and prompt_message_id:
        await try_delete_message_safe(prompt_chat_id, prompt_message_id)

    refreshed = False
    if rule_id and card_chat_id and card_message_id:
        refreshed = await refresh_rule_card_by_ids(
            chat_id=card_chat_id,
            message_id=card_message_id,
            rule_id=rule_id,
        ) in {"updated", "not_modified", "resent"}

    reset_user_state(user_id)

    if not refreshed:
        if _is_admin_user(user_id):
            await send_message_safe(chat_id=message.chat.id, text="❌ Отменено", reply_markup=get_main_menu())
        else:
            await send_message_safe(chat_id=message.chat.id, text="❌ Отменено", reply_markup=ReplyKeyboardRemove())
            await _show_public_user_menu_message(message)


@dp.callback_query(lambda c: c.data and c.data.startswith("lang:"))
async def handle_language_callback(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return
    code = (callback.data or "").split(":", 1)[1]
    lang = set_user_language(callback.from_user.id, code, db)
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=tr(f"language.changed.{lang}", lang),
        reply_markup=product_ui.product_menu_keyboard(lang),
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("product:"))
async def handle_product_callback(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return
    action = (callback.data or "").split(":", 1)[1]
    lang = _resolve_language(callback.from_user.id if callback.from_user else None)
    if action == "menu":
        text = "💼 Аккаунт" if lang == "ru" else "💼 Account"
        kb = product_ui.product_menu_keyboard(lang)
    elif action == "plans":
        text = product_ui.plans_screen(lang=lang, plans=_default_plan_catalog(lang))
        kb = product_ui.plans_keyboard(lang)
    elif action == "account":
        admin_id = callback.from_user.id if callback.from_user else settings.admin_id
        tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
        tenant_id = int(tenant.get("id") or 1)
        subscription = await run_db(subscription_service.get_active_subscription, tenant_id) or _get_plan_info("FREE", lang)
        today = await run_db(usage_service.get_today_usage, tenant_id)
        summary = await run_db(billing_service.build_billing_summary, tenant_id)
        rules_count = await run_db(db.count_rules_for_tenant, tenant_id) if hasattr(db, "count_rules_for_tenant") else 0
        text = product_ui.account_screen(
            lang=lang,
            subscription=subscription,
            usage_today=today,
            usage_period=summary.get("usage") or {},
            last_invoice=summary.get("last_invoice_summary"),
            rules_count=int(rules_count or 0),
        )
        kb = product_ui.account_keyboard(lang)
    elif action == "usage":
        admin_id = callback.from_user.id if callback.from_user else settings.admin_id
        tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
        tenant_id = int(tenant.get("id") or 1)
        today = await run_db(usage_service.get_today_usage, tenant_id)
        summary = await run_db(billing_service.build_billing_summary, tenant_id)
        limits = await run_db(subscription_service.get_active_subscription, tenant_id) or {}
        text = product_ui.usage_screen(lang=lang, today=today, period=summary.get("usage") or {}, limits=limits)
        kb = product_ui.account_keyboard(lang)
    elif action == "invoice":
        admin_id = callback.from_user.id if callback.from_user else settings.admin_id
        tenant = await run_db(tenant_service.ensure_tenant_exists, admin_id)
        tenant_id = int(tenant.get("id") or 1)
        summary = await run_db(billing_service.get_last_invoice_summary, tenant_id)
        if not summary:
            text = "🧾 Счетов пока нет." if lang == "ru" else "🧾 No invoices yet."
            kb = product_ui.product_menu_keyboard(lang)
        else:
            text = product_ui.invoice_screen(lang=lang, invoice=summary.get("invoice") or {}, items=summary.get("items") or [])
            kb = product_ui.invoice_keyboard(lang)
    else:
        text = tr("language.select", lang)
        kb = product_ui.language_keyboard()
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(message=callback.message, text=text, reply_markup=kb)


@dp.message(lambda m: m.text == "🧾 Мои счета")
async def handle_user_invoices_text(message: Message):
    if _is_admin_user(message.from_user.id if message.from_user else None):
        await cmd_invoice(message)
        return
    user_id = message.from_user.id if message.from_user else 0
    tenant_id = await run_db(ensure_user_tenant, user_id)
    invoices = await run_db(_get_user_invoices_payload, tenant_id, 10)
    await send_message_safe(chat_id=message.chat.id, text=user_ui.build_user_invoices_text(invoices), reply_markup=user_ui.build_user_invoices_keyboard(invoices))


@dp.message(lambda m: m.text == "💳 Оплата")
async def handle_user_payments_text(message: Message):
    if _is_admin_user(message.from_user.id if message.from_user else None):
        await send_message_safe(chat_id=message.chat.id, text="Раздел оплаты доступен через админские команды.")
        return
    await _show_public_user_menu_message(message)


@dp.message(lambda m: m.text == "🆘 Поддержка")
async def handle_user_support_text(message: Message):
    if _is_admin_user(message.from_user.id if message.from_user else None):
        await send_message_safe(chat_id=message.chat.id, text="Поддержка: используйте внутренние админские инструменты.")
        return
    await _show_public_user_menu_message(message)






@dp.callback_query(lambda c: c.data == "user_language")
async def handle_user_language_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_language_text(),
        reply_markup=user_ui.build_user_language_keyboard(),
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("user_set_lang:"))
async def handle_user_set_language_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    code = (callback.data or "").split(":", 1)[1]
    if callback.from_user:
        set_user_language(callback.from_user.id, code, db)
    await answer_callback_safe_once(callback, "Язык сохранён")
    await edit_message_text_safe(
        message=callback.message,
        text="Язык сохранён. Полный перевод интерфейса будет расширяться.",
        reply_markup=_public_user_menu_keyboard(),
    )


@dp.callback_query(lambda c: c.data == "user_timezone")
async def handle_user_timezone_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_timezone_text(),
        reply_markup=user_ui.build_user_timezone_keyboard(),
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("user_timezone:set:"))
async def handle_user_timezone_set_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    tz_name = (callback.data or "").split(":", 2)[2]
    await answer_callback_safe_once(callback, "TimeZone сохранён")
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_timezone_text(current_tz=tz_name, utc_label="UTC"),
        reply_markup=user_ui.build_user_timezone_keyboard(),
    )


@dp.callback_query(lambda c: c.data == "user_timezone_manual")
async def handle_user_timezone_manual_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=(
            "🌍 TimeZone\n\n"
            "Ручной ввод часового пояса будет добавлен отдельно. "
            "Сейчас выберите один из готовых вариантов."
        ),
        reply_markup=user_ui.build_user_timezone_keyboard(),
    )


@dp.callback_query(lambda c: c.data == "user_support")
async def handle_user_support_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_support_text(),
        reply_markup=user_ui.build_user_support_keyboard(),
    )


@dp.callback_query(lambda c: c.data == "user_help")
async def handle_user_help_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_help_text(),
        reply_markup=user_ui.build_user_help_keyboard(),
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("user_help:"))
async def handle_user_help_section_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    section = (callback.data or "").split(":", 1)[1]
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=user_ui.build_user_help_section_text(section),
        reply_markup=user_ui.build_user_help_section_keyboard(),
    )









@dp.callback_query(lambda c: c.data == "user_cancel")
async def handle_user_cancel_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Действие доступно только пользователям", show_alert=True)
        return
    user_id = callback.from_user.id if callback.from_user else None
    reset_user_state(user_id)
    await answer_callback_safe_once(callback)
    await send_message_safe(chat_id=callback.message.chat.id, text=" ", reply_markup=ReplyKeyboardRemove())
    await _show_public_user_menu_message(callback.message)







user_menu_ctx = UserMenuHandlersContext(
    db=db,
    logger=logger,
    run_db=run_db,
    ensure_user_tenant=ensure_user_tenant,
    _is_admin_user=_is_admin_user,
    answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
    answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
    edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
    public_user_menu_text=_public_user_menu_text,
    public_user_menu_keyboard=_public_user_menu_keyboard,
    build_user_main_payload=build_user_main_payload,
    user_sources_keyboard=_user_sources_keyboard,
    user_targets_keyboard=_user_targets_keyboard,
)
register_user_menu_handlers(dp, user_menu_ctx)

user_status_ctx = UserStatusHandlersContext(
    db=db,
    USER_TZ=USER_TZ,
    run_db=run_db,
    ensure_user_tenant=ensure_user_tenant,
    subscription_service=subscription_service,
    usage_service=usage_service,
    limit_service=limit_service,
    _is_admin_user=_is_admin_user,
    answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
    answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
    edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
    write_billing_event=_write_billing_event,
    is_subscription_blocked_status=_is_subscription_blocked_status,
)
register_user_status_handlers(dp, user_status_ctx)


user_channel_ctx = UserChannelHandlersContext(
    db=db,
    user_states=user_states,
    run_db=run_db,
    ensure_user_tenant=ensure_user_tenant,
    ensure_rule_workers=ensure_rule_workers,
    reset_user_state=reset_user_state,
    _is_admin_user=_is_admin_user,
    answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
    answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
    edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
    answer_user_inline_message=lambda *a, **k: answer_user_inline_message(*a, **k),
    user_sources_keyboard=_user_sources_keyboard,
    user_targets_keyboard=_user_targets_keyboard,
    user_channels_keyboard=user_ui.build_user_channels_keyboard,
    user_channel_add_type_keyboard=_user_channel_add_type_keyboard,
    user_channel_add_entity_keyboard=_user_channel_add_entity_keyboard,
    user_channel_add_text_input_keyboard=_user_channel_add_text_input_keyboard,
    get_chat=lambda chat_id: bot.get_chat(chat_id),
)
register_user_channel_handlers(dp, user_channel_ctx)


@dp.pre_checkout_query()
async def handle_pre_checkout_query(pre_checkout_query: PreCheckoutQuery):
    payload = str(getattr(pre_checkout_query, "invoice_payload", "") or "")
    if payload.startswith("vimi:stars:"):
        logger.warning(
            "LEGACY_PRECHECKOUT_SKIP_STARS | user_id=%s",
            pre_checkout_query.from_user.id if pre_checkout_query.from_user else None,
        )
        return
    await pre_checkout_query.answer(ok=True)


@dp.message(lambda m: bool(getattr(m, "successful_payment", None)))
async def handle_successful_payment(message: Message):
    successful = getattr(message, "successful_payment", None)
    if not successful:
        return
    payload = str(getattr(successful, "invoice_payload", "") or "")
    if payload.startswith("vimi:stars:"):
        logger.warning(
            "LEGACY_SUCCESSFUL_PAYMENT_SKIP_STARS | user_id=%s | message_id=%s",
            message.from_user.id if message.from_user else None,
            message.message_id,
        )
        return
    external_id = str(payload or getattr(successful, "provider_payment_charge_id", ""))
    if not external_id:
        return
    intent = await run_db(db.get_payment_intent_by_external_id, external_id) if hasattr(db, "get_payment_intent_by_external_id") else None
    if not intent:
        return
    if str(intent.get("status") or "") != "paid":
        await run_db(db.mark_payment_paid, int(intent.get("id") or 0), confirmation_payload={"source": "telegram_successful_payment"})
        await run_db(payment_service.activate_subscription_after_payment, int(intent.get("id") or 0))


@dp.message(Command("payment_confirm"))
async def handle_payment_confirm(message: Message):
    if not await is_admin(message):
        return
    parts = (message.text or "").split(maxsplit=2)
    if len(parts) < 2:
        await send_message_safe(chat_id=message.chat.id, text="Использование: /payment_confirm <payment_intent_id>")
        return
    payment_intent_id = int(parts[1])
    note = parts[2] if len(parts) > 2 else "manual_admin_confirmation"
    ok = await run_db(payment_service.confirm_manual_payment, payment_intent_id, message.from_user.id, note)
    await send_message_safe(chat_id=message.chat.id, text="✅ Оплата подтверждена" if ok else "❌ Не удалось подтвердить оплату")

@dp.message(Command("payment_reject"))
async def handle_payment_reject(message: Message):
    if not await is_admin(message):
        return
    parts = (message.text or "").split(maxsplit=2)
    if len(parts) < 2:
        await send_message_safe(chat_id=message.chat.id, text="Использование: /payment_reject <payment_intent_id>")
        return
    payment_intent_id = int(parts[1])
    reason = parts[2] if len(parts) > 2 else "manual_rejected_by_admin"
    ok = await run_db(db.mark_payment_failed, payment_intent_id, reason, payload={"rejected_by": message.from_user.id})
    await send_message_safe(chat_id=message.chat.id, text="❌ Оплата отклонена" if ok else "❌ Не удалось отклонить оплату")

@dp.callback_query(lambda c: c.data and c.data.startswith("start:"))
async def handle_start_shortcuts(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return
    action = (callback.data or "").split(":", 1)[1]
    await answer_callback_safe_once(callback)
    if action == "add_channel":
        await edit_message_text_safe(
            message=callback.message,
            text="Выберите тип записи",
            reply_markup=None,
        )
        await send_message_safe(chat_id=callback.message.chat.id, text="Выберите тип записи", reply_markup=get_channel_type_keyboard())
        return
    if action == "create_rule":
        await show_admin_rule_manager(callback.message, callback.from_user.id)
        return

@dp.message(lambda m: m.text == "📈 Живой статус")
async def handle_live_status(message: Message):
    if not await is_admin(message):
        return

    if message.chat.type != "private":
        return
    await _stop_dashboard_view(message.from_user.id)
    view = await _dashboard_view(True)
    msg = await reply_message_safe(message, view.text, parse_mode="HTML", reply_markup=view.keyboard)
    if msg:
        if _rich_live_status_enabled():
            await _edit_live_status(msg, view)
        _start_dashboard_task(message.from_user.id, msg)




async def show_admin_rule_manager(message: Message, user_id: int) -> None:
    """Use one entry point for the live reply-keyboard router and start shortcuts."""
    clear_new_rule_folder(user_id)
    clear_folder_input(user_id)
    tenant_id = await run_db(ensure_user_tenant, user_id)
    folders = await run_db(db.list_rule_folders, tenant_id)
    total = await run_db(db.count_catalog_rules)
    text, markup = root_view(total_rules=total, folders_count=len(folders), admin=True)
    cleanup = await send_message_safe(
        chat_id=message.chat.id,
        text="🔄 Открываю правила",
        reply_markup=ReplyKeyboardRemove(),
    )
    await send_message_safe(
        chat_id=message.chat.id, text=text, parse_mode="HTML", reply_markup=markup,
    )
    if cleanup is not None:
        await try_delete_message_safe(message.chat.id, cleanup.message_id)


@dp.message(
    lambda m: (
        m.chat.type == "private"
        and m.from_user is not None
        and _is_admin_user(m.from_user.id)
        and normalize_reply_text(m.text) in ADMIN_REPLY_KEYBOARD_ALIASES
        and not is_reaction_account_reactions_input_state(user_states, m.from_user.id)
    )
)
async def handle_admin_reply_keyboard_router(message: Message):
    normalized = normalize_reply_text(message.text)
    canonical = ADMIN_REPLY_KEYBOARD_ALIASES.get(normalized)
    logger.info(
        "ADMIN_REPLY_KEYBOARD | text=%r normalized=%r admin_id=%s",
        message.text,
        normalized,
        message.from_user.id if message.from_user else None,
    )
    reset_user_state(message.from_user.id if message.from_user else None)
    clear_folder_input(message.from_user.id if message.from_user else None)
    if message.from_user and canonical != "📈 Живой статус":
        await _stop_dashboard_view(message.from_user.id)

    if canonical == "📈 Живой статус":
        await handle_live_status(message)
        return
    if canonical == "🔄 Правила":
        await show_admin_rule_manager(message, message.from_user.id)
        return
    if canonical == "📡 Каналы":
        await reply_message_safe(message, "📡 Раздел: Каналы", reply_markup=get_channels_menu())
        return
    if canonical == "💳 Финансы":
        await show_billing_home(message, send_message_safe=send_message_safe)
        return
    if canonical == "⚠️ Диагностика":
        await reply_message_safe(message, "⚠️ Раздел: Диагностика", reply_markup=get_diagnostics_menu())
        return
    if canonical == "⚙️ Система":
        await reply_message_safe(message, "⚙️ Раздел: Система", reply_markup=get_system_menu())
        return
    if canonical in {"📋 Меню", "🔙 Главное меню", "⬅️ Назад в меню"}:
        await reply_message_safe(message, "📋 Главное меню", reply_markup=get_main_menu())
        return
    if canonical == "▶️ Запустить пересылку":
        try:
            runtime_ownership.validate_forwarding_command(message.date)
            changed = await start_forwarding()
        except ForwardingControlUnavailable as exc:
            await reply_message_safe(message, str(exc))
        except Exception:
            logger.exception("FORWARDING_START_FAILED")
            await reply_message_safe(message, "❌ Ошибка запуска пересылки")
        else:
            text = "▶️ Пересылка запущена." if changed else "ℹ️ Пересылка уже запущена."
            await reply_message_safe(message, text, reply_markup=get_main_menu())
        return
    if canonical == "⏸ Остановить пересылку":
        try:
            runtime_ownership.validate_forwarding_command(message.date)
            changed = await stop_forwarding()
        except ForwardingControlUnavailable as exc:
            await reply_message_safe(message, str(exc))
        except Exception:
            logger.exception("FORWARDING_STOP_FAILED")
            await reply_message_safe(message, "❌ Ошибка остановки пересылки. Повторите остановку.")
        else:
            text = "⏸ Пересылка остановлена." if changed else "ℹ️ Пересылка уже остановлена."
            await reply_message_safe(message, text, reply_markup=get_main_menu())
        return

    logger.info(
        "ADMIN_REPLY_KEYBOARD_SKIP | text=%r normalized=%r",
        message.text,
        normalized,
    )

async def _is_private_dashboard_callback(callback):
    if not await is_admin_callback(callback):
        return False
    if getattr(getattr(callback.message, "chat", None), "type", None) != "private":
        await answer_callback_safe_once(callback, "⛔ Живой статус доступен только в личном чате", show_alert=True)
        return False
    return True


@dp.callback_query(lambda c: c.data == "dashboard_refresh")
async def handle_dashboard_refresh(callback: CallbackQuery):
    if not await _is_private_dashboard_callback(callback):
        return
    await answer_callback_safe_once(callback)
    running = _dashboard_running(callback.from_user.id, callback.message)
    await _edit_live_status(callback.message, await _dashboard_view(running))


@dp.callback_query(lambda c: c.data == "dashboard_stop")
async def handle_dashboard_stop(callback: CallbackQuery):
    if not await _is_private_dashboard_callback(callback):
        return
    await answer_callback_safe_once(callback, "⏸ Автообновление остановлено")
    if _dashboard_running(callback.from_user.id, callback.message):
        await _stop_dashboard_view(callback.from_user.id)
    await _edit_live_status(callback.message, await _dashboard_view(False))


@dp.callback_query(lambda c: c.data in {"dashboard_resume", "dashboard_home"})
async def handle_dashboard_resume(callback: CallbackQuery):
    if not await _is_private_dashboard_callback(callback):
        return
    await answer_callback_safe_once(callback)
    await _stop_dashboard_view(callback.from_user.id)
    result = await _edit_live_status(callback.message, await _dashboard_view(True))
    if edit_result_status(result) in {"updated", "not_modified"}:
        _start_dashboard_task(callback.from_user.id, callback.message)


@dp.callback_query(lambda c: c.data == "dashboard_notifications" or
                   bool(c.data and c.data.startswith(("dashboard_done:", "dashboard_history:", "dashboard_notify:"))))
async def handle_dashboard_section(callback: CallbackQuery):
    if not await _is_private_dashboard_callback(callback):
        return
    await answer_callback_safe_once(callback)
    try:
        parts = callback.data.split(":")
        if parts[0] == "dashboard_done" and len(parts) == 2:
            snapshot = await _read_dashboard_snapshot()
            view = live_status_ui.completed_view(snapshot, int(parts[1]))
        elif parts[0] == "dashboard_history" and len(parts) == 2:
            history = await run_db(live_status_repo.notification_history, db, int(parts[1]))
            view = live_status_ui.history_view(*history)
        elif parts[0] in {"dashboard_notify", "dashboard_notifications"}:
            if parts[0] == "dashboard_notify":
                if len(parts) != 3 or parts[1] not in {"success", "errors"} or parts[2] not in {"0", "1"}:
                    raise ValueError("invalid notification callback")
                await run_db(live_status_repo.set_notification, db, parts[1], parts[2] == "1")
            prefs = await run_db(live_status_repo.notification_settings, db)
            view = live_status_ui.settings_view(prefs)
        else:
            raise ValueError("invalid dashboard callback")
    except Exception:
        logger.exception("LIVE_STATUS_SECTION_FAILED")
        view = live_status_ui.View()
        view.line("⚠️ Не удалось открыть раздел. Повторите попытку.")
        view.buttons(("⬅️ Живой статус", "dashboard_home", None), footer=True)
    await _edit_live_status(callback.message, view)


@dp.message(Command("notifications"))
async def handle_notifications_command(message: Message):
    if not await is_admin(message) or message.chat.type != "private":
        return
    await _stop_dashboard_view(message.from_user.id)
    try:
        prefs = await run_db(live_status_repo.notification_settings, db)
        view = live_status_ui.settings_view(prefs)
        msg = await reply_message_safe(message, view.text, parse_mode="HTML", reply_markup=view.keyboard)
        if msg and _rich_live_status_enabled():
            await _edit_live_status(msg, view)
    except Exception:
        logger.exception("LIVE_STATUS_SETTINGS_FAILED")
        await reply_message_safe(message, "⚠️ Не удалось открыть уведомления. Повторите попытку.")


@dp.callback_query(lambda c: c.data == "dashboard_back")
async def handle_dashboard_back(callback: CallbackQuery):
    if not await _is_private_dashboard_callback(callback):
        return

    await answer_callback_safe_once(callback)

    if _dashboard_running(callback.from_user.id, callback.message):
        await _stop_dashboard_view(callback.from_user.id)

    try:
        await edit_message_text_safe(
            message=callback.message,
            text="📋 Главное меню",
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка dashboard_back edit_text: %s", exc)

    await send_message_safe(
        chat_id=callback.message.chat.id,
        text="📋 Главное меню",
        reply_markup=get_main_menu(),
    )

@dp.message(lambda m: m.text == "📜 Список правил")
async def handle_list_rules(message: Message):
    reset_user_state(message.from_user.id if message.from_user else None)
    user_id = message.from_user.id if message.from_user else settings.admin_id
    admin = is_admin_user(user_id)
    tenant_id = await run_db(ensure_user_tenant, user_id)
    result = await run_db(db.get_rule_catalog_page, None if admin else tenant_id,
                          folder_tenant_id=tenant_id)
    if not admin:
        if not result.total:
            await send_message_safe(
                chat_id=message.chat.id, text="Правил пока нет",
                reply_markup=ReplyKeyboardRemove(),
            )
        # The legacy user keyboard retains its Add/Back controls. The SQL
        # catalog uses 10 rows, matching the user_rules_page callback.
        await send_message_safe(
            chat_id=message.chat.id, text="⚙️ Мои правила",
            reply_markup=build_user_rules_keyboard(result),
        )
        return
    if not result.total:
        await show_admin_rule_manager(message, user_id)
        return
    text, markup = rule_catalog_view(result, folder_id=-1, folder_name="", page=0)
    cleanup = await send_message_safe(
        chat_id=message.chat.id, text="📜 Открываю список",
        reply_markup=ReplyKeyboardRemove(),
    )
    await send_message_safe(
        chat_id=message.chat.id, text=text, reply_markup=markup, parse_mode="HTML",
    )
    if cleanup and bot:
        await try_delete_message_safe(message.chat.id, cleanup.message_id)

@dp.callback_query(lambda c: c.data == "rules_back")
async def handle_rules_back(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    await answer_callback_safe_once(callback)

    user_id = callback.from_user.id if callback.from_user else settings.admin_id
    tenant_id = await run_db(ensure_user_tenant, user_id)
    folders = await run_db(db.list_rule_folders, tenant_id)
    total = await run_db(db.count_catalog_rules)
    text, markup = root_view(
        total_rules=total, folders_count=len(folders), admin=True,
    )
    await edit_message_text_safe(
        message=callback.message, text=text, reply_markup=markup, parse_mode="HTML",
    )


@dp.callback_query(lambda c: c.data == "rules_page_info")
async def handle_rules_page_info(callback: CallbackQuery):
    await answer_callback_safe_once(callback)

@dp.callback_query(lambda c: c.data.startswith("rules_page:"))
async def handle_rules_page(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    try:
        _, action, page_raw = parse_callback_parts(callback.data, "rules_page", 3)
        page = int(page_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    await answer_callback_safe_once(callback)

    if action not in {"disable", "enable", "delete", "interval", "next_run", "trigger", "list"}:
        await answer_callback_safe(callback, "Неизвестная страница", show_alert=True)
        return
    active = True if action in {"disable", "trigger"} else False if action == "enable" else None
    rules = await run_db(db.get_rule_catalog_page, page=page, active=active,
                         page_size=CATALOG_PAGE_SIZE if action == "list" else RULES_PAGE_SIZE)

    if action == "disable":
        text = "Список активных правил:"
        markup = rules_inline_keyboard(rules, "disable", page=page)

    elif action == "enable":
        text = "Список выключенных правил:"
        markup = rules_inline_keyboard(rules, "enable", page=page)

    elif action == "delete":
        text = "📜 Список правил:"
        markup = rules_inline_keyboard(rules, "delete", page=page)

    elif action == "interval":
        text = "Выберите правило для изменения интервала:"
        markup = rules_interval_keyboard(rules, page=page)

    elif action == "next_run":
        text = "Выберите правило для переноса следующего поста:"
        markup = rules_next_run_keyboard(rules, page=page)

    elif action == "trigger":
        text = "Выберите правило, для которого нужно отправить следующий пост сейчас:"
        markup = rules_trigger_now_keyboard(rules, page=page)

    elif action == "list":
        text, markup = rule_catalog_view(
            rules, folder_id=-1, folder_name="", page=page,
        )

    await edit_message_text_safe(
        message=callback.message,
        text=text,
        reply_markup=markup,
        parse_mode="HTML",
    )

def build_rule_card_text(row) -> str:
    """
    Универсальный рендер карточки.

    Если в row уже есть snapshot-поля:
    - logical_pending
    - logical_completed
    - logical_total
    - logical_current_position

    то НИКАКИХ дополнительных тяжёлых DB-вызовов не делаем.

    Если этих полей нет — используем fallback на старую логику.
    """
    rule_id = int(row["id"])
    target_title = row["target_title"] or row["target_id"]
    source_title = (
        (row["source_title"] or row["source_id"])
        if "source_title" in row.keys() else row["source_id"]
    )
    source_thread = row["source_thread_id"] if "source_thread_id" in row.keys() else None
    target_thread = row["target_thread_id"] if "target_thread_id" in row.keys() else None
    if source_thread:
        source_title = f"{source_title} (тема {source_thread})"
    if target_thread:
        target_title = f"{target_title} (тема {target_thread})"

    schedule_row = dict(row)
    status_line = f"{build_rule_status_line(row)} · {rule_schedule_label(schedule_row)}"
    wait_line = rule_next_send_label(schedule_row, USER_TZ)
    fixed_times = rule_fixed_times_label(schedule_row)

    processing = int(row["processing"] or 0)
    faulty = int(row["faulty"] or 0)

    has_snapshot = (
        hasattr(row, "keys")
        and "logical_pending" in row.keys()
        and "logical_completed" in row.keys()
        and "logical_total" in row.keys()
        and "logical_current_position" in row.keys()
    )

    if has_snapshot:
        logical_pending = int(row["logical_pending"] or 0)
        completed = int(row["logical_completed"] or 0)
        total = int(row["logical_total"] or 0)
        current_position = row["logical_current_position"]
    else:
        logger.warning(
            "build_rule_card_text: snapshot-поля отсутствуют, используем аварийный fallback, rule_id=%s",
            rule_id,
        )
        try:
            pos_info = db.get_rule_position_info(rule_id)
        except Exception:
            logger.exception("Не удалось получить позицию правила #%s", rule_id)
            pos_info = {"total": 0, "current_position": None, "completed": 0}

        try:
            queue_items = db.get_rule_queue_logical_items(rule_id)
        except Exception:
            logger.exception("Не удалось получить логическую очередь правила #%s", rule_id)
            queue_items = []

        total = int(pos_info.get("total") or 0)
        current_position = pos_info.get("current_position")
        completed = int(pos_info.get("completed") or 0)
        logical_pending = len(queue_items)

    if total <= 0 or current_position is None:
        position_text = "—"
    else:
        position_text = f"{current_position} / {total}"

    mode = (row["mode"] or "repost") if "mode" in row.keys() else "repost"
    caption_mode_line = ""

    if mode == "video":
        clip_seconds = int((row["video_clip_duration_seconds"] if "video_clip_duration_seconds" in row.keys() else None) or 118)
        caption_mode_line = f"🎞 <b>Длина видео:</b> {safe_html(format_duration_ru(clip_seconds))}"

    repost_campaign_line = ""
    if (
        settings.repost_campaign_admin_test_enabled
        and mode == "repost"
    ):
        enabled = bool(row["repost_campaign_enabled"]) if "repost_campaign_enabled" in row.keys() else False
        if enabled:
            try:
                summary = db.get_rule_repost_campaign_summary(rule_id)
                show_seconds = int(row["repost_campaign_show_seconds"] or 0) if "repost_campaign_show_seconds" in row.keys() else 0
                show_seconds_ru = format_campaign_show_seconds_ru(show_seconds)
                targets_active = int((summary or {}).get("targets_active") or 0)
                targets_with_errors = int((summary or {}).get("targets_with_errors") or 0)
                repost_campaign_line = (
                    "\n💰 Рекламная кампания"
                    f"\n⏳ Показ: {safe_html(show_seconds_ru)}"
                    f"\n📣 Каналы: {targets_active} активных / {targets_with_errors} требуют проверки"
                )
            except Exception:
                logger.exception("Не удалось собрать сводку рекламной кампании, rule_id=%s", rule_id)
                repost_campaign_line = "\n💰 Рекламная кампания"

    # Compact presentation reuses the original logical snapshot unchanged.
    # Long channel names remain complete, with natural Telegram line wrapping.
    details = [
        f"📋 <b>ПРАВИЛО #{rule_id}</b>",
        f"📤 <b>Источник:</b> {safe_html(source_title)}",
        f"📥 <b>Получатель:</b> {safe_html(target_title)}",
        "",
        safe_html(status_line),
        f"🕒 Ближайшая отправка: <b>{safe_html(wait_line)}</b>",
        *([f"⏰ График отправки: <b>{safe_html(fixed_times)}</b>"] if fixed_times is not None else []),
        "",
        f"📦 Очередь: <b>{logical_pending}</b>",
        f"⏳ Обработка: <b>{processing}</b>",
        f"✅ Отправлено: <b>{completed}</b>",
        f"⚠️ Ошибки: <b>{faulty}</b>",
        f"📍 Позиция: <b>{safe_html(position_text)}</b>",
    ]
    if caption_mode_line:
        details.append(caption_mode_line)
    if repost_campaign_line:
        details.extend(["", repost_campaign_line.strip()])
    return "\n".join(details)


def build_start_position_text(
    item: dict[str, Any],
    rule_mode: str = "repost",
    preview_method: str | None = None,
) -> str:
    lines = [
        "📍 <b>Выбор точки старта</b>",
        "",
        f"Позиция: {item['position']}",
        "",
        "Листайте кнопками ниже и нажмите <b>«Начать с этого»</b>, когда найдёте нужный пост.",
    ]

    if rule_mode != "video" and preview_method:
        lines.extend([
            "",
            f"Метод предпросмотра: {safe_html(preview_method)}",
        ])

    return "\n".join(lines)

async def send_preview_post(
    bot: Bot,
    chat_id: int,
    item: dict[str, Any],
    rule_mode: str = "repost",
) -> tuple[str, list[int]]:
    """
    Предпросмотр поста без лишнего служебного мусора в video-режиме.
    Возвращает:
    - текст метода предпросмотра
    - список message_id сообщений предпросмотра
    """

    source_chat = item["source_channel"]
    message_ids = item["message_ids"]
    preview_ids: list[int] = []

    # 1. Самый быстрый способ: copy
    try:
        if item["kind"] == "single":
            sent = await copy_message_safe(
                chat_id=chat_id,
                from_chat_id=source_chat,
                message_id=message_ids[0],
            )
            if sent:
                preview_ids.append(sent.message_id)
                return "Быстрый copy", preview_ids
            raise RuntimeError("preview copy returned no message")

        # Для альбома:
        # - в video режиме показываем только первый элемент и без служебной подписи
        # - в repost режиме сохраняем старое поведение с инфо о размере альбома
        sent = await copy_message_safe(
            chat_id=chat_id,
            from_chat_id=source_chat,
            message_id=message_ids[0],
        )
        if not sent:
            raise RuntimeError("preview copy returned no message")
        preview_ids.append(sent.message_id)

        if rule_mode == "video":
            return "Быстрый copy", preview_ids

        info_msg = await send_message_safe(chat_id=chat_id, text=f"📦 Альбом: {len(message_ids)} элементов")
        if info_msg:
            preview_ids.append(info_msg.message_id)
        return f"Быстрый preview (альбом: {len(message_ids)} эл.)", preview_ids

    except Exception as exc:
        logger.warning("Предпросмотр copy не сработал: %s", exc)

    preview_ids = []

    # 2. Запасной способ: forward
    try:
        if item["kind"] == "single":
            sent = await forward_message_safe(
                chat_id=chat_id,
                from_chat_id=source_chat,
                message_id=message_ids[0],
            )
            if sent:
                preview_ids.append(sent.message_id)
                return "Пересылка forward", preview_ids
            raise RuntimeError("preview forward returned no message")

        if rule_mode == "video":
            sent = await forward_message_safe(
                chat_id=chat_id,
                from_chat_id=source_chat,
                message_id=message_ids[0],
            )
            if sent:
                preview_ids.append(sent.message_id)
                return "Пересылка forward", preview_ids
            raise RuntimeError("preview forward returned no message")

        for mid in message_ids:
            sent = await forward_message_safe(
                chat_id=chat_id,
                from_chat_id=source_chat,
                message_id=mid,
            )
            if sent:
                preview_ids.append(sent.message_id)

        return f"Пересылка forward (альбом: {len(preview_ids)} эл.)", preview_ids

    except Exception as exc:
        logger.warning("Предпросмотр forward не сработал: %s", exc)

    preview_ids = []

    # 3. Текстовый fallback
    try:
        raw = item.get("content_json") or "{}"
        payload = json.loads(raw)
        text = payload.get("text") or "(без текста)"

        sent = await send_message_safe(chat_id=chat_id, text=f"⚠️ Не удалось показать медиа.\n\n{text}")
        if sent:
            preview_ids.append(sent.message_id)
        return "Только текст", preview_ids

    except Exception as exc:
        logger.warning("Текстовый предпросмотр не сработал: %s", exc)

    # 4. Аварийный вариант
    sent = await send_message_safe(chat_id=chat_id, text="❌ Не удалось показать предпросмотр поста")
    if sent:
        preview_ids.append(sent.message_id)
    return "Ошибка предпросмотра", preview_ids

async def cleanup_preview_messages(bot: Bot, chat_id: int, preview_message_ids: list[int] | None):
    if not preview_message_ids:
        return

    for msg_id in preview_message_ids:
        try:
            await delete_message_safe(chat_id=chat_id, message_id=msg_id)
        except Exception as exc:
            logger.warning("Не удалось удалить сообщение предпросмотра %s: %s", msg_id, exc)

def build_rule_card_keyboard(
    rule_id: int,
    is_active: bool,
    schedule_mode: str = "interval",
    mode: str = "repost",
) -> InlineKeyboardMarkup:
    """Two-column control grid; same callbacks and role filtering as before."""
    rows: list[list[InlineKeyboardButton]] = []
    if schedule_mode == "fixed":
        rows.append([
            rule_ui_button("🕒 Плавающий", f"set_interval_mode:{rule_id}", style="primary"),
            rule_ui_button("⏰ Фикс. время", f"change_fixed_times:{rule_id}", style="primary"),
        ])
    else:
        rows.append([
            rule_ui_button("📌 Фикс. график", f"change_fixed_times:{rule_id}", style="primary"),
            rule_ui_button("⏱ Интервал", f"change_interval:{rule_id}", style="primary"),
        ])
    rows.append([
        rule_ui_button("🕒 Время", f"change_next_run:{rule_id}", style="primary"),
        rule_ui_button("⚙️ Доп. функции", f"rule_extra_menu:{rule_id}", style="primary"),
    ])
    if mode == "video":
        rows.append([
            rule_ui_button("🎬 Заставки", f"video_intro_menu:{rule_id}", style="primary"),
            rule_ui_button("✍️ Подпись", f"video_caption_menu:{rule_id}", style="primary"),
        ])
    campaign_enabled = mode == "repost" and settings.repost_campaign_admin_test_enabled
    if campaign_enabled:
        rows.append([
            rule_ui_button("💰 Реклама", f"rule_repost_campaign_menu:{rule_id}", style="primary"),
            rule_ui_button("🔄 Обновить", f"rule_refresh:{rule_id}", style="primary"),
        ])
        rows.append([rule_ui_button(
            "⏸ Выключить" if is_active else "▶️ Включить",
            f"disable_rule:{rule_id}" if is_active else f"enable_rule:{rule_id}",
            style="danger" if is_active else "success",
        )])
    else:
        rows.append([
            rule_ui_button("🔄 Обновить", f"rule_refresh:{rule_id}", style="primary"),
            rule_ui_button(
                "⏸ Выключить" if is_active else "▶️ Включить",
                f"disable_rule:{rule_id}" if is_active else f"enable_rule:{rule_id}",
                style="danger" if is_active else "success",
            ),
        ])
    rows.append([
        rule_ui_button("⬅️ К правилам", f"rf:back:{rule_id}", style="primary"),
        rule_ui_button("🏠 Главное меню", "rule_to_main_menu", style="primary"),
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)



def build_rule_extra_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    rule = db.get_rule(rule_id)
    mode = (getattr(rule, "mode", "repost") or "repost").strip().lower()

    rows: list[list[InlineKeyboardButton]] = []

    rows.append([
        InlineKeyboardButton(
            text="🎛 Режим",
            callback_data=f"toggle_rule_mode:{rule_id}",
        )
    ])
    if mode == "video":
        rows.append([
            InlineKeyboardButton(
                text="🎞 Длина видео",
                callback_data=f"rule_video_clip_duration:{rule_id}",
            )
        ])

    if mode == "repost":
        rows.append([
            InlineKeyboardButton(
                text="✍️ Подпись",
                callback_data=f"repost_caption_menu:{rule_id}",
            )
        ])

    rows.extend([
        [
            InlineKeyboardButton(
                text="⚡ Отправить сейчас",
                callback_data=f"trigger_now:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="↪ Начать с номера",
                callback_data=f"start_from_number:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="🔄 Пересканировать",
                callback_data=f"rescan_rule_menu:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="⏪ Откатить",
                callback_data=f"rollback:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="🧾 Логи правила",
                callback_data=f"rule_logs:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="🗑 Удалить",
                callback_data=f"delete_rule:{rule_id}",
            )
        ],
        [
            InlineKeyboardButton(
                text="⬅️ Назад к правилу",
                callback_data=f"rule_card:{rule_id}",
            )
        ],
    ])

    return InlineKeyboardMarkup(inline_keyboard=rows)



def build_caption_mode_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⚡ Обычный",
                    callback_data=f"set_caption_mode_copy_first:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="💎 Премиум",
                    callback_data=f"set_caption_mode_builder_first:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🤖 Автоматический",
                    callback_data=f"set_caption_mode_auto:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Назад",
                    callback_data=f"rule_extra_menu:{rule_id}",
                )
            ],
        ]
    )

def build_video_caption_mode_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⚡ Обычный",
                    callback_data=f"set_video_caption_mode_copy_first:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="💎 Премиум",
                    callback_data=f"set_video_caption_mode_builder_first:{rule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Назад",
                    callback_data=f"video_caption_menu:{rule_id}",
                )
            ],
        ]
    )

def build_rule_input_inline_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="❌ Отмена",
                    callback_data=f"rule_card:{rule_id}",
                )
            ]
        ]
    )

def get_rule_stats_row(rule_id: int):
    """
    Быстрый snapshot только для одной карточки правила.

    Раньше здесь был очень дорогой путь:
    - db.get_rule_stats() по всем правилам
    - потом build_rule_card_text() ещё отдельно дёргал
      get_rule_position_info() и get_rule_queue_logical_items()

    Теперь карточка берётся сразу готовым snapshot'ом из репозитория.
    """
    try:
        return db.get_rule_card_snapshot(rule_id)
    except Exception:
        logger.exception("Не удалось получить snapshot карточки правила #%s", rule_id)
        return None

async def get_rule_stats_row_async(rule_id: int):
    return await run_db(get_rule_stats_row, rule_id)

async def refresh_rule_card_message(
    callback: CallbackQuery,
    rule_id: int,
    *,
    prefix_text: str | None = None,
    force: bool = False,
) -> str:
    """Cache the payload, not the assumption that the card is on screen."""
    if force:
        invalidate_rule_card_cache(rule_id)
    try:
        text, reply_markup, cache_status = await build_rule_card_payload_cached(rule_id)
        if not text or not reply_markup:
            return "error"
        if prefix_text:
            text = f"{prefix_text}\n\n{text}"
        logger.info("RULE_CARD_MESSAGE | rule_id=%s | cache_status=%s", rule_id, cache_status)
        result = await edit_message_text_safe_result(
            message=callback.message, text=text, parse_mode="HTML", reply_markup=reply_markup,
        )
        status = edit_result_status(result)
        return status if status in {"updated", "not_modified"} else "error"
    except Exception as exc:
        logger.exception("RULE_CARD_MESSAGE | failed | rule_id=%s | error=%s", rule_id, exc)
        return "error"


def _save_repost_caption_sync(
    rule_id: int, caption: str | None, entities_json: str | None, admin_id: int,
) -> dict[str, Any]:
    previous = db.get_rule(rule_id)
    ok = db.update_rule_repost_caption(rule_id, caption, entities_json)
    if ok:
        db.log_rule_change(
            event_type="rule_repost_caption_changed",
            rule_id=rule_id, admin_id=admin_id,
            old_value={
                "caption": previous.repost_caption if previous else None,
                "enabled": previous.repost_caption_enabled if previous else False,
            },
            new_value={"caption": caption, "enabled": bool(caption)},
        )
    return {"ok": bool(ok)}


def _save_video_caption_sync(
    rule_id: int,
    caption: str | None,
    entities_json: str | None,
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)
    ok = db.update_rule_video_caption(rule_id, caption, entities_json)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_video_caption_changed",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "video_caption": before_rule.video_caption if before_rule else None,
                "video_caption_entities_json": before_rule.video_caption_entities_json if before_rule else None,
            },
            new_value={
                "video_caption": after_rule.video_caption if after_rule else None,
                "video_caption_entities_json": after_rule.video_caption_entities_json if after_rule else None,
            },
        )

    return {
        "ok": bool(ok),
    }

def _change_next_run_sync(
    rule_id: int,
    next_run_iso: str,
    input_text: str,
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)
    ok = scheduler_service.set_next_run(rule_id, next_run_iso)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_next_run_changed",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "next_run_at": before_rule.next_run_at if before_rule else None,
            },
            new_value={
                "next_run_at": after_rule.next_run_at if after_rule else None,
                "input_local_time": input_text,
            },
        )

    return {
        "ok": bool(ok),
    }

def _change_fixed_times_sync(
    rule_id: int,
    normalized_times: list[str],
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)
    ok = scheduler_service.update_fixed_times(rule_id, normalized_times)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_fixed_times_changed",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "fixed_times": before_rule.fixed_times() if before_rule else [],
            },
            new_value={
                "fixed_times": after_rule.fixed_times() if after_rule else [],
            },
        )

    return {
        "ok": bool(ok),
    }

def _change_interval_sync(
    rule_id: int,
    action: str,
    interval: int,
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)

    if action == "set_interval_mode":
        ok = scheduler_service.update_interval(rule_id, interval, set_interval_mode=True)
        event_type = "rule_set_interval_mode"
        success_text = "✅ Правило переведено в плавающий режим."
    else:
        ok = scheduler_service.update_interval(rule_id, interval, set_interval_mode=False)
        event_type = "rule_interval_changed"
        success_text = "✅ Интервал обновлён."

    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type=event_type,
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "interval": before_rule.interval if before_rule else None,
                "schedule_mode": before_rule.schedule_mode if before_rule else None,
            },
            new_value={
                "interval": after_rule.interval if after_rule else None,
                "schedule_mode": after_rule.schedule_mode if after_rule else None,
            },
        )

    return {
        "ok": bool(ok),
        "success_text": success_text,
    }

def _create_rule_sync(
    choice: dict[str, Any],
    interval: int,
    admin_id: int,
) -> int | None:
    tenant = tenant_service.ensure_tenant_exists(admin_id)
    can_create, reason = limit_service.can_create_rule(int(tenant.get("id") or 1))
    if not can_create:
        logger.warning("Лимит создания правил достигнут | admin_id=%s | tenant_id=%s | reason=%s", admin_id, tenant.get("id"), reason)
        return None

    rule_id = db.add_rule(
        choice["source_id"],
        choice["source_thread_id"],
        choice["target_id"],
        choice["target_thread_id"],
        interval,
        admin_id,
    )

    if rule_id:
        folder_id = consume_new_rule_folder(admin_id)
        if folder_id is not None:
            try:
                db.assign_rules_to_folder(int(tenant.get("id") or 1), [int(rule_id)], folder_id)
            except ValueError as exc:
                logger.warning("RULE_FOLDER_AUTO_ASSIGN_FAILED | rule_id=%s error=%s", rule_id, exc)
        db.log_rule_change(
            event_type="rule_created",
            rule_id=rule_id,
            admin_id=admin_id,
            new_value={
                "source_id": choice["source_id"],
                "source_thread_id": choice["source_thread_id"],
                "target_id": choice["target_id"],
                "target_thread_id": choice["target_thread_id"],
                "interval": interval,
                "schedule_mode": "interval",
            },
        )

    return rule_id

def _enable_rule_sync(
    rule_id: int,
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)
    ok = scheduler_service.activate_with_backfill(rule_id)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_enabled",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "is_active": before_rule.is_active if before_rule else None,
            },
            new_value={
                "is_active": after_rule.is_active if after_rule else True,
            },
        )

    return {
        "ok": bool(ok),
    }

def _toggle_rule_mode_sync(rule_id: int, admin_id: int):
    rule = db.get_rule(rule_id)
    if not rule:
        return {"ok": False, "reason": "rule_not_found"}

    new_mode = "video" if rule.mode == "repost" else "repost"
    ok = db.update_rule_mode(rule_id, new_mode)

    if ok:
        db.log_rule_change(
            event_type="rule_mode_changed",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={"mode": rule.mode},
            new_value={"mode": new_mode},
        )

    return {"ok": ok, "new_mode": new_mode}

def _disable_rule_sync(
    rule_id: int,
    admin_id: int,
) -> dict[str, Any]:
    before_rule = db.get_rule(rule_id)
    ok = db.set_rule_active(rule_id, False)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_disabled",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "is_active": before_rule.is_active if before_rule else None,
            },
            new_value={
                "is_active": after_rule.is_active if after_rule else False,
            },
        )

    return {
        "ok": bool(ok),
        "before_rule": before_rule,
        "after_rule": after_rule,
    }

def _trigger_rule_now_sync(rule_id: int, admin_id: int):
    before_rule = db.get_rule(rule_id)
    ok = scheduler_service.trigger_now(rule_id)
    after_rule = db.get_rule(rule_id)

    if ok:
        db.log_rule_change(
            event_type="rule_triggered_now",
            rule_id=rule_id,
            admin_id=admin_id,
            old_value={
                "next_run_at": before_rule.next_run_at if before_rule else None,
                "is_active": before_rule.is_active if before_rule else None,
            },
            new_value={
                "next_run_at": after_rule.next_run_at if after_rule else None,
                "is_active": after_rule.is_active if after_rule else None,
            },
        )

    return {
        "ok": ok,
    }

def _apply_caption_delivery_mode_sync(rule_id: int, new_mode: str, admin_id: int):
    rule = db.get_rule(rule_id)
    if not rule:
        return {"ok": False, "reason": "rule_not_found"}

    if (getattr(rule, "mode", "repost") or "repost").strip().lower() != "repost":
        return {"ok": False, "reason": "wrong_mode"}

    current_mode = get_rule_caption_mode_value(rule_id)
    new_mode = (new_mode or "auto").strip().lower()

    if new_mode not in {"copy_first", "builder_first", "auto"}:
        return {"ok": False, "reason": "bad_mode"}

    if current_mode == new_mode:
        return {"ok": False, "reason": "same_mode", "current_mode": current_mode}

    ok = db.update_rule_caption_delivery_mode(rule_id, new_mode)
    if not ok:
        return {"ok": False, "reason": "save_failed"}

    db.log_rule_change(
        event_type="rule_caption_delivery_mode_changed",
        rule_id=rule_id,
        admin_id=admin_id,
        old_value={
            "caption_delivery_mode": current_mode,
        },
        new_value={
            "caption_delivery_mode": new_mode,
        },
    )

    return {
        "ok": True,
        "current_mode": current_mode,
        "new_mode": new_mode,
    }

def _apply_video_caption_delivery_mode_sync(
    rule_id: int,
    new_mode: str,
    admin_id: int,
) -> dict[str, Any]:
    rule = db.get_rule(rule_id)
    if not rule:
        return {
            "ok": False,
            "reason": "rule_not_found",
        }

    if (getattr(rule, "mode", "repost") or "repost").strip().lower() != "video":
        return {
            "ok": False,
            "reason": "wrong_mode",
        }

    current_mode = (
        getattr(rule, "video_caption_delivery_mode", "copy_first") or "copy_first"
    ).strip().lower()
    normalized_new_mode = (new_mode or "").strip().lower()

    if normalized_new_mode not in {"copy_first", "builder_first"}:
        return {
            "ok": False,
            "reason": "bad_mode",
        }

    if current_mode == normalized_new_mode:
        return {
            "ok": False,
            "reason": "same_mode",
            "current_mode": current_mode,
            "new_mode": normalized_new_mode,
        }

    ok = db.update_rule_video_caption_delivery_mode(rule_id, normalized_new_mode)
    if not ok:
        return {
            "ok": False,
            "reason": "save_failed",
            "current_mode": current_mode,
            "new_mode": normalized_new_mode,
        }

    db.log_rule_change(
        event_type="rule_video_caption_delivery_mode_changed",
        rule_id=rule_id,
        admin_id=admin_id,
        old_value={
            "video_caption_delivery_mode": current_mode,
        },
        new_value={
            "video_caption_delivery_mode": normalized_new_mode,
        },
    )

    return {
        "ok": True,
        "reason": "saved",
        "current_mode": current_mode,
        "new_mode": normalized_new_mode,
    }

def _build_rule_card_render_sync(rule_id: int, prefix_text: str | None = None) -> dict | None:
    row = get_rule_stats_row(rule_id)
    if not row:
        return None

    text = build_rule_card_text(row)

    if prefix_text:
        text = f"{prefix_text}\n\n{text}"

    reply_markup = build_rule_card_keyboard(
        rule_id,
        bool(row["is_active"]),
        row["schedule_mode"] or "interval",
        row["mode"] or "repost",
    )

    return {
        "text": text,
        "reply_markup": reply_markup,
    }

async def _build_rule_card_render_async(rule_id: int, prefix_text: str | None = None) -> dict | None:
    return await run_db(_build_rule_card_render_sync, rule_id, prefix_text)

async def refresh_rule_card_by_ids(
    *,
    chat_id: int | str,
    message_id: int,
    rule_id: int,
    prefix_text: str | None = None,
    force: bool = False,
) -> str:
    """Render cached data even when returning from a different screen."""
    if force:
        invalidate_rule_card_cache(rule_id)
    text, reply_markup, cache_status = await build_rule_card_payload_cached(rule_id)
    if not text or not reply_markup:
        return "failed"
    if prefix_text:
        text = f"{prefix_text}\n\n{text}"
    logger.info("RULE_CARD_REFRESH | rule_id=%s | cache_status=%s", rule_id, cache_status)
    edit_result = await try_edit_message_text_by_ids_safe(
        chat_id=chat_id, message_id=message_id, text=text,
        parse_mode="HTML", reply_markup=reply_markup,
    )
    if edit_result in {"updated", "not_modified"}:
        return edit_result
    if edit_result == "gone":
        sent = await send_message_safe(
            chat_id=chat_id, text=text, parse_mode="HTML", reply_markup=reply_markup,
        )
        return "resent" if sent else "failed"
    return "failed"


async def refresh_input_prompt_by_ids(
    *,
    chat_id: int | str,
    message_id: int,
    text: str,
    rule_id: int | None = None,
) -> str:
    reply_markup = build_rule_input_inline_keyboard(rule_id) if rule_id else None

    edit_result = await try_edit_message_text_by_ids_safe(
        chat_id=chat_id,
        message_id=message_id,
        text=text,
        reply_markup=reply_markup,
    )

    if edit_result == "updated":
        return "updated"

    if edit_result == "not_modified":
        return "not_modified"

    if edit_result == "failed":
        return "failed"

    if edit_result == "gone":
        try:
            sent = await send_message_safe(
                chat_id=chat_id,
                text=text,
                reply_markup=reply_markup,
            )
            return "resent" if sent else "failed"
        except Exception as exc:
            logger.exception(
                "Не удалось ни обновить, ни отправить input prompt | chat_id=%s | message_id=%s | rule_id=%s | error=%s",
                chat_id,
                message_id,
                rule_id,
                exc,
            )
            return "failed"

    return "failed"

async def notify_callback_error(callback: CallbackQuery, text: str) -> bool:
    """Preserve an alert after ACK; enqueue it if the chat is rate limited."""
    chat = getattr(getattr(callback, "message", None), "chat", None)
    chat_id = getattr(chat, "id", None)
    if chat_id is None or getattr(chat, "type", None) != "private":
        return False
    if ui_policy is not None:
        return ui_policy.notify_after_ack(chat_id=chat_id, text=text)
    return bool(await send_message_safe(chat_id=chat_id, text=text))


async def answer_callback_safe(
    callback: CallbackQuery,
    text: str | None = None,
    show_alert: bool = False,
) -> bool:
    global ui_policy

    if getattr(callback, "_navigation_ack_sent", False):
        if text and show_alert:
            return await notify_callback_error(callback, text)
        return False

    if ui_policy is not None:
        try:
            result = await ui_policy.answer_callback(
                callback,
                text=text,
                show_alert=show_alert,
            )
            return bool(result.ok)
        except Exception as exc:
            logger.exception("UI policy answer_callback failed: %s", exc)
            return False

    try:
        await callback.answer(text=text, show_alert=show_alert)
        return True
    except Exception as exc:
        error_text = str(exc).lower()
        if (
            "query is too old" in error_text
            or "response timeout expired" in error_text
            or "query id is invalid" in error_text
        ):
            logger.warning(
                "callback.answer пропущен: callback устарел. data=%r error=%s",
                callback.data,
                exc,
            )
            return False

        logger.exception(
            "Ошибка callback.answer data=%r: %s",
            callback.data,
            exc,
        )
        return False

async def edit_message_text_safe_result(
    *,
    message,
    text: str,
    reply_markup=None,
    parse_mode: str | None = None,
    disable_web_page_preview: bool | None = None,
) -> UIActionResult:
    global ui_policy

    if ui_policy is None:
        try:
            await message.edit_text(
                text=text,
                reply_markup=reply_markup,
                parse_mode=parse_mode,
                disable_web_page_preview=disable_web_page_preview,
            )
            return UIActionResult(ok=True)
        except Exception as exc:
            if is_message_not_modified_error(exc):
                return UIActionResult(ok=False, skipped=True, reason="message_not_modified")
            logger.exception("edit_message_text_safe fallback failed")
            return UIActionResult(ok=False, skipped=False, reason="unexpected_error", result=exc)

    return await ui_policy.edit_text_from_message(
        message=message,
        text=text,
        reply_markup=reply_markup,
        parse_mode=parse_mode,
        disable_web_page_preview=disable_web_page_preview,
    )


def invalidate_rule_rich_edit_cache(chat_id: int | str, message_id: int) -> None:
    """Tell UIErrorPolicy when a Rich edit bypasses the ordinary text method."""
    if ui_policy is not None:
        ui_policy.invalidate_edit_cache(chat_id=chat_id, message_id=message_id)


async def edit_message_text_safe(
    *,
    message,
    text: str,
    reply_markup=None,
    parse_mode: str | None = None,
    disable_web_page_preview: bool | None = None,
) -> bool:
    result = await edit_message_text_safe_result(
        message=message,
        text=text,
        reply_markup=reply_markup,
        parse_mode=parse_mode,
        disable_web_page_preview=disable_web_page_preview,
    )
    return edit_result_status(result) in {"updated", "not_modified"}


async def send_message_safe(
    *,
    chat_id: int | str,
    text: str,
    reply_markup=None,
    parse_mode: str | None = None,
    disable_web_page_preview: bool | None = None,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is None:
        try:
            send = getattr(bot, "send_message")
            return await send(
                chat_id=chat_id,
                text=text,
                reply_markup=reply_markup,
                parse_mode=parse_mode,
                disable_web_page_preview=disable_web_page_preview,
                message_thread_id=message_thread_id,
            )
        except Exception:
            logger.exception("send_message_safe fallback failed")
            return None

    result = await ui_policy.send_message(
        chat_id=chat_id,
        text=text,
        reply_markup=reply_markup,
        parse_mode=parse_mode,
        disable_web_page_preview=disable_web_page_preview,
        message_thread_id=message_thread_id,
    )
    return result.result if result.ok else None


async def reply_message_safe(
    message: Message,
    text: str,
    reply_markup=None,
    parse_mode: str | None = None,
    disable_web_page_preview: bool | None = None,
):
    return await send_message_safe(
        chat_id=message.chat.id,
        text=text,
        reply_markup=reply_markup,
        parse_mode=parse_mode,
        disable_web_page_preview=disable_web_page_preview,
        message_thread_id=getattr(message, "message_thread_id", None),
    )


async def edit_message_reply_markup_safe(*, message: Message, reply_markup=None) -> bool:
    global ui_policy, bot

    if ui_policy is None:
        try:
            await bot.edit_message_reply_markup(
                chat_id=message.chat.id,
                message_id=message.message_id,
                reply_markup=reply_markup,
            )
            return True
        except Exception as exc:
            if "message is not modified" in str(exc).lower():
                return True
            logger.exception("edit_message_reply_markup_safe fallback failed: %s", exc)
            return False

    result = await ui_policy.edit_message_reply_markup(
        chat_id=message.chat.id,
        message_id=message.message_id,
        reply_markup=reply_markup,
    )
    return edit_result_status(result) in {"updated", "not_modified"}


async def delete_message_safe(
    *,
    chat_id: int | str,
    message_id: int,
) -> bool:
    global ui_policy, bot

    if ui_policy is None:
        try:
            delete_message = getattr(bot, "delete_message")
            await delete_message(chat_id=chat_id, message_id=message_id)
            return True
        except Exception:
            logger.exception("delete_message_safe fallback failed")
            return False

    result = await ui_policy.delete_message(
        chat_id=chat_id,
        message_id=message_id,
    )
    return bool(result.ok)


async def delete_from_message_safe(message) -> bool:
    global ui_policy

    if ui_policy is None:
        try:
            chat_id = message.chat.id
            message_id = message.message_id
            delete_message = getattr(bot, "delete_message")
            await delete_message(chat_id=chat_id, message_id=message_id)
            return True
        except Exception:
            logger.exception("delete_from_message_safe fallback failed")
            return False

    result = await ui_policy.delete_from_message(message=message)
    return bool(result.ok)

def _telegram_error_text(exc: Exception) -> str:
    try:
        return str(exc or "").lower().strip()
    except Exception:
        return ""


def is_message_not_modified_error(exc: Exception) -> bool:
    text = _telegram_error_text(exc)
    return "message is not modified" in text


def is_message_id_invalid_error(exc: Exception) -> bool:
    text = _telegram_error_text(exc)
    return (
        "message_id_invalid" in text
        or "message to edit not found" in text
        or "message can't be edited" in text
        or "message to delete not found" in text
        or "message identifier is not specified" in text
    )


def is_message_not_found_error(exc: Exception) -> bool:
    text = _telegram_error_text(exc)
    return (
        "message to delete not found" in text
        or "message to edit not found" in text
        or "message_id_invalid" in text
    )


async def try_edit_message_text_safe(
    *,
    message,
    text: str,
    parse_mode: str | None = None,
    reply_markup=None,
    disable_web_page_preview: bool | None = None,
) -> str:
    """
    Возвращает:
    - "updated"      -> сообщение реально обновлено
    - "not_modified" -> сообщение живо, но текст/markup не изменились
    - "gone"         -> сообщение уже недоступно / нельзя редактировать
    - "failed"       -> прочая ошибка
    """
    if not message:
        return "gone"
    if ui_policy is not None:
        return await try_edit_message_text_by_ids_safe(
            chat_id=message.chat.id, message_id=message.message_id, text=text,
            parse_mode=parse_mode, reply_markup=reply_markup,
            disable_web_page_preview=disable_web_page_preview,
        )

    try:
        await message.edit_text(
            text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=disable_web_page_preview,
        )
        return "updated"

    except Exception as exc:
        if is_message_not_modified_error(exc):
            return "not_modified"

        if is_message_id_invalid_error(exc) or is_message_not_found_error(exc):
            logger.warning(
                "UI edit skipped: сообщение уже недоступно | chat_id=%s | message_id=%s | error=%s",
                getattr(getattr(message, "chat", None), "id", None),
                getattr(message, "message_id", None),
                exc,
            )
            return "gone"

        logger.exception(
            "UI edit failed | chat_id=%s | message_id=%s | error=%s",
            getattr(getattr(message, "chat", None), "id", None),
            getattr(message, "message_id", None),
            exc,
        )
        return "failed"


async def try_edit_message_text_by_ids_safe(
    *,
    chat_id: int | str,
    message_id: int,
    text: str,
    parse_mode: str | None = None,
    reply_markup=None,
    disable_web_page_preview: bool | None = None,
) -> str:
    """
    Возвращает:
    - "updated"
    - "not_modified"
    - "gone"
    - "failed"
    """
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.edit_text(
            chat_id=chat_id,
            message_id=message_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=disable_web_page_preview,
        )
        return edit_result_status(result)

    try:
        edit_message_text = getattr(bot, "edit_message_text")
        await edit_message_text(
            chat_id=chat_id,
            message_id=message_id,
            text=text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_web_page_preview=disable_web_page_preview,
        )
        return "updated"

    except Exception as exc:
        if is_message_not_modified_error(exc):
            return "not_modified"

        if is_message_id_invalid_error(exc) or is_message_not_found_error(exc):
            logger.warning(
                "UI edit by ids skipped: сообщение уже недоступно | chat_id=%s | message_id=%s | error=%s",
                chat_id,
                message_id,
                exc,
            )
            return "gone"

        logger.exception(
            "UI edit by ids failed | chat_id=%s | message_id=%s | error=%s",
            chat_id,
            message_id,
            exc,
        )
        return "failed"


async def try_delete_message_safe(chat_id: int | str, message_id: int | None) -> bool:
    if not chat_id or not message_id:
        return False

    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.delete_message(
            chat_id=chat_id,
            message_id=message_id,
        )
        return bool(result.ok)

    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
        return True

    except TelegramRetryAfter as exc:
        logger.warning(
            "UI delete retry_after suppressed: chat_id=%s | message_id=%s | retry_after=%s",
            chat_id,
            message_id,
            getattr(exc, "retry_after", None),
        )
        return False

    except Exception as exc:
        if is_message_id_invalid_error(exc) or is_message_not_found_error(exc):
            logger.warning(
                "UI delete skipped: сообщение уже недоступно | chat_id=%s | message_id=%s | error=%s",
                chat_id,
                message_id,
                exc,
            )
            return False

        logger.warning(
            "UI delete failed | chat_id=%s | message_id=%s | error=%s",
            chat_id,
            message_id,
            exc,
        )
        return False

async def send_photo_safe(
    *,
    chat_id: int | str,
    photo,
    caption: str | None = None,
    reply_markup=None,
    parse_mode: str | None = None,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
        return result.result if result.ok else None

    try:
        return await bot.send_photo(
            chat_id=chat_id,
            photo=photo,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
    except TelegramRetryAfter as exc:
        logger.warning(
            "UI send_photo fallback retry_after | chat_id=%s | retry_after=%s",
            chat_id,
            getattr(exc, "retry_after", None),
        )
    except Exception as exc:
        logger.warning("UI send_photo fallback failed | chat_id=%s | error=%s", chat_id, exc)
    return None


async def send_video_safe(
    *,
    chat_id: int | str,
    video,
    caption: str | None = None,
    reply_markup=None,
    parse_mode: str | None = None,
    supports_streaming: bool | None = None,
    duration: int | None = None,
    width: int | None = None,
    height: int | None = None,
    thumbnail=None,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.send_video(
            chat_id=chat_id,
            video=video,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            supports_streaming=supports_streaming,
            duration=duration,
            width=width,
            height=height,
            thumbnail=thumbnail,
            message_thread_id=message_thread_id,
        )
        return result.result if result.ok else None

    kwargs = {
        "chat_id": chat_id,
        "video": video,
        "caption": caption,
        "reply_markup": reply_markup,
        "parse_mode": parse_mode,
        "supports_streaming": supports_streaming,
        "duration": duration,
        "width": width,
        "height": height,
        "thumbnail": thumbnail,
        "message_thread_id": message_thread_id,
    }
    try:
        return await bot.send_video(**{key: value for key, value in kwargs.items() if value is not None})
    except TelegramRetryAfter as exc:
        logger.warning(
            "UI send_video fallback retry_after | chat_id=%s | retry_after=%s",
            chat_id,
            getattr(exc, "retry_after", None),
        )
    except Exception as exc:
        logger.warning("UI send_video fallback failed | chat_id=%s | error=%s", chat_id, exc)
    return None


async def send_document_safe(
    *,
    chat_id: int | str,
    document,
    caption: str | None = None,
    reply_markup=None,
    parse_mode: str | None = None,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.send_document(
            chat_id=chat_id,
            document=document,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
        return result.result if result.ok else None

    try:
        return await bot.send_document(
            chat_id=chat_id,
            document=document,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
    except TelegramRetryAfter as exc:
        logger.warning(
            "UI send_document fallback retry_after | chat_id=%s | retry_after=%s",
            chat_id,
            getattr(exc, "retry_after", None),
        )
    except Exception as exc:
        logger.warning("UI send_document fallback failed | chat_id=%s | error=%s", chat_id, exc)
    return None


async def copy_message_safe(
    *,
    from_chat_id: int | str,
    chat_id: int | str,
    message_id: int,
    caption: str | None = None,
    reply_markup=None,
    parse_mode: str | None = None,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.copy_message(
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
        return result.result if result.ok else None

    try:
        return await bot.copy_message(  # allowlist: raw Bot API только внутри safe-wrapper fallback.
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
            caption=caption,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message_thread_id=message_thread_id,
        )
    except TelegramRetryAfter as exc:
        logger.warning(
            "UI copy fallback retry_after | from_chat_id=%s | chat_id=%s | message_id=%s | retry_after=%s",
            from_chat_id,
            chat_id,
            message_id,
            getattr(exc, "retry_after", None),
        )
    except Exception as exc:
        logger.warning(
            "UI copy fallback failed | from_chat_id=%s | chat_id=%s | message_id=%s | error=%s",
            from_chat_id,
            chat_id,
            message_id,
            exc,
        )
    return None


async def forward_message_safe(
    *,
    from_chat_id: int | str,
    chat_id: int | str,
    message_id: int,
    message_thread_id: int | None = None,
):
    global ui_policy, bot

    if ui_policy is not None:
        result = await ui_policy.forward_message(
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
            message_thread_id=message_thread_id,
        )
        return result.result if result.ok else None

    try:
        return await bot.forward_message(  # allowlist: raw Bot API только внутри safe-wrapper fallback.
            chat_id=chat_id,
            from_chat_id=from_chat_id,
            message_id=message_id,
            message_thread_id=message_thread_id,
        )
    except TelegramRetryAfter as exc:
        logger.warning(
            "UI forward fallback retry_after | from_chat_id=%s | chat_id=%s | message_id=%s | retry_after=%s",
            from_chat_id,
            chat_id,
            message_id,
            getattr(exc, "retry_after", None),
        )
    except Exception as exc:
        logger.warning(
            "UI forward fallback failed | from_chat_id=%s | chat_id=%s | message_id=%s | error=%s",
            from_chat_id,
            chat_id,
            message_id,
            exc,
        )
    return None



async def answer_callback_safe_once(
    callback: CallbackQuery,
    text: str | None = None,
    show_alert: bool = False,
) -> bool:
    if getattr(callback, "_safe_answer_sent", False):
        if text and show_alert:
            return await notify_callback_error(callback, text)
        return False

    ok = await answer_callback_safe(
        callback=callback,
        text=text,
        show_alert=show_alert,
    )

    if ok:
        setattr(callback, "_safe_answer_sent", True)

    return ok

def _state_prompt_ids(state: dict[str, Any]) -> tuple[int | str | None, int | None]:
    prompt_chat_id = state.get("prompt_chat_id")
    prompt_message_id = state.get("prompt_message_id")

    if prompt_chat_id and prompt_message_id:
        return prompt_chat_id, prompt_message_id

    card_chat_id = state.get("card_chat_id")
    card_message_id = state.get("card_message_id")

    if card_chat_id and card_message_id:
        return card_chat_id, card_message_id

    return None, None


async def _finalize_rule_state_input(
    message: Message,
    state: dict[str, Any],
    rule_id: int,
    *,
    prefix_text: str | None = None,
    success_fallback_text: str = "✅ Сохранено",
) -> None:
    """
    Единый SaaS-финализатор для stateful-ввода по карточке правила.

    Что делает:
    - удаляет пользовательский ввод
    - удаляет отдельный prompt, если он не совпадает с карточкой
    - пытается вернуть/обновить карточку правила по её message_id
    - если карточка недоступна, отправляет новую
    """

    await try_delete_message_safe(message.chat.id, message.message_id)

    card_chat_id = state.get("card_chat_id")
    card_message_id = state.get("card_message_id")

    prompt_chat_id = state.get("prompt_chat_id")
    prompt_message_id = state.get("prompt_message_id")

    same_prompt_as_card = (
        prompt_chat_id == card_chat_id
        and prompt_message_id == card_message_id
        and prompt_chat_id is not None
        and prompt_message_id is not None
    )

    if prompt_chat_id and prompt_message_id and not same_prompt_as_card:
        await try_delete_message_safe(prompt_chat_id, prompt_message_id)

    refresh_result = None
    if card_chat_id and card_message_id:
        refresh_result = await refresh_rule_card_by_ids(
            chat_id=card_chat_id,
            message_id=card_message_id,
            rule_id=rule_id,
            prefix_text=prefix_text,
        )

    if refresh_result in ("updated", "not_modified", "resent"):
        return

    row = await get_rule_stats_row_async(rule_id)
    if row:
        await send_message_safe(chat_id=message.chat.id, text=build_rule_card_text(row), parse_mode="HTML", reply_markup=build_rule_card_keyboard(
                rule_id,
                bool(row["is_active"]),
                row["schedule_mode"] or "interval",
                row["mode"] or "repost",
            ))
        return

    await send_message_safe(chat_id=message.chat.id, text=success_fallback_text, reply_markup=get_main_menu())

def _safe_json_loads(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def audit_event_title(event_type: str) -> str:
    mapping = {
        "delivery_started": "🚚 Доставка взята в работу",
        "delivery_sent": "✅ Доставка выполнена",
        "delivery_failed": "❌ Ошибка доставки",
        "delivery_process_exception": "💥 Исключение в обработке доставки",
        "delivery_rolled_back": "⏪ Пост возвращён в очередь",
        "faulty_log_cleared": "🧹 Лог проблемной доставки очищен",

        "rule_created": "➕ Правило создано",
        "rule_deleted": "🗑 Правило удалено",
        "rule_enabled": "▶️ Правило включено",
        "rule_disabled": "⏸ Правило выключено",
        "rule_interval_changed": "⏱ Интервал изменён",
        "rule_next_run_changed": "🕒 Время следующего поста изменено",
        "rule_fixed_times_changed": "📌 Фиксированные времена изменены",
        "rule_set_interval_mode": "🟢 Перевод в плавающий режим",
        "rule_triggered_now": "⚡ Немедленная отправка",
        "rule_mode_changed": "🎛 Режим правила изменён",
        "rule_video_caption_changed": "📝 Подпись видеорежима изменена",
        "rule_caption_delivery_mode_changed": "✍️ Режим подписи изменён",
        "rule_rescan_delivery_archived": "📦 Старая доставка архивирована",
        "rule_start_position_changed": "↪ Стартовая позиция изменена",
    }
    return mapping.get(event_type, "Системное событие")

def _short_time_from_iso(iso_value: str | None) -> str | None:
    if not iso_value:
        return None
    try:
        dt = datetime.fromisoformat(iso_value).astimezone(USER_TZ)
        return dt.strftime("%H:%M")
    except Exception:
        return None

def audit_row_time_local(created_at: Any | None) -> str:
    if not created_at:
        return "??.??.???? ??:??:??"
    try:
        if isinstance(created_at, datetime):
            dt = created_at
        elif isinstance(created_at, (int, float)):
            dt = datetime.fromtimestamp(float(created_at), tz=timezone.utc)
        else:
            dt = datetime.fromisoformat(str(created_at))

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)

        dt = dt.astimezone(USER_TZ)
        return dt.strftime("%d.%m.%Y %H:%M:%S")
    except Exception:
        return "??.??.???? ??:??:??"

def faulty_delivery_time_from_audit(delivery_id: int) -> str:
    rows = db.get_audit_for_delivery(delivery_id, limit=50)

    for row in rows:
        event_type = row["event_type"] or ""
        if event_type in ("delivery_failed", "delivery_process_exception"):
            return audit_row_time_local(row["created_at"])

    return "время не зафиксировано"

def format_audit_details(row) -> list[str]:
    event_type = row["event_type"] or ""
    old_data = _safe_json_loads(row["old_value_json"])
    new_data = _safe_json_loads(row["new_value_json"])
    extra_data = _safe_json_loads(row["extra_json"])
    error_text = (row["error_text"] or "").strip()

    details: list[str] = []

    if event_type == "delivery_started":
        method = extra_data.get("method")
        msg_id = extra_data.get("message_id")
        source = extra_data.get("source_channel")
        target = extra_data.get("target_id")
        schedule_mode = extra_data.get("schedule_mode")

        parts = []
        if method:
            parts.append(str(method))
        if msg_id is not None:
            parts.append(f"msg {msg_id}")
        if source and target:
            parts.append(f"{source} → {target}")
        if schedule_mode:
            parts.append(f"режим: {schedule_mode}")

        if parts:
            details.append("  " + " | ".join(parts))

    elif event_type == "delivery_sent":
        method = extra_data.get("method")
        sent_message_id = extra_data.get("sent_message_id")
        source_message_id = extra_data.get("source_message_id")

        parts = []
        if method:
            parts.append(str(method))
        if source_message_id is not None:
            parts.append(f"src msg {source_message_id}")
        if sent_message_id is not None:
            parts.append(f"dst msg {sent_message_id}")

        if parts:
            details.append("  " + " | ".join(parts))

    elif event_type == "rule_caption_delivery_mode_changed":
        old_mode = old_data.get("caption_delivery_mode")
        new_mode = new_data.get("caption_delivery_mode")

        details.append(
            f"  {caption_delivery_mode_to_text(old_mode)} → {caption_delivery_mode_to_text(new_mode)}"
        )

    elif event_type in {"delivery_failed", "delivery_process_exception"}:
        method = extra_data.get("method")
        msg_id = extra_data.get("source_message_id") or extra_data.get("message_id")

        parts = []
        if method:
            parts.append(str(method))
        if msg_id is not None:
            parts.append(f"msg {msg_id}")

        if parts:
            details.append("  " + " | ".join(parts))
        if error_text:
            details.append(f"  ❌ {describe_delivery_error(error_text).text()}")

    elif event_type == "delivery_rolled_back":
        delivery_id = row["delivery_id"]
        post_id = row["post_id"]

        if delivery_id is not None:
            details.append(f"  Возвращена доставка #{delivery_id}")
        if post_id is not None:
            details.append(f"  Исходный пост #{post_id}")

        details.append("  Будет отправлен повторно")

    elif event_type == "rule_interval_changed":
        old_interval = old_data.get("interval")
        new_interval = new_data.get("interval")
        if old_interval is not None or new_interval is not None:
            details.append(
                f"  {interval_to_text(int(old_interval or 0))} → {interval_to_text(int(new_interval or 0))}"
            )

    elif event_type == "rule_next_run_changed":
        old_run = _short_time_from_iso(old_data.get("next_run_at"))
        new_run = _short_time_from_iso(new_data.get("next_run_at"))
        input_local = new_data.get("input_local_time")

        if old_run or new_run:
            details.append(f"  {old_run or '—'} → {new_run or '—'}")
        if input_local:
            details.append(f"  Введено: {input_local} (UTC+3)")

    elif event_type == "rule_fixed_times_changed":
        old_times = old_data.get("fixed_times") or []
        new_times = new_data.get("fixed_times") or []

        details.append(
            f"  {', '.join(old_times) if old_times else '—'} → {', '.join(new_times) if new_times else '—'}"
        )

    elif event_type == "rule_set_interval_mode":
        old_mode = old_data.get("schedule_mode")
        new_mode = new_data.get("schedule_mode")
        new_interval = new_data.get("interval")

        parts = []
        if old_mode or new_mode:
            parts.append(f"{old_mode or '—'} → {new_mode or '—'}")
        if new_interval is not None:
            parts.append(f"интервал {interval_to_text(int(new_interval))}")

        if parts:
            details.append("  " + " | ".join(parts))

    elif event_type == "rule_triggered_now":
        old_run = _short_time_from_iso(old_data.get("next_run_at"))
        new_run = _short_time_from_iso(new_data.get("next_run_at"))
        if old_run or new_run:
            details.append(f"  {old_run or '—'} → {new_run or '—'}")

    elif event_type == "rule_enabled":
        details.append("  Правило активировано")

    elif event_type == "rule_disabled":
        details.append("  Правило остановлено")

    elif event_type == "rule_created":
        source_id = new_data.get("source_id")
        target_id = new_data.get("target_id")
        interval = new_data.get("interval")

        parts = []
        if source_id and target_id:
            parts.append(f"{source_id} → {target_id}")
        if interval is not None:
            parts.append(f"интервал {interval_to_text(int(interval))}")

        if parts:
            details.append("  " + " | ".join(parts))

    elif event_type == "rule_deleted":
        interval = old_data.get("interval")
        schedule_mode = old_data.get("schedule_mode")
        next_run = _short_time_from_iso(old_data.get("next_run_at"))

        parts = []
        if interval is not None:
            parts.append(f"интервал {interval_to_text(int(interval))}")
        if schedule_mode:
            parts.append(f"режим {schedule_mode}")
        if next_run:
            parts.append(f"следующий пост {next_run}")

        if parts:
            details.append("  " + " | ".join(parts))

    elif error_text:
        details.append(f"  ❌ {describe_delivery_error(error_text).text()}")

    return details

def format_audit_details_html(row) -> list[str]:
    lines = []
    for detail in format_audit_details(row):
        clean = detail.strip()
        if not clean:
            continue

        if clean.startswith("❌ "):
            lines.append(describe_delivery_error(row["error_text"]).html())
        else:
            lines.append(f"  <code>{escape(clean)}</code>")

    return lines

def build_audit_event_block_html(row, include_rule: bool = False) -> str:
    time_part = audit_row_time_local(row["created_at"])
    title = escape(audit_event_title(row["event_type"] or "unknown"))
    raw_status = row["status"] or ""
    status = escape({
        "pending": "ожидает", "processing": "обрабатывается", "sent": "отправлено",
        "faulty": "ошибка", "failed": "ошибка", "done": "завершено",
        "verified": "подтверждено", "accepted": "принято", "retry": "повтор",
        "cancelled": "отменено", "skipped": "пропущено", "success": "успешно",
        "ok": "успешно", "cleared": "очищено", "completed": "завершено",
        "started": "запущено", "postponed": "отложено",
    }.get(raw_status, "состояние не распознано" if raw_status else ""))

    rule_part = ""
    if include_rule and row["rule_id"] is not None:
        rule_part = f" · правило #{row['rule_id']}"

    line = f"• <b>{escape(time_part)}</b> — {title}{escape(rule_part)}"
    if status:
        line += f" [{status}]"

    details = format_audit_details_html(row)
    if details:
        return "\n".join([line] + details)

    return line

def paginate_html_blocks(
    header_html: str,
    blocks: list[str],
    soft_limit: int = TG_TEXT_SOFT_LIMIT,
) -> list[str]:
    pages: list[str] = []
    current = header_html.strip()

    for block in blocks:
        block = block.strip()
        if not block:
            continue

        candidate = f"{current}\n\n{block}" if current else block

        if len(candidate) <= soft_limit:
            current = candidate
            continue

        if current:
            pages.append(current)

        if len(block) <= soft_limit:
            current = f"{header_html.strip()}\n\n{block}" if header_html.strip() else block
        else:
            # Теоретический защитный случай:
            # если один блок сам больше лимита, режем только его.
            chunk_start = 0
            while chunk_start < len(block):
                chunk = block[chunk_start:chunk_start + soft_limit]
                if header_html.strip() and chunk_start == 0:
                    pages.append(f"{header_html.strip()}\n\n{chunk}")
                else:
                    pages.append(chunk)
                chunk_start += soft_limit
            current = header_html.strip()

    if current:
        pages.append(current)

    return pages

def build_system_journal_pages(limit: int = 300, *, category: str = "all") -> list[dict[str, Any]]:
    rows = db.get_recent_audit(limit=limit, category=category)
    if not rows:
        return [{"text": "<b>📊 ЖУРНАЛ СОБЫТИЙ</b>\n\nСобытий не найдено.", "rule_ids": []}]
    header = "<b>📊 ЖУРНАЛ СОБЫТИЙ</b>"
    pages = []
    blocks = []
    rule_ids = set()
    for row in rows:
        block = build_audit_event_block_html(row, include_rule=True)
        if len(block.encode("utf-16-le")) // 2 > 3500:
            # Never cut escaped HTML midway; the rule log remains available.
            block = block.split("\n", 1)[0] + "\n… Подробности в логах правила."
        candidate = "\n\n".join([header, *blocks, block])
        if blocks and (len(blocks) >= 5 or len(candidate.encode("utf-16-le")) // 2 > 3900):
            pages.append({"text": "\n\n".join([header, *blocks]), "rule_ids": sorted(rule_ids)})
            blocks, rule_ids = [], set()
        blocks.append(block)
        if row["rule_id"] is not None:
            rule_ids.add(int(row["rule_id"]))
    if blocks:
        pages.append({"text": "\n\n".join([header, *blocks]), "rule_ids": sorted(rule_ids)})
    return pages


def build_rule_log_pages(rule_id: int, limit: int = 200) -> list[str]:
    rows = db.get_audit_for_rule(rule_id, limit=limit)
    if not rows:
        return [f"<b>🧾 Логи правила #{rule_id}</b>\n\nПока пусто."]

    rows = list(reversed(rows))
    blocks = [build_audit_event_block_html(row, include_rule=False) for row in rows]

    pages = paginate_html_blocks(
        header_html=f"<b>🧾 ЛОГИ ПРАВИЛА #{rule_id}</b>",
        blocks=blocks,
    )

    return list(reversed(pages))


def clamp_page(page: int, total_pages: int) -> int:
    if total_pages <= 0:
        return 0
    return max(0, min(page, total_pages - 1))

def parse_callback_parts(data: str, expected_prefix: str, expected_len: int) -> list[str]:
    parts = data.split(":")

    if len(parts) != expected_len:
        raise ValueError(f"Invalid callback format: {data}")

    if parts[0] != expected_prefix:
        raise ValueError(f"Unexpected callback prefix: {data}")

    return parts

def build_system_journal_inline_keyboard(
    page: int, total_pages: int, *, category: str = "all", rule_ids: list[int] | None = None,
) -> InlineKeyboardMarkup:
    filters = (("Все", "all"), ("Ошибки", "errors"),
               ("Публикации", "publications"), ("Действия", "admin"))
    rows = [[InlineKeyboardButton(text=("✓ " if category == key else "") + title,
                                 callback_data=f"syslog_filter:{key}")
             for title, key in filters[:2]],
            [InlineKeyboardButton(text=("✓ " if category == key else "") + title,
                                 callback_data=f"syslog_filter:{key}")
             for title, key in filters[2:]]]
    for rule_id in rule_ids or []:
        rows.append([InlineKeyboardButton(text=f"📂 Правило #{rule_id}", callback_data=f"rule_card:{rule_id}")])
    if total_pages > 1:
        nav = []
        if page:
            nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"syslog_page:{category}:{page-1}"))
        nav.append(InlineKeyboardButton(text=f"{page+1}/{total_pages}", callback_data="syslog_page_info"))
        if page < total_pages - 1:
            nav.append(InlineKeyboardButton(text="➡️", callback_data=f"syslog_page:{category}:{page+1}"))
        rows.append(nav)
    rows.extend([
        [InlineKeyboardButton(text="🔄 Обновить", style="primary", callback_data=f"syslog_refresh:{category}:{page}")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="syslog_back")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_rule_logs_inline_keyboard(rule_id: int, page: int, total_pages: int) -> InlineKeyboardMarkup:
    nav_row: list[InlineKeyboardButton] = []

    if total_pages > 1:
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(text="⬅️", callback_data=f"rule_logs_page:{rule_id}:{page-1}")
            )

        nav_row.append(
            InlineKeyboardButton(text=f"{page+1}/{total_pages}", callback_data="rule_logs_page_info")
        )

        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(text="➡️", callback_data=f"rule_logs_page:{rule_id}:{page+1}")
            )

    rows = []
    if nav_row:
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="🔄 Обновить", callback_data=f"rule_logs_refresh:{rule_id}:{page}")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к правилу", callback_data=f"rule_card:{rule_id}")])

    return InlineKeyboardMarkup(inline_keyboard=rows)

def build_faulty_inline_keyboard(
    page: int, total_pages: int, delivery_id: int | None = None,
    *, rule_id: int | None = None,
) -> InlineKeyboardMarkup:
    nav_row: list[InlineKeyboardButton] = []

    if total_pages > 1:
        if page > 0:
            nav_row.append(
                InlineKeyboardButton(text="⬅️", callback_data=f"faulty_page:{page-1}")
            )

        nav_row.append(
            InlineKeyboardButton(text=f"{page+1}/{total_pages}", callback_data="faulty_page_info")
        )

        if page < total_pages - 1:
            nav_row.append(
                InlineKeyboardButton(text="➡️", callback_data=f"faulty_page:{page+1}")
            )

    rows = []

    if delivery_id is not None:
        if rule_id is not None:
            rows.append([
                InlineKeyboardButton(text="📂 Открыть правило", callback_data=f"rule_card:{rule_id}", style="primary"),
            ])
        rows.append([
            InlineKeyboardButton(text="🧹 Очистить ошибку", callback_data=f"faulty_clear:{delivery_id}:{page}"),
        ])

    if nav_row:
        rows.append(nav_row)

    rows.append([InlineKeyboardButton(text="🔄 Обновить", callback_data=f"faulty_refresh:{page}")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="faulty_back")])

    return InlineKeyboardMarkup(inline_keyboard=rows)

def build_start_from_number_input_keyboard(rule_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="⬅️ Назад к правилу",
                    callback_data=f"rule_card:{rule_id}",
                )
            ]
        ]
    )

def build_start_position_keyboard(rule_id: int, position: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="⬅️ Предыдущий", callback_data=f"startpos_prev:{rule_id}:{position}"),
                InlineKeyboardButton(text="➡️ Следующий", callback_data=f"startpos_next:{rule_id}:{position}"),
            ],
            [
                InlineKeyboardButton(text="✅ Начать с этого", callback_data=f"startpos_apply:{rule_id}:{position}"),
            ],
            [
                InlineKeyboardButton(text="❌ Отмена", callback_data=f"startpos_cancel:{rule_id}"),
            ],
        ]
    )

def invalidate_preview_cache(rule_id: int | None = None) -> None:
    if rule_id is None:
        preview_queue_cache.clear()
        return
    preview_queue_cache.pop(rule_id, None)


def get_preview_queue_items(rule_id: int) -> list[dict[str, Any]]:
    now_ts = datetime.now(timezone.utc).timestamp()
    cached = preview_queue_cache.get(rule_id)

    if cached:
        created_ts = cached.get("created_ts", 0)
        if now_ts - created_ts <= PREVIEW_CACHE_TTL_SECONDS:
            return cached["items"]

    items = db.get_rule_queue_logical_items(rule_id)
    preview_queue_cache[rule_id] = {
        "created_ts": now_ts,
        "items": items,
    }
    return items

async def get_preview_queue_items_async(rule_id: int) -> list[dict[str, Any]]:
    return await run_db(get_preview_queue_items, rule_id)

async def get_preview_item_by_position_async(rule_id: int, position: int) -> dict[str, Any] | None:
    return await run_db(get_preview_item_by_position, rule_id, position)

async def get_preview_item_shifted_async(rule_id: int, current_position: int, shift: int) -> dict[str, Any] | None:
    return await run_db(get_preview_item_shifted, rule_id, current_position, shift)

def get_preview_item_by_position(rule_id: int, position: int) -> dict[str, Any] | None:
    items = get_preview_queue_items(rule_id)
    if not items:
        return None

    position = max(1, min(position, len(items)))
    return items[position - 1]


def get_preview_item_shifted(rule_id: int, current_position: int, shift: int) -> dict[str, Any] | None:
    items = get_preview_queue_items(rule_id)
    if not items:
        return None

    new_position = current_position + shift
    new_position = max(1, min(new_position, len(items)))
    return items[new_position - 1]

def build_faulty_pages(limit: int = 200) -> list[dict[str, Any]]:
    rows = db.get_faulty_deliveries(limit=limit)
    if not rows:
        return [{
            "text": "✅ Проблемных доставок нет",
            "delivery_id": None,
            "rule_id": None,
        }]

    rows = list(reversed(rows))
    pages: list[dict[str, Any]] = []

    for row in rows:
        src = row["source_title"] or row["source_channel"]
        tgt = row["target_title"] or row["target_id"]

        if row["source_thread_id"]:
            src = f"{src} (тема {row['source_thread_id']})"
        if row["target_thread_id"]:
            tgt = f"{tgt} (тема {row['target_thread_id']})"

        status_label, error_type = classify_faulty_row(row)
        error = describe_delivery_error(row["error_text"])
        created_at_text = faulty_delivery_time_from_created_at(row["fault_created_at"] or row["created_at"])
        if created_at_text == "дата неизвестна":
            created_at_text = faulty_delivery_time_from_created_at(row["created_at"])

        text = (
            f"<b>⚠️ ПРОБЛЕМНАЯ ДОСТАВКА</b>\n\n"
            f"<b>Правило #{row['rule_id']}</b> · {escape(status_label)}\n"
            f"🕒 {escape(created_at_text)}\n\n"
            f"📤 <b>Источник</b>\n{escape(str(src)[:180])}\n"
            f"📥 <b>Получатель</b>\n{escape(str(tgt)[:180])}\n\n"
            f"📌 <b>{escape(error_type)}</b>\n"
            f"Сообщение: <code>{row['message_id']}</code> · Попыток: {row['attempt_count']}\n\n"
            f"{error.html()}"
        )

        pages.append({
            "text": text,
            "delivery_id": int(row["id"]),
            "rule_id": int(row["rule_id"]),
        })

    return list(reversed(pages))

def classify_faulty_row(row) -> tuple[str, str]:
    try:
        created_dt = datetime.fromisoformat(str(row["fault_created_at"] or row["created_at"]))
        if created_dt.tzinfo is None:
            created_dt = created_dt.replace(tzinfo=timezone.utc)
        now_dt = datetime.now(timezone.utc)
        age_minutes = (now_dt - created_dt).total_seconds() / 60
    except Exception:
        age_minutes = 999999

    same_error_count = int(row["same_error_count"] or 1)

    if same_error_count >= 3:
        status_label = f"🔁 Повторяющаяся ({same_error_count})"
    elif age_minutes <= 120:
        status_label = "🆕 Новая"
    else:
        status_label = "💤 Старая"

    error_type = describe_delivery_error(row["error_text"]).title

    return status_label, error_type

def faulty_delivery_time_from_created_at(created_at: str | datetime | None) -> str:
    if not created_at:
        return "дата неизвестна"

    try:
        dt = created_at if isinstance(created_at, datetime) else datetime.fromisoformat(
            str(created_at).strip().replace("Z", "+00:00")
        )
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(USER_TZ).strftime("%d.%m.%Y %H:%M")
    except (ValueError, TypeError, OverflowError):
        return "дата неизвестна"

def _build_intro_handlers_context() -> IntroHandlersContext:
    return IntroHandlersContext(
        db=db,
        settings=settings,
        logger=logger,
        user_states=user_states,
        run_db=run_db,
        is_admin=is_admin,
        is_admin_callback=is_admin_callback,
        is_admin_user=_is_admin_user,
        ensure_rule_callback_access=ensure_rule_callback_access,
        answer_callback_safe=answer_callback_safe,
        answer_callback_safe_once=answer_callback_safe_once,
        edit_message_text_safe=edit_message_text_safe,
        send_message_safe=send_message_safe,
        send_photo_safe=send_photo_safe,
        send_video_safe=send_video_safe,
        try_delete_message_safe=try_delete_message_safe,
        get_rule_stats_row_async=get_rule_stats_row_async,
        build_rule_card_text=build_rule_card_text,
        build_rule_card_keyboard=build_rule_card_keyboard,
        filter_user_rule_card_keyboard=_filter_user_rule_card_keyboard,
        invalidate_rule_card_cache=invalidate_rule_card_cache,
        cancel_reply_markup_for_user=_cancel_reply_markup_for_user,
    )


intro_handlers_ctx = _build_intro_handlers_context()
register_intro_handlers(dp, intro_handlers_ctx)

@dp.callback_query(lambda c: (
    c.data.startswith("repost_caption_menu:")
    or c.data.startswith("user_rule_repost_caption:")
    or c.data.startswith("caption_mode_menu:")
    or c.data.startswith("user_rule_caption_mode:")
))
async def handle_repost_caption_menu(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except (IndexError, ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    state = user_states.get(callback.from_user.id, {})
    if state.get("action") == "repost_caption" and state.get("rule_id") == rule_id:
        reset_user_state(callback.from_user.id)
    rule = await run_db(db.get_rule, rule_id)
    if not rule or (getattr(rule, "mode", "repost") or "repost") != "repost":
        await answer_callback_safe(callback, "Режим доступен только для репоста", show_alert=True)
        return
    edited = await edit_message_text_safe(
        message=callback.message,
        text=await run_db(build_repost_caption_menu_text, rule_id),
        reply_markup=await run_db(build_repost_caption_menu_keyboard, rule_id),
        parse_mode="HTML",
    )
    if not edited:
        await answer_callback_safe_once(callback, "Не удалось открыть меню подписи", show_alert=True)
        return
    await answer_callback_safe_once(callback, "Открыто")


@dp.callback_query(lambda c: c.data.startswith("repost_caption_edit:"))
async def handle_repost_caption_edit(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except (IndexError, ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    rule = await run_db(db.get_rule, rule_id)
    if not rule or rule.mode != "repost":
        await answer_callback_safe(callback, "Правило репоста не найдено", show_alert=True)
        return
    cancel = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="❌ Отмена", callback_data=f"repost_caption_menu:{rule_id}")
    ]])
    edited = await edit_message_text_safe(
        message=callback.message,
        text=(
            "✏️ <b>Изменение подписи репостов</b>\n\n"
            f"Правило #{rule_id}\n\n"
            "Отправьте новый текст одним сообщением (до 1024 символов).\n"
            "Оформление и premium emoji сохраняются в режиме 💎 Премиум.\n\n"
            "Для возврата оригинальной подписи используйте «Выключить» или «Очистить»."
        ),
        parse_mode="HTML",
        reply_markup=cancel,
    )
    if not edited:
        await answer_callback_safe_once(callback, "Не удалось открыть ввод", show_alert=True)
        return
    user_states[callback.from_user.id] = {
        "action": "repost_caption",
        "rule_id": rule_id,
        "prompt_chat_id": callback.message.chat.id,
        "prompt_message_id": callback.message.message_id,
    }
    await answer_callback_safe_once(callback)


@dp.callback_query(lambda c: c.data.startswith("repost_caption_toggle:"))
async def handle_repost_caption_toggle(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except (IndexError, ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    previous = await run_db(db.get_rule, rule_id)
    if not previous or previous.mode != "repost":
        await answer_callback_safe(callback, "Правило репоста не найдено", show_alert=True)
        return
    new_value = not bool(previous.repost_caption_enabled)
    if not await run_db(db.set_rule_repost_caption_enabled, rule_id, new_value):
        await answer_callback_safe(callback, "Сначала задайте подпись", show_alert=True)
        return
    await run_db(
        db.log_rule_change, event_type="rule_repost_caption_toggled",
        rule_id=rule_id, admin_id=callback.from_user.id,
        old_value={"enabled": bool(previous.repost_caption_enabled)},
        new_value={"enabled": new_value},
    )
    invalidate_rule_card_cache(rule_id)
    await edit_message_text_safe(
        message=callback.message,
        text=await run_db(build_repost_caption_menu_text, rule_id),
        reply_markup=await run_db(build_repost_caption_menu_keyboard, rule_id),
        parse_mode="HTML",
    )
    await answer_callback_safe_once(callback, "Включена" if new_value else "Оригинал восстановлен")


@dp.callback_query(lambda c: c.data.startswith("repost_caption_clear:"))
async def handle_repost_caption_clear(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except (IndexError, ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    previous = await run_db(db.get_rule, rule_id)
    if not previous or previous.mode != "repost":
        await answer_callback_safe(callback, "Правило репоста не найдено", show_alert=True)
        return
    if not await run_db(db.update_rule_repost_caption, rule_id, None, None):
        await answer_callback_safe(callback, "Не удалось очистить подпись", show_alert=True)
        return
    await run_db(
        db.log_rule_change, event_type="rule_repost_caption_cleared",
        rule_id=rule_id, admin_id=callback.from_user.id,
        old_value={"caption": previous.repost_caption, "enabled": previous.repost_caption_enabled},
        new_value={"caption": None, "enabled": False},
    )
    invalidate_rule_card_cache(rule_id)
    await edit_message_text_safe(
        message=callback.message,
        text=await run_db(build_repost_caption_menu_text, rule_id),
        reply_markup=await run_db(build_repost_caption_menu_keyboard, rule_id),
        parse_mode="HTML",
    )
    await answer_callback_safe_once(callback, "Оригинальная подпись восстановлена")


@dp.callback_query(lambda c: c.data.startswith("repost_caption_mode_menu:"))
async def handle_repost_caption_mode_menu(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except (IndexError, ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    rule = await run_db(db.get_rule, rule_id)
    if not rule or rule.mode != "repost":
        await answer_callback_safe(callback, "Правило репоста не найдено", show_alert=True)
        return
    await edit_message_text_safe(
        message=callback.message,
        text=await run_db(build_repost_caption_mode_menu_text, rule_id),
        reply_markup=build_repost_caption_mode_keyboard(rule_id),
        parse_mode="HTML",
    )
    await answer_callback_safe_once(callback)


@dp.callback_query(lambda c: c.data.startswith("set_repost_caption_mode_"))
async def handle_repost_caption_mode_select(callback: CallbackQuery):
    try:
        value, rule_id_raw = callback.data.rsplit(":", 1)
        rule_id = int(rule_id_raw)
        mode = value.removeprefix("set_repost_caption_mode_")
    except (ValueError, AttributeError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if mode not in {"copy_first", "builder_first"}:
        await answer_callback_safe(callback, "Неизвестный режим", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    previous = await run_db(db.get_rule, rule_id)
    if not previous or previous.mode != "repost":
        await answer_callback_safe(callback, "Правило репоста не найдено", show_alert=True)
        return
    if not await run_db(db.update_rule_repost_caption_delivery_mode, rule_id, mode):
        await answer_callback_safe(callback, "Не удалось сохранить режим", show_alert=True)
        return
    await run_db(
        db.log_rule_change, event_type="rule_repost_caption_mode_changed",
        rule_id=rule_id, admin_id=callback.from_user.id,
        old_value={"mode": previous.repost_caption_delivery_mode},
        new_value={"mode": mode},
    )
    invalidate_rule_card_cache(rule_id)
    await edit_message_text_safe(
        message=callback.message,
        text=await run_db(build_repost_caption_mode_menu_text, rule_id),
        reply_markup=build_repost_caption_mode_keyboard(rule_id),
        parse_mode="HTML",
    )
    await answer_callback_safe_once(callback, "Режим сохранён")


@dp.callback_query(lambda c: c.data.startswith("video_caption_menu:") or c.data.startswith("user_rule_caption:"))
async def handle_video_caption_menu(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    if not rule:
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return

    if (getattr(rule, "mode", "repost") or "repost").strip().lower() != "video":
        await answer_callback_safe(
            callback,
            "Раздел подписи доступен только в видеорежиме",
            show_alert=True,
        )
        return

    try:
        await edit_message_text_safe(
            message=callback.message,
            text = await run_db(build_video_caption_menu_text, rule_id),
            reply_markup=build_video_caption_menu_keyboard(rule_id),
            parse_mode="HTML",
        )
    except Exception as exc:
        if "message is not modified" in str(exc).lower():
            await answer_callback_safe_once(callback, "Уже открыто")
            return
        logger.exception("Ошибка handle_video_caption_menu: %s", exc)
        await answer_callback_safe(callback, "Не удалось открыть меню", show_alert=True)
        return

    await answer_callback_safe_once(callback)

async def _validate_video_caption_emoji(caption, entities_json, *, user_id):
    # The sender uses the same account. Its transport wrapper provides the
    # established upload limits; the validation service never runs in a
    # production publication intent.
    client = sender_service.telethon if sender_service is not None else None
    return await video_emoji_validator.validate(
        client, db, settings.video_emoji_validation_chat_id, caption, entities_json,
        user_id=user_id,
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("video_caption_validate:"))
async def handle_video_caption_validate(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":", 1)[1])
    except (AttributeError, IndexError, ValueError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    if rule is None or getattr(rule, "mode", None) != "video":
        await answer_callback_safe(callback, "Правило видео не найдено", show_alert=True)
        return
    user_id = callback.from_user.id if callback.from_user else 0
    state_before = user_states.get(user_id)
    await answer_callback_safe_once(callback)
    result = await _validate_video_caption_emoji(
        rule.video_caption, rule.video_caption_entities_json, user_id=user_id,
    )
    latest = await run_db(db.get_rule, rule_id)
    if latest is None or (
        latest.video_caption, latest.video_caption_entities_json
    ) != (rule.video_caption, rule.video_caption_entities_json):
        text = "⚠️ Подпись изменилась во время проверки. Повторите проверку."
    else:
        text = format_validation_result(result)
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    if user_states.get(user_id) is not state_before:
        return
    # A separate result cannot overwrite a newer edit prompt or menu even
    # if another callback changes the screen while the Telegram RPC awaits.
    if callback.message is not None:
        await send_message_safe(
            chat_id=callback.message.chat.id,
            text=f"Правило #{rule_id} — проверка подписи\n\n{text}",
            parse_mode=None,
        )


@dp.callback_query(lambda c: c.data.startswith("video_caption_mode_menu:"))
async def handle_video_caption_mode_menu(callback: CallbackQuery):
    """Open the two video caption-formatting choices in the current message."""
    try:
        rule_id = int(callback.data.split(":", 1)[1])
    except (AttributeError, IndexError, ValueError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    if rule is None:
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return
    if (getattr(rule, "mode", "repost") or "repost").strip().lower() != "video":
        await answer_callback_safe(
            callback, "Режим подписи доступен только для видео", show_alert=True
        )
        return

    try:
        menu_text = await run_db(build_video_caption_mode_menu_text, rule_id)
        edited = await edit_message_text_safe(
            message=callback.message,
            text=menu_text,
            parse_mode="HTML",
            reply_markup=build_video_caption_mode_keyboard(rule_id),
        )
        if not edited:
            await answer_callback_safe(
                callback, "Не удалось открыть режим подписи", show_alert=True
            )
            return
    except Exception:
        logger.exception("Ошибка меню режима подписи видео rule_id=%s", rule_id)
        await answer_callback_safe(
            callback, "Не удалось открыть режим подписи", show_alert=True
        )
        return

    await answer_callback_safe_once(callback)


@dp.callback_query(lambda c: c.data.startswith("video_caption_edit:"))
async def handle_video_caption_edit(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    edited = await edit_message_text_safe(
        message=callback.message,
        text=(
            "📝 <b>Изменение подписи видео</b>\n\n"
            f"Правило #{rule_id}\n\n"
            "Отправьте новый текст подписи одним сообщением.\n\n"
            "Если хотите убрать подпись полностью — нажмите кнопку очистки в предыдущем меню."
        ),
        parse_mode="HTML",
        reply_markup=build_rule_input_inline_keyboard(rule_id),
    )

    if not edited:
        await answer_callback_safe_once(callback, "Не удалось открыть ввод подписи", show_alert=True)
        return

    user_states[callback.from_user.id] = {
        "action": "video_caption",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
        "prompt_chat_id": callback.message.chat.id,
        "prompt_message_id": callback.message.message_id,
    }

    await answer_callback_safe_once(callback)

@dp.callback_query(lambda c: c.data.startswith("video_caption_clear:"))
async def handle_video_caption_clear(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    revision = _VideoCaptionRevision()
    video_caption_revisions[rule_id] = revision
    # Invalidate every pending caption input for this rule before waiting
    # for an already-submitted save. Other rules and UI flows stay untouched.
    for actor_id, state in tuple(user_states.items()):
        if state.get("action") == "video_caption" and state.get("rule_id") == rule_id:
            reset_user_state(actor_id)
    save_lock = video_caption_save_locks.setdefault(rule_id, asyncio.Lock())
    async with save_lock:
        if not await ensure_rule_callback_access(callback, rule_id):
            return
        before_rule = await run_db(db.get_rule, rule_id)
        if video_caption_revisions.get(rule_id) is not revision:
            await answer_callback_safe_once(callback, "Очистка отменена: поступила новая подпись")
            return
        ok = await _finish_caption_write(db.update_rule_video_caption, rule_id, None, None)
        if ok:
            invalidate_rule_card_cache(rule_id)
            await run_db(
                db.log_rule_change,
                event_type="rule_video_caption_cleared",
                rule_id=rule_id,
                admin_id=callback.from_user.id,
                old_value={
                    "video_caption": before_rule.video_caption if before_rule else None,
                },
                new_value={
                    "video_caption": None,
                },
            )

    if ok:
        menu_text = await run_db(build_video_caption_menu_text, rule_id)
        if video_caption_revisions.get(rule_id) is revision:
            await edit_message_text_safe(
                message=callback.message,
                text=menu_text,
                parse_mode="HTML",
                reply_markup=build_video_caption_menu_keyboard(rule_id),
            )
        await answer_callback_safe_once(callback, "Очищено")
    else:
        await answer_callback_safe(callback, "Ошибка при очистке", show_alert=True)

@dp.callback_query(lambda c: c.data.startswith("rule_card:"))
async def handle_rule_card(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    state = user_states.get(callback.from_user.id if callback.from_user else 0, {})
    if state.get("state") == "awaiting_video_clip_duration" and state.get("flow") == "rule_video_clip_duration":
        reset_user_state(callback.from_user.id if callback.from_user else 0)

    if state.get("action") == "video_caption" and state.get("rule_id") == rule_id:
        reset_user_state(callback.from_user.id if callback.from_user else 0)

    # отвечаем мгновенно
    await answer_callback_safe_once(callback)

    result = await refresh_rule_card_for_actor(callback, rule_id)
    if result not in {"updated", "not_modified", "resent"}:
        await answer_callback_safe_once(callback, "❌ Не удалось открыть карточку", show_alert=True)

@dp.callback_query(lambda c: c.data == "rule_to_main_menu")
async def handle_rule_to_main_menu(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    await answer_callback_safe_once(callback)

    await try_delete_message_safe(callback.message.chat.id, callback.message.message_id)

    await send_message_safe(
        chat_id=callback.message.chat.id,
        text="📋 Главное меню",
        reply_markup=get_main_menu(),
    )

@dp.callback_query(lambda c: c.data.startswith("rule_extra_menu:"))
async def handle_rule_extra_menu(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await answer_callback_safe_once(callback)

    try:
        rule = await run_db(db.get_rule, rule_id)
        if not rule:
            await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
            return
        user_id = callback.from_user.id if callback.from_user else 0
        tenant_id = await run_db(db.get_rule_tenant_id, rule_id)
        folders = await run_db(db.get_rule_folder_map, tenant_id)
        entry = folders.get(rule_id)
        text, markup = additional_functions_view(
            rule_id=rule_id,
            target_title=str(rule.target_title or rule.target_id),
            mode=str(rule.mode or "repost"),
            folder_name=entry["name"] if entry else None,
            admin=_is_admin_user(user_id),
        )
        await edit_message_text_safe(
            message=callback.message, text=text,
            reply_markup=markup, parse_mode="HTML",
        )
    except Exception as exc:
        if "message is not modified" in str(exc).lower():
            return
        logger.exception("Ошибка открытия доп. функций rule_id=%s: %s", rule_id, exc)


def _should_answer_new_message_for_callback(callback: CallbackQuery) -> bool:
    message = getattr(callback, "message", None)
    if not message:
        return True
    return not bool(getattr(message, "text", None))


def _build_repost_campaign_handlers_context() -> RepostCampaignHandlersContext:
    return RepostCampaignHandlersContext(
        db=db,
        settings=settings,
        logger=logger,
            saved_post_album_buffer=saved_post_album_buffer,
        run_db=run_db,
        get_bot=lambda: bot,
        get_telethon_client=lambda: telethon_client,
        ensure_rule_callback_access=ensure_rule_callback_access,
        is_admin_callback=is_admin_callback,
        answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
        answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
        edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
        send_message_safe=send_message_safe,
        send_document_safe=send_document_safe,
        invalidate_rule_card_cache=invalidate_rule_card_cache,
        reset_user_state=reset_user_state,
        user_states=user_states,
        should_answer_new_message_for_callback=_should_answer_new_message_for_callback,
    )

def _build_repost_campaign_runtime() -> RepostCampaignRuntimeService:
    return build_repost_campaign_runtime_from_context(
        _build_repost_campaign_handlers_context()
    )

campaign_handlers_ctx = _build_repost_campaign_handlers_context()
register_repost_campaign_message_handlers(dp, campaign_handlers_ctx)


@dp.callback_query(lambda c: c.data.startswith("rule_video_clip_duration:"))
async def handle_rule_video_clip_duration(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    rule = await run_db(db.get_rule, rule_id)
    if not rule:
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return
    if (getattr(rule, "mode", "repost") or "repost").strip().lower() != "video":
        await answer_callback_safe(callback, "Эта настройка доступна только для режима Видеоредактор", show_alert=True)
        return
    user_states[callback.from_user.id] = {
        "state": "awaiting_video_clip_duration",
        "flow": "rule_video_clip_duration",
        "rule_id": rule_id,
        "return_to": "rule_card",
    }
    current = int(getattr(rule, "video_clip_duration_seconds", None) or 118)
    logger.info("VIDEO_CLIP_DURATION_UI_OPEN | rule_id=%s | admin_id=%s | current=%s", rule_id, callback.from_user.id, current)
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text=(
            "🎞 Длина видео\n\n"
            f"Правило #{rule_id}\n"
            f"Текущая длина: {format_duration_ru(current)}\n\n"
            "Эта настройка управляет только куском из исходного видео.\n"
            "Заставка добавляется отдельно и не меняется.\n\n"
            "Введите новую длину:\n• 60\n• 1:30\n• 2:00\n\n"
            "Допустимо: от 10 сек до 10 мин."
        ),
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад к правилу", callback_data=f"rule_card:{rule_id}")]]),
    )


async def _apply_caption_delivery_mode(
    callback: CallbackQuery,
    rule_id: int,
    new_mode: str,
) -> None:
    result = await run_db(
        _apply_caption_delivery_mode_sync,
        rule_id,
        new_mode,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )

    reason = result.get("reason")
    current_mode = result.get("current_mode")
    saved_mode = result.get("new_mode") or (new_mode or "auto").strip().lower()

    if not result.get("ok"):
        if reason == "rule_not_found":
            await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
            return

        if reason == "wrong_mode":
            await answer_callback_safe(callback, "Это доступно только для режима репоста", show_alert=True)
            return

        if reason == "bad_mode":
            await answer_callback_safe(callback, "Некорректный режим", show_alert=True)
            return

        if reason == "same_mode":
            await answer_callback_safe(
                callback,
                f"Уже выбран режим: {caption_delivery_mode_to_text(current_mode)}",
            )
            return

        if reason == "save_failed":
            await answer_callback_safe(callback, "Не удалось сохранить режим", show_alert=True)
            return

        await answer_callback_safe(callback, "Не удалось сохранить режим", show_alert=True)
        return

    menu_text = await run_db(build_caption_mode_text, saved_mode)

    try:
        edited = await edit_message_text_safe(
            message=callback.message,
            text=menu_text,
            reply_markup=build_caption_mode_keyboard(rule_id),
            parse_mode="HTML",
        )

        if not edited:
            await send_message_safe(
                chat_id=callback.message.chat.id,
                text=menu_text,
                reply_markup=build_caption_mode_keyboard(rule_id),
                parse_mode="HTML",
            )
    except Exception as exc:
        if "message is not modified" in str(exc).lower():
            await answer_callback_safe(
                callback,
                f"Режим уже: {caption_delivery_mode_to_text(saved_mode)}",
            )
            return

        logger.exception("Ошибка применения режима подписи rule_id=%s: %s", rule_id, exc)
        await answer_callback_safe(callback, "Не удалось обновить меню", show_alert=True)
        return

    await answer_callback_safe_once(
        callback,
        f"Сохранено: {caption_delivery_mode_to_text(saved_mode)}",
    )

async def _apply_video_caption_delivery_mode(
    callback: CallbackQuery,
    rule_id: int,
    new_mode: str,
) -> None:
    result = await run_db(
        _apply_video_caption_delivery_mode_sync,
        rule_id,
        new_mode,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )

    reason = result.get("reason")
    current_mode = result.get("current_mode")
    saved_mode = result.get("new_mode") or (new_mode or "copy_first").strip().lower()

    if not result.get("ok"):
        if reason == "rule_not_found":
            await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
            return

        if reason == "wrong_mode":
            await answer_callback_safe(callback, "Для репоста это недоступно", show_alert=True)
            return

        if reason == "bad_mode":
            await answer_callback_safe(callback, "Некорректный режим", show_alert=True)
            return

        if reason == "same_mode":
            await answer_callback_safe(
                callback,
                f"Уже выбран режим: {video_caption_delivery_mode_to_text(current_mode)}",
            )
            return

        if reason == "save_failed":
            await answer_callback_safe(callback, "Не удалось сохранить режим", show_alert=True)
            return

        await answer_callback_safe(callback, "Не удалось сохранить режим", show_alert=True)
        return

    menu_text = await run_db(build_video_caption_mode_menu_text, rule_id)

    try:
        edited = await edit_message_text_safe(
            message=callback.message,
            text=menu_text,
            reply_markup=build_video_caption_mode_keyboard(rule_id),
            parse_mode="HTML",
        )

        if not edited:
            await send_message_safe(
                chat_id=callback.message.chat.id,
                text=menu_text,
                reply_markup=build_video_caption_mode_keyboard(rule_id),
                parse_mode="HTML",
            )
    except Exception as exc:
        if "message is not modified" in str(exc).lower():
            await answer_callback_safe(
                callback,
                f"Режим уже: {video_caption_delivery_mode_to_text(saved_mode)}",
            )
            return

        logger.exception("Ошибка применения video caption mode rule_id=%s: %s", rule_id, exc)
        await answer_callback_safe(callback, "Не удалось обновить меню", show_alert=True)
        return

    await answer_callback_safe_once(
        callback,
        f"Сохранено: {video_caption_delivery_mode_to_text(saved_mode)}",
    )

@dp.callback_query(lambda c: c.data.startswith("set_caption_mode_copy_first:"))
async def handle_set_caption_mode_copy_first_repost(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await _apply_caption_delivery_mode(callback, rule_id, "copy_first")


@dp.callback_query(lambda c: c.data.startswith("set_caption_mode_builder_first:"))
async def handle_set_caption_mode_builder_first_repost(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await _apply_caption_delivery_mode(callback, rule_id, "builder_first")


@dp.callback_query(lambda c: c.data.startswith("set_caption_mode_auto:"))
async def handle_set_caption_mode_auto_repost(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await _apply_caption_delivery_mode(callback, rule_id, "auto")

@dp.callback_query(lambda c: c.data.startswith("set_video_caption_mode_copy_first:"))
async def handle_set_caption_mode_copy_first(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await _apply_video_caption_delivery_mode(callback, rule_id, "copy_first")


@dp.callback_query(lambda c: c.data.startswith("set_video_caption_mode_builder_first:"))
async def handle_set_caption_mode_builder_first(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await _apply_video_caption_delivery_mode(callback, rule_id, "builder_first")


@dp.callback_query(lambda c: c.data.startswith("rule_refresh:"))
async def handle_rule_refresh(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    # отвечаем сразу, пока callback живой
    await answer_callback_safe_once(callback)

    result = await refresh_rule_card_for_actor(callback, rule_id)
    if result not in {"updated", "not_modified", "resent"}:
        await answer_callback_safe_once(callback, "❌ Не удалось обновить карточку", show_alert=True)

@dp.callback_query(lambda c: c.data == "rule_to_list")
async def handle_rule_to_list(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    await answer_callback_safe_once(callback)

    rules = await run_db(db.get_rule_catalog_page)
    text, keyboard = rule_catalog_view(
        rules, folder_id=-1, folder_name="", page=0,
    )
    await edit_message_text_safe(
        message=callback.message, text=text,
        reply_markup=keyboard, parse_mode="HTML",
    )

@dp.callback_query(lambda c: c.data.startswith("start_from_number:") or c.data.startswith("user_rule_start_from:"))
async def handle_start_from_number(callback: CallbackQuery):
    try:
        _, rule_id_raw = parse_callback_parts(callback.data, "start_from_number", 2)
        rule_id = int(rule_id_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    user_states[callback.from_user.id] = {
        "action": "start_from_number_wait_value",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
    }

    await edit_message_text_safe(
        message=callback.message,
        text=(
            f"↪ <b>Выбор точки старта</b>\n\n"
            f"Правило #{rule_id}\n\n"
            f"Введите примерный номер позиции, с которой хотите начать.\n\n"
            f"Например: <b>50</b>"
        ),
        parse_mode="HTML",
        reply_markup=build_start_from_number_input_keyboard(rule_id),
    )
    await answer_callback_safe(callback)

@dp.callback_query(lambda c: c.data.startswith("rollback:") or c.data.startswith("user_rule_rollback:") or c.data.startswith("rollback_execute:"))
async def rollback_handler(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    if not (callback.data or "").startswith("rollback_execute:"):
        is_admin = _is_admin_user(callback.from_user.id if callback.from_user else None)
        await answer_callback_safe_once(callback)
        await edit_message_text_safe(
            message=callback.message,
            text=(
                f"⚠️ <b>ОТКАТ ПРАВИЛА #{rule_id}</b>\n\n"
                "⏪ Последняя отправленная логическая публикация будет возвращена "
                "в очередь. Альбом обрабатывается как единая публикация.\n\n"
                "🔻 Подтвердите действие или вернитесь в настройки."
            ),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [rule_ui_button("⏪ Подтвердить откат", f"rollback_execute:{rule_id}", style="danger")],
                [rule_ui_button("⬅️ Отмена", f"{'rule_extra_menu' if is_admin else 'user_rule_extra'}:{rule_id}")],
            ]),
        )
        return

    result = await run_db(
        db.rollback_last_delivery,
        rule_id=rule_id,
        admin_id=callback.from_user.id if callback.from_user else settings.admin_id,
    )

    if not result:
        await answer_callback_safe(
            callback,
            "❌ Нет отправленного логического поста для отката",
            show_alert=True,
        )
        return

    invalidate_preview_cache(rule_id)
    await ensure_rule_workers()

    kind = result.get("kind") or "single"
    rolled_back_count = int(result.get("rolled_back_count") or 0)
    position = result.get("position")

    if kind == "album":
        human_kind = f"альбом ({rolled_back_count} эл.)"
    elif kind == "video_single":
        human_kind = "видео"
    else:
        human_kind = "пост"

    prefix_text = (
        f"⏪ Откат выполнен.\n"
        f"Возвращён в очередь: {human_kind}"
        + (f"\nПредыдущая логическая позиция: {position}" if position is not None else "")
    )

    await answer_callback_safe_once(callback, "Откат выполнен")

    invalidate_rule_card_cache(rule_id)
    await refresh_rule_card_for_actor(
        callback,
        rule_id,
        prefix_text=prefix_text,
    )

@dp.callback_query(lambda c: c.data.startswith("rule_logs:"))
async def handle_rule_logs(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    await answer_callback_safe_once(callback)

    pages = await run_db(build_rule_log_pages, rule_id, 200)
    page = 0
    total_pages = len(pages)

    try:
        await edit_message_text_safe(
            message=callback.message,
            text=pages[page],
            reply_markup=build_rule_logs_inline_keyboard(rule_id, page, total_pages),
            parse_mode="HTML",
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка handle_rule_logs: %s", exc)

@dp.callback_query(lambda c: c.data == "rule_logs_page_info")
async def handle_rule_logs_page_info(callback: CallbackQuery):
    await answer_callback_safe_once(callback)

@dp.callback_query(lambda c: c.data.startswith("rule_logs_page:"))
async def handle_rule_logs_page(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    try:
        _, rule_id_raw, page_raw = parse_callback_parts(callback.data, "rule_logs_page", 3)
        rule_id = int(rule_id_raw)
        page = int(page_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    await answer_callback_safe_once(callback)

    pages = await run_db(build_rule_log_pages, rule_id, 200)
    total_pages = len(pages)
    page = clamp_page(page, total_pages)

    try:
        await edit_message_text_safe(
            message=callback.message,
            text=pages[page],
            reply_markup=build_rule_logs_inline_keyboard(rule_id, page, total_pages),
            parse_mode="HTML",
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка handle_rule_logs_page: %s", exc)

@dp.callback_query(lambda c: c.data.startswith("rule_logs_refresh:"))
async def handle_rule_logs_refresh(callback: CallbackQuery):
    if not await is_admin_callback(callback):
        return

    try:
        _, rule_id_raw, page_raw = parse_callback_parts(callback.data, "rule_logs_refresh", 3)
        rule_id = int(rule_id_raw)
        page = int(page_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    await answer_callback_safe_once(callback)

    pages = await run_db(build_rule_log_pages, rule_id, 200)
    total_pages = len(pages)
    page = clamp_page(page, total_pages)

    try:
        await edit_message_text_safe(
            message=callback.message,
            text=pages[page],
            reply_markup=build_rule_logs_inline_keyboard(rule_id, page, total_pages),
            parse_mode="HTML",
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка handle_rule_logs_refresh: %s", exc)

@dp.callback_query(lambda c: c.data.startswith("rescan_rule_menu:") or c.data.startswith("user_rule_rescan:"))
async def handle_rescan_rule_menu(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    if not rule:
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return

    source_name = rule.source_title or rule.source_id
    if rule.source_thread_id:
        source_name = f"{source_name} (тема {rule.source_thread_id})"

    try:
        await edit_message_text_safe(
            message=callback.message,
            text=(
                f"🔄 Пересканировать правило #{rule_id}\n\n"
                f"Источник: {source_name}\n\n"
                f"Выбери режим:\n"
                f"• ♻️ Сохранить позицию — пересканировать источник и попытаться сохранить текущую точку старта\n"
                f"• 🆕 Начать заново — пересканировать источник и начать публикацию с первого поста"
            ),
            reply_markup=build_rescan_rule_keyboard(rule_id),
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            logger.exception("Ошибка handle_rescan_rule_menu: %s", exc)

    await answer_callback_safe_once(callback)

@dp.callback_query(lambda c: (c.data or "").startswith("rescan_rule_fresh:"))
async def handle_rescan_rule_fresh(callback: CallbackQuery):
    try:
        rule_id = int((callback.data or "").split(":")[1])
    except (TypeError, ValueError, IndexError):
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    actor_id = callback.from_user.id if callback.from_user else None
    if actor_id is None:
        await answer_callback_safe(callback, "Не удалось определить пользователя", show_alert=True)
        return
    token = secrets.token_urlsafe(12)
    if not await run_db(db.issue_rule_rescan_confirmation, rule_id, actor_id, token):
        await answer_callback_safe(callback, "Пересканирование уже выполняется", show_alert=True)
        return
    await answer_callback_safe_once(callback)
    text = (
        f"🆕 Начать заново: правило #{rule_id}\n\n"
        "История источника будет перечитана. Новые посты добавятся, "
        "удалённые исключатся. Публикация начнётся с первого поста.\n\n"
        "Ранее отправленные посты могут быть опубликованы повторно."
    )
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Подтвердить новый цикл",
                              callback_data=f"rescan_rule_fresh_confirm:{rule_id}:{token}")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data=f"rescan_rule_menu:{rule_id}")],
    ])
    edited = bool(callback.message) and await edit_message_text_safe(
        message=callback.message, text=text, reply_markup=keyboard,
    )
    if not edited:
        await send_message_safe(
            chat_id=callback.message.chat.id if callback.message else actor_id,
            text=text, reply_markup=keyboard,
        )


@dp.callback_query(lambda c: (c.data or "").startswith("rescan_rule_fresh_confirm:"))
async def handle_rescan_rule_fresh_confirm(callback: CallbackQuery):
    try:
        parts = (callback.data or "").split(":")
        if len(parts) != 3 or not parts[2]:
            raise ValueError("missing confirmation token")
        rule_id = int(parts[1])
        token = parts[2]
    except (TypeError, ValueError, IndexError):
        await answer_callback_safe(callback, "Подтверждение устарело. Откройте новый цикл заново.", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    actor_id = callback.from_user.id if callback.from_user else None
    if actor_id is None or not await run_db(
        db.consume_rule_rescan_confirmation, rule_id, actor_id, token,
    ):
        await answer_callback_safe(
            callback, "Подтверждение уже использовано или истекло. Откройте новый цикл.", show_alert=True,
        )
        return
    await answer_callback_safe_once(callback)
    if callback.message is None:
        return

    task_key = _rule_ui_task_key("rescan", rule_id)
    started = _schedule_rule_ui_task(
        task_key,
        _run_rescan_rule_fresh_job(
            rule_id=rule_id,
            chat_id=callback.message.chat.id,
            message_id=callback.message.message_id,
            admin_id=callback.from_user.id if callback.from_user else settings.admin_id,
        ),
    )

    if not started:
        await send_message_safe(
            chat_id=callback.message.chat.id,
            text=f"⏳ Пересканирование правила #{rule_id} уже выполняется",
        )
        return


@dp.callback_query(lambda c: (c.data or "").startswith("rescan_rule_keep:"))
async def handle_rescan_rule_keep(callback: CallbackQuery):
    try:
        rule_id = int((callback.data or "").split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    await answer_callback_safe_once(callback)

    task_key = _rule_ui_task_key("rescan", rule_id)
    started = _schedule_rule_ui_task(
        task_key,
        _run_rescan_rule_keep_job(
            rule_id=rule_id,
            chat_id=callback.message.chat.id,
            message_id=callback.message.message_id,
            admin_id=callback.from_user.id if callback.from_user else settings.admin_id,
        ),
    )

    if not started:
        await send_message_safe(
            chat_id=callback.message.chat.id,
            text=f"⏳ Пересканирование правила #{rule_id} уже выполняется",
        )
        return


@dp.callback_query(lambda c: c.data.startswith("change_interval:") or c.data.startswith("user_rule_interval:"))
async def handle_change_interval_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    await answer_callback_safe_once(callback)

    prompt = await send_message_safe(chat_id=callback.message.chat.id, text=f"Введите новый интервал (в секундах) для правила #{rule_id}.", reply_markup=build_rule_input_inline_keyboard(rule_id))
    if not prompt:
        return

    user_states[callback.from_user.id] = {
        "action": "change_interval",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
        "prompt_chat_id": prompt.chat.id,
        "prompt_message_id": prompt.message_id,
    }

@dp.callback_query(lambda c: c.data.startswith("change_next_run:") or c.data.startswith("user_rule_time:"))
async def handle_change_next_run_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    prompt = await send_message_safe(chat_id=callback.message.chat.id, text=f"Введите новое время следующего поста для правила #{rule_id}.\n\n"
        f"Формат: HH:MM\n"
        f"Время указывается по UTC+3.", reply_markup=build_rule_input_inline_keyboard(rule_id))
    if not prompt:
        return

    user_states[callback.from_user.id] = {
        "action": "change_next_run",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
        "prompt_chat_id": prompt.chat.id,
        "prompt_message_id": prompt.message_id,
    }

    await answer_callback_safe(callback)

@dp.callback_query(lambda c: c.data.startswith("change_fixed_times:") or c.data.startswith("user_rule_fixed_times:"))
async def handle_change_fixed_times_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    await answer_callback_safe_once(callback)

    prompt = await send_message_safe(chat_id=callback.message.chat.id, text=f"Введите фиксированные времена для правила #{rule_id}.\n\n"
        f"Формат: 11:20, 23:20\n"
        f"Можно указать одно или несколько времён через запятую.\n"
        f"Время указывается по UTC+3.", reply_markup=build_rule_input_inline_keyboard(rule_id))
    if not prompt:
        return

    user_states[callback.from_user.id] = {
        "action": "change_fixed_times",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
        "prompt_chat_id": prompt.chat.id,
        "prompt_message_id": prompt.message_id,
    }

@dp.callback_query(lambda c: c.data.startswith("set_interval_mode:"))
async def handle_set_interval_mode_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    await answer_callback_safe_once(callback)

    prompt = await send_message_safe(chat_id=callback.message.chat.id, text=f"Введите новый интервал в секундах для правила #{rule_id}.\n\n"
        f"Например: 3600", reply_markup=build_rule_input_inline_keyboard(rule_id))
    if not prompt:
        return

    user_states[callback.from_user.id] = {
        "action": "set_interval_mode",
        "rule_id": rule_id,
        "card_chat_id": callback.message.chat.id,
        "card_message_id": callback.message.message_id,
        "prompt_chat_id": prompt.chat.id,
        "prompt_message_id": prompt.message_id,
    }

@dp.callback_query(lambda c: c.data.startswith("user_rule_schedule_mode:"))
async def handle_user_rule_schedule_mode_callback(callback: CallbackQuery):
    try:
        _, rule_id_raw, mode = callback.data.split(":")
        rule_id = int(rule_id_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return

    if mode == "interval":
        redirected = callback.model_copy(update={"data": f"set_interval_mode:{rule_id}"})
        await handle_set_interval_mode_callback(redirected)
        return
    if mode == "fixed":
        redirected = callback.model_copy(update={"data": f"change_fixed_times:{rule_id}"})
        await handle_change_fixed_times_callback(redirected)
        return
    await answer_callback_safe(callback, "Неизвестный режим расписания", show_alert=True)

@dp.callback_query(lambda c: c.data.startswith("trigger_now:") or c.data.startswith("user_rule_send_now:"))
async def handle_trigger_now_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    result = await run_db(
        _trigger_rule_now_sync,
        rule_id,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )
    ok = result["ok"]

    if ok:
        await answer_callback_safe_once(callback, "⚡ Поставлено на немедленную отправку")

        await ensure_rule_workers()
        invalidate_rule_card_cache(rule_id)
        await refresh_rule_card_for_actor(
            callback,
            rule_id,
            prefix_text="⚡ Следующий пост поставлен на немедленную отправку.",
        )
    else:
        await answer_callback_safe_once(
            callback,
            "❌ Не удалось запустить правило сейчас",
            show_alert=True,
        )
        await edit_message_text_safe(
            message=callback.message,
            text="❌ Не удалось запустить правило сейчас. Проверь, что правило активно.",
        )

@dp.callback_query(lambda c: c.data.startswith("disable_rule:"))
async def handle_disable_rule_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return
    await answer_callback_safe_once(callback)

    result = await run_db(
        _disable_rule_sync,
        rule_id,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )
    ok = result["ok"]

    if ok:
        await ensure_rule_workers()
        invalidate_rule_card_cache(rule_id)
        await refresh_rule_card_for_actor(
            callback,
            rule_id,
            prefix_text=(
                "✅ Правило выключено.\n"
                "Текущая обработка, если уже началась, будет завершена до конца.\n"
                "Новые посты браться не будут до повторного включения."
            ),
        )
    else:
        await edit_message_text_safe(
            message=callback.message,
            text="❌ Не удалось отключить правило",
        )

@dp.callback_query(lambda c: c.data.startswith("user_rule_toggle:"))
async def handle_user_rule_toggle_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    if not rule:
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return

    redirected = callback.model_copy(
        update={"data": f"{'disable_rule' if bool(getattr(rule, 'is_active', False)) else 'enable_rule'}:{rule_id}"}
    )
    if bool(getattr(rule, "is_active", False)):
        await handle_disable_rule_callback(redirected)
    else:
        await handle_enable_rule_callback(redirected)

@dp.callback_query(lambda c: c.data.startswith("toggle_rule_mode:") or c.data.startswith("user_rule_switch_mode:"))
async def handle_toggle_rule_mode(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    result = await run_db(
        _toggle_rule_mode_sync,
        rule_id,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )

    ok = result.get("ok", False)
    reason = result.get("reason")
    new_mode = result.get("new_mode")

    if reason == "rule_not_found":
        await answer_callback_safe(callback, "Правило не найдено", show_alert=True)
        return

    if not ok:
        await answer_callback_safe(callback, "Ошибка смены режима", show_alert=True)
        return

    await answer_callback_safe_once(
        callback,
        "🎬 Видеоредактор включён" if new_mode == "video" else "🔁 Репост включён",
    )

    invalidate_rule_card_cache(rule_id)
    await refresh_rule_card_for_actor(
        callback,
        rule_id,
        prefix_text=(
            "🎬 Видеоредактор включён"
            if new_mode == "video"
            else "🔁 Репост включён"
        ),
    )

@dp.callback_query(lambda c: c.data.startswith("enable_rule:"))
async def handle_enable_rule_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    result = await run_db(
        _enable_rule_sync,
        rule_id,
        callback.from_user.id if callback.from_user else settings.admin_id,
    )
    ok = result["ok"]

    if ok:
        await answer_callback_safe_once(callback, "✅ Правило включено")

        await ensure_rule_workers()

        invalidate_rule_card_cache(rule_id)
        await refresh_rule_card_for_actor(
            callback,
            rule_id,
            prefix_text="✅ Правило включено.",
        )
    else:
        await answer_callback_safe_once(callback, "❌ Не удалось включить правило", show_alert=True)
        await refresh_rule_card_for_actor(
            callback, rule_id,
            prefix_text="❌ Правило не включено. Если пересканирование прервано, завершите его через существующее меню пересканирования.",
        )

@dp.callback_query(lambda c: c.data.startswith("delete_rule:") or c.data.startswith("user_rule_delete:") or c.data.startswith("delete_rule_execute:"))
async def handle_delete_rule_callback(callback: CallbackQuery):
    try:
        rule_id = int(callback.data.split(":")[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    if not (callback.data or "").startswith("delete_rule_execute:"):
        is_admin = _is_admin_user(callback.from_user.id if callback.from_user else None)
        await answer_callback_safe_once(callback)
        await edit_message_text_safe(
            message=callback.message,
            text=(
                f"⚠️ <b>УДАЛЕНИЕ ПРАВИЛА #{rule_id}</b>\n\n"
                "🗑 Будут удалены правило и его связанные данные. "
                "Восстановить это действие через папку невозможно.\n\n"
                "❗ Убедитесь, что выбрали правильный номер."
            ),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [rule_ui_button("🗑 Да, удалить правило", f"delete_rule_execute:{rule_id}", style="danger")],
                [rule_ui_button("⬅️ Отмена", f"{'rule_extra_menu' if is_admin else 'user_rule_extra'}:{rule_id}")],
            ]),
        )
        return

    ok = await run_db(
        db.delete_rule_with_audit,
        rule_id=rule_id,
        admin_id=callback.from_user.id if callback.from_user else settings.admin_id,
    )

    if ok:
        await answer_callback_safe_once(callback, "✅ Правило удалено")
        await ensure_rule_workers()
        await edit_message_text_safe(
            message=callback.message,
            text=(
                f"✅ <b>ПРАВИЛО #{rule_id} УДАЛЕНО</b>\n\n"
                "📂 Остальные правила и папки не затронуты.\n"
                "⬅️ Вернитесь к прежнему списку."
            ),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [rule_ui_button("⬅️ К списку правил", f"rf:back:{rule_id}")],
            ]),
        )
    else:
        await answer_callback_safe_once(callback, "❌ Не удалось удалить правило", show_alert=True)
        await edit_message_text_safe(
            message=callback.message,
            text=(
                f"❌ Не удалось удалить правило #{rule_id}.\n\n"
                "Повторите операцию из дополнительных функций либо вернитесь к списку."
            ),
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [rule_ui_button("⬅️ К списку правил", f"rf:back:{rule_id}")],
            ]),
        )

@dp.message(
    lambda m: (
        m.chat.type == "private"
        and m.from_user is not None
        and user_states.get(m.from_user.id) is not None
        and not is_reaction_auth_state(user_states, m.from_user.id)
        and not is_reaction_account_reactions_input_state(user_states, m.from_user.id)
        and user_states.get(m.from_user.id, {}).get("action") not in {"admin_billing_rate_input", "admin_billing_usd_price_input", "admin_fixed_price_input"}
        and (m.text is not None or user_states.get(m.from_user.id, {}).get("state") == "awaiting_repost_campaign_saved_post"
             or (m.caption is not None and user_states.get(m.from_user.id, {}).get("action") == "video_caption"))
        and not is_menu_navigation_text(m.text)
        and (m.text or "").strip() not in {"📺 Канал", "👥 Группа с темой", "📤 Источник", "📥 Получатель"}
        and not (m.text or "").startswith("Удалить ")
        and not (m.text or "").startswith("📤 ")
        and not (m.text or "").startswith("📥 ")
        and (
            not (m.text or "").strip().startswith("-100")
            or user_states.get(m.from_user.id, {}).get("action") in {"awaiting_user_channel_id", "awaiting_user_channel_thread_id", "awaiting_repost_campaign_targets_list"}
        )
    )
)
async def handle_stateful_private_inputs(message: Message):
    user_id = message.from_user.id if message.from_user else None
    if is_reaction_auth_state(user_states, user_id) or is_reaction_account_reactions_input_state(user_states, user_id):
        return
    state = _get_user_state(user_id)
    if not state:
        return

    action = state.get("action")
    if action == "video_caption":
        # Claim this input before the first await. A later message invalidates
        # an older validation even when both use the same edit prompt.
        if message.message_id <= int(state.get("caption_input_message_id") or 0):
            return
        state = {**state, "caption_input_message_id": message.message_id}
        user_states[user_id] = state
        revision = _VideoCaptionRevision()
        video_caption_revisions[state["rule_id"]] = revision
    text = (message.text or "").strip()

    if await handle_vip_scheduled_post_material_message(campaign_handlers_ctx, message):
        return

    if await handle_repost_campaign_stateful_private_input(campaign_handlers_ctx, message, state, text):
        return
    if state.get("state") == "awaiting_video_clip_duration" and state.get("flow") == "rule_video_clip_duration":
        if not await is_admin(message):
            return
        rule_id = int(state.get("rule_id") or 0)
        parsed = parse_video_clip_duration_input(text)
        if parsed is None:
            logger.info("VIDEO_CLIP_DURATION_INPUT_INVALID | rule_id=%s | admin_id=%s | raw=%s", rule_id, user_id, text)
            await reply_message_safe(message, "❌ Не удалось распознать длительность.\n\nВведите число секунд, например:\n60\n\nИли формат минуты:секунды:\n1:30\n2:00")
            return
        if parsed < 10:
            await reply_message_safe(message, "❌ Минимальная длина видео — 10 секунд.\nВведите значение от 10 секунд до 10 минут.")
            return
        if parsed > 600:
            await reply_message_safe(message, "❌ Максимальная длина видео — 10 минут.\nВведите значение от 10 секунд до 10 минут.")
            return
        if not is_video_clip_duration_in_bounds(parsed):
            await reply_message_safe(message, "❌ Введите значение от 10 секунд до 10 минут.")
            return
        before = await run_db(db.get_rule, rule_id)
        old_value = int(getattr(before, "video_clip_duration_seconds", None) or 118) if before else 118
        ok = await run_db(db.update_rule_video_clip_duration_seconds, rule_id, parsed)
        if not ok:
            await reply_message_safe(message, "❌ Не удалось сохранить длину видео.")
            return
        await run_db(
            db.log_rule_change,
            rule_id=rule_id,
            admin_id=message.from_user.id if message.from_user else settings.admin_id,
            event_type="rule_video_clip_duration_updated",
            old_value={"video_clip_duration_seconds": old_value},
            new_value={"video_clip_duration_seconds": parsed},
            extra={"admin_id": message.from_user.id if message.from_user else settings.admin_id, "source": "admin_ui"},
        )
        logger.info("VIDEO_CLIP_DURATION_UPDATED | rule_id=%s | admin_id=%s | old_value=%s | new_value=%s", rule_id, user_id, old_value, parsed)
        reset_user_state(user_id)
        invalidate_rule_card_cache(rule_id)
        await reply_message_safe(message, "✅ Длина видео обновлена\n\nТеперь из исходника будет вырезаться: "
                            f"{format_duration_ru(parsed)}\nЗаставка останется отдельно.")
        text, reply_markup, _ = await build_rule_card_payload_cached(rule_id)
        if text and reply_markup:
            await send_message_safe(chat_id=message.chat.id, text=text, reply_markup=reply_markup, parse_mode="HTML")
        return

    if await handle_user_channel_state_message(message, user_channel_ctx):
        return

    if action == "awaiting_user_channel_thread_id":
        user_id_safe = message.from_user.id if message.from_user else 0
        tenant_id = await run_db(ensure_user_tenant, user_id_safe)
        try:
            thread_id = int(text)
        except Exception:
            await answer_user_inline_message(message, "❌ ID темы должен быть числом", reply_markup=_user_channel_add_text_input_keyboard())
            return
        chat_id = str(state.get("chat_id") or "")
        title = str(state.get("title") or chat_id)
        channel_type = str(state.get("channel_type") or "source")
        exists = await run_db(db.channel_exists, chat_id, thread_id, channel_type)
        if exists:
            await answer_user_inline_message(message, "Такая тема уже добавлена", reply_markup=user_ui.build_user_channels_keyboard())
            reset_user_state(user_id_safe)
            return
        await run_db(db.add_channel_for_tenant, tenant_id, chat_id, thread_id, channel_type, title, user_id_safe)
        if channel_type == "source":
            start_background_task(parse_group_history(telethon_client, db, chat_id, thread_id, clean_start=False), name="parse-group-history")
        reset_user_state(user_id_safe)
        await answer_user_inline_message(
            message,
            "✅ Канал добавлен",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="📡 Мои каналы", callback_data="user_channels")],
                    [InlineKeyboardButton(text="➕ Добавить ещё", callback_data="user_sources_add")],
                    [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="user_main")],
                ]
            ),
        )
        return

    # =========================================================
    # Подпись репоста: та же схема редактирования, что у видеоредактора.
    # =========================================================
    if action == "repost_caption":
        rule_id = int(state["rule_id"])
        # Preserve leading whitespace: Telegram entities use UTF-16 offsets
        # in the *untrimmed* text received from the user.
        caption = None if text == "-" else (message.text or "")
        if caption and not caption.strip():
            caption = None
        if caption and len(caption.encode("utf-16-le")) // 2 > 1024:
            await reply_message_safe(
                message, "❌ Подпись слишком длинная. Максимум 1024 символа Telegram."
            )
            return
        if not caption:
            caption = None
        entities_json = serialize_message_entities(message.entities) if caption else None
        result = await run_db(
            _save_repost_caption_sync, rule_id, caption, entities_json,
            message.from_user.id if message.from_user else settings.admin_id,
        )
        if result["ok"]:
            invalidate_rule_card_cache(rule_id)
            await try_delete_message_safe(message.chat.id, message.message_id)
            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            if prompt_chat_id and prompt_message_id:
                await try_delete_message_safe(prompt_chat_id, prompt_message_id)
            reset_user_state(user_id)
            await send_message_safe(
                chat_id=message.chat.id,
                text=await run_db(build_repost_caption_menu_text, rule_id),
                parse_mode="HTML",
                reply_markup=await run_db(build_repost_caption_menu_keyboard, rule_id),
            )
        else:
            await reply_message_safe(message, "❌ Не удалось сохранить подпись. Повторите ввод.")
        return

    # =========================================================
    # 1. Подпись видео
    # =========================================================
    if action == "video_caption":
        rule_id = state["rule_id"]
        if _get_user_state(user_id) is not state:
            return
        if not _is_admin_user(user_id) and not await run_db(is_rule_owned_by_user, rule_id, user_id):
            await reply_message_safe(message, "⛔ Нет доступа к этому правилу")
            return

        # Entities refer to the original, untrimmed UTF-16 text.
        raw_caption = message.text if message.text is not None else (message.caption or "")
        caption = None if raw_caption.strip() in {"-", ""} else raw_caption
        if caption and utf16_length(caption) > 1024:
            await reply_message_safe(message, "❌ Подпись слишком длинная. Максимум 1024 символа Telegram.")
            return
        input_entities = message.entities if message.text is not None else message.caption_entities
        entities_json = serialize_message_entities(input_entities) if caption else None
        validation = await _validate_video_caption_emoji(caption, entities_json, user_id=user_id)
        if _get_user_state(user_id) is not state:
            return
        if video_caption_revisions.get(rule_id) is not revision:
            await reply_message_safe(message, "⚠️ Ввод устарел: поступила новая подпись. Повторите ввод.")
            return
        if not validation.ok:
            await reply_message_safe(message, "Подпись не сохранена.\n" + format_validation_result(validation))
            return
        # Serialize commits for this rule, but do not hold the lock during
        # Telegram validation. A newer input cannot be overwritten by an
        # older DB call which was already submitted.
        save_lock = video_caption_save_locks.setdefault(rule_id, asyncio.Lock())
        async with save_lock:
            if _get_user_state(user_id) is not state:
                return
            if not _is_admin_user(user_id) and not await run_db(is_rule_owned_by_user, rule_id, user_id):
                await reply_message_safe(message, "⛔ Нет доступа к этому правилу")
                return
            if _get_user_state(user_id) is not state:
                return
            if video_caption_revisions.get(rule_id) is not revision:
                await reply_message_safe(message, "⚠️ Ввод устарел: поступила новая подпись. Повторите ввод.")
                return
            result = await _finish_caption_write(
                _save_video_caption_sync,
                rule_id,
                caption,
                entities_json,
                message.from_user.id if message.from_user else settings.admin_id,
            )
            ok = result["ok"]
            if ok:
                invalidate_rule_card_cache(rule_id)
            if _get_user_state(user_id) is not state:
                return
            if ok:
                reset_user_state(user_id)

        if ok:
            await try_delete_message_safe(message.chat.id, message.message_id)

            if _get_user_state(user_id):
                return
            prompt_chat_id = state.get("prompt_chat_id")
            prompt_message_id = state.get("prompt_message_id")
            if prompt_chat_id and prompt_message_id:
                await try_delete_message_safe(prompt_chat_id, prompt_message_id)

            if _get_user_state(user_id):
                return
            card_chat_id = state.get("card_chat_id")
            card_message_id = state.get("card_message_id")
            if card_chat_id and card_message_id:
                await try_delete_message_safe(card_chat_id, card_message_id)

            if _get_user_state(user_id):
                return
            menu_text = await run_db(build_video_caption_menu_text, rule_id)
            if _get_user_state(user_id):
                return
            await send_message_safe(chat_id=message.chat.id, text=menu_text, parse_mode="HTML", reply_markup=build_video_caption_menu_keyboard(rule_id))
        else:
            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=(
                        "📝 <b>Изменение подписи видео</b>\n\n"
                        f"Правило #{rule_id}\n\n"
                        "Не удалось сохранить подпись.\n"
                        "Отправьте новый текст подписи одним сообщением."
                    ),
                    rule_id=rule_id,
                )
            else:
                await send_message_safe(chat_id=message.chat.id, text="❌ Не удалось сохранить подпись", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))

        return

    # =========================================================
    # 2. Перенос следующего поста
    # =========================================================
    if action == "change_next_run":
        rule_id = state["rule_id"]

        next_run_iso = parse_next_run_user_time(text)
        if not next_run_iso:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите новое время следующего поста для правила #{rule_id}.\n\n"
                f"Формат: HH:MM\n"
                f"Время указывается по UTC+3.\n\n"
                f"❌ Введите время в формате HH:MM\n"
                f"Пример: 18:30"
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        result = await run_db(
            _change_next_run_sync,
            rule_id,
            next_run_iso,
            text,
            message.from_user.id if message.from_user else settings.admin_id,
        )
        ok = result["ok"]

        if not ok:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите новое время следующего поста для правила #{rule_id}.\n\n"
                f"Формат: HH:MM\n"
                f"Время указывается по UTC+3.\n\n"
                f"❌ Не удалось обновить время. Попробуйте ещё раз."
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            else:
                await send_message_safe(chat_id=message.chat.id, text="❌ Не удалось обновить время", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
                return

        await ensure_rule_workers()

        invalidate_rule_card_cache(rule_id)
        await _finalize_rule_state_input(
            message,
            state,
            rule_id,
            prefix_text=f"✅ Время следующего поста изменено на {text} (UTC+3).",
            success_fallback_text="✅ Время следующего поста обновлено",
        )

        reset_user_state(user_id)
        return

    # =========================================================
    # 3. Фиксированные времена
    # =========================================================
    if action == "change_fixed_times":
        rule_id = state["rule_id"]

        raw_times = [part.strip() for part in text.split(",")]
        normalized_times = normalize_fixed_times(raw_times)

        if not normalized_times:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите фиксированные времена для правила #{rule_id}.\n\n"
                f"Формат: 11:20, 23:20\n"
                f"Можно указать одно или несколько времён через запятую.\n"
                f"Время указывается по UTC+3.\n\n"
                f"❌ Введите хотя бы одно корректное время в формате HH:MM\n"
                f"Пример: 09:00, 14:30, 21:45"
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        result = await run_db(
            _change_fixed_times_sync,
            rule_id,
            normalized_times,
            message.from_user.id if message.from_user else settings.admin_id,
        )
        ok = result["ok"]

        if not ok:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите фиксированные времена для правила #{rule_id}.\n\n"
                f"Формат: 11:20, 23:20\n"
                f"Можно указать одно или несколько времён через запятую.\n"
                f"Время указывается по UTC+3.\n\n"
                f"❌ Не удалось сохранить фиксированные времена. Попробуйте ещё раз."
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            else:
                await send_message_safe(chat_id=message.chat.id, text="❌ Не удалось сохранить фиксированные времена", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return

        await ensure_rule_workers()

        invalidate_rule_card_cache(rule_id)
        await _finalize_rule_state_input(
            message,
            state,
            rule_id,
            prefix_text="✅ Фиксированные времена обновлены.",
            success_fallback_text="✅ Фиксированные времена сохранены",
        )

        reset_user_state(user_id)
        return

    # =========================================================
    # 4 и 5  Перевод в плавающий режим и смена интервала
    # =========================================================
    if action in {"set_interval_mode", "change_interval"}:
        rule_id = state["rule_id"]

        try:
            interval = int(text)
        except Exception:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите интервал в секундах для правила #{rule_id}.\n\n"
                f"Пример: 1800\n\n"
                f"❌ Нужно ввести число"
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        if interval <= 0:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите интервал в секундах для правила #{rule_id}.\n\n"
                f"❌ Интервал должен быть больше 0"
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        result = await run_db(
            _change_interval_sync,
            rule_id,
            action,
            interval,
            message.from_user.id if message.from_user else settings.admin_id,
        )
        ok = result["ok"]
        success_text = result["success_text"]

        if not ok:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"Введите интервал в секундах для правила #{rule_id}.\n\n"
                f"❌ Не удалось сохранить интервал"
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            else:
                await send_message_safe(chat_id=message.chat.id, text="❌ Не удалось сохранить интервал", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return

        await ensure_rule_workers()
        invalidate_rule_card_cache(rule_id)
        await _finalize_rule_state_input(
            message,
            state,
            rule_id,
            prefix_text=success_text,
            success_fallback_text=success_text,
        )

        reset_user_state(user_id)
        return


    # =========================================================
    # 6. Выбор точки старта по номеру
    # =========================================================
    if action == "start_from_number_wait_value":
        rule_id = state["rule_id"]
        rule = await run_db(db.get_rule, rule_id)
        rule_mode = (getattr(rule, "mode", "repost") or "repost") if rule else "repost"

        try:
            position = int(text)
        except Exception:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"↪ <b>Выбор точки старта</b>\n\n"
                f"Правило #{rule_id}\n\n"
                f"Введите примерный номер позиции, с которой хотите начать.\n\n"
                f"Например: <b>50</b>\n\n"
                f"❌ Нужно ввести целое число."
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        if position <= 0:
            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            prompt_text = (
                f"↪ <b>Выбор точки старта</b>\n\n"
                f"Правило #{rule_id}\n\n"
                f"Введите примерный номер позиции, с которой хотите начать.\n\n"
                f"Например: <b>50</b>\n\n"
                f"❌ Номер должен быть больше нуля."
            )

            if prompt_chat_id and prompt_message_id:
                await refresh_input_prompt_by_ids(
                    chat_id=prompt_chat_id,
                    message_id=prompt_message_id,
                    text=prompt_text,
                    rule_id=rule_id,
                )
            return

        if message.from_user.id in preview_busy_users:
            await try_delete_message_safe(message.chat.id, message.message_id)
            await send_message_safe(chat_id=message.chat.id, text="⏳ Подожди, ещё обрабатываю предыдущий предпросмотр.")
            return

        preview_busy_users.add(message.from_user.id)
        try:
            item = await get_preview_item_by_position_async(rule_id, position)
            if not item:
                await try_delete_message_safe(message.chat.id, message.message_id)

                prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
                prompt_text = (
                    f"↪ <b>Выбор точки старта</b>\n\n"
                    f"Правило #{rule_id}\n\n"
                    f"Очередь пуста или позиция не найдена.\n"
                    f"Введите другой номер."
                )

                if prompt_chat_id and prompt_message_id:
                    await refresh_input_prompt_by_ids(
                        chat_id=prompt_chat_id,
                        message_id=prompt_message_id,
                        text=prompt_text,
                        rule_id=rule_id,
                    )
                return

            await try_delete_message_safe(message.chat.id, message.message_id)

            prompt_chat_id, prompt_message_id = _state_prompt_ids(state)
            if prompt_chat_id and prompt_message_id:
                await try_delete_message_safe(prompt_chat_id, prompt_message_id)

            progress_msg = await send_message_safe(chat_id=message.chat.id, text="⏳ Готовлю предпросмотр поста.")
            preview_method, preview_message_ids = await send_preview_post(
                bot,
                message.chat.id,
                item,
                rule_mode=rule_mode,
            )

            if progress_msg:
                await try_delete_message_safe(progress_msg.chat.id, progress_msg.message_id)

            control_msg = await send_message_safe(chat_id=message.chat.id, text=build_start_position_text(
                    item,
                    rule_mode=rule_mode,
                    preview_method=preview_method,
                ), parse_mode="HTML", reply_markup=build_start_position_keyboard(rule_id, item["position"]))
            if not control_msg:
                return

            user_states[message.from_user.id] = {
                "action": "start_from_number_preview",
                "rule_id": rule_id,
                "position": item["position"],
                "preview_message_ids": preview_message_ids,
                "control_message_id": control_msg.message_id,
            }
        finally:
            preview_busy_users.discard(message.from_user.id)
        return

    # =========================================================
    # 7. Добавление thread_id для группы
    # =========================================================
    if action in {"add_source_group_thread", "add_target_group_thread"}:
        try:
            thread_id = int(text)
        except Exception:
            await send_message_safe(chat_id=message.chat.id, text="❌ ID темы должен быть числом", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return

        chat_id = state["chat_id"]
        title = state["title"]
        channel_type = "source" if action == "add_source_group_thread" else "target"

        try:
            exists = await run_db(db.channel_exists, chat_id, thread_id, channel_type)

            if exists:
                await send_message_safe(chat_id=message.chat.id, text="Такая тема уже добавлена", reply_markup=get_main_menu())
            else:
                actor_id = message.from_user.id if message.from_user else settings.admin_id
                if is_admin_user(actor_id):
                    await run_db(db.add_channel, chat_id, thread_id, channel_type, title, actor_id)
                else:
                    tenant_id = await run_db(ensure_user_tenant, actor_id)
                    await run_db(db.add_channel_for_tenant, tenant_id, chat_id, thread_id, channel_type, title, actor_id)
                await send_message_safe(chat_id=message.chat.id, text=f"✅ Добавлена запись: {title} / тема {thread_id}", reply_markup=get_main_menu())
                if channel_type == "source":
                    start_background_task(
                        parse_group_history(telethon_client, db, chat_id, thread_id, clean_start=False),
                        name="parse-group-history",
                    )
        finally:
            reset_user_state(user_id)
        return

    # =========================================================
    # 8. Создание правила: ввод интервала
    # =========================================================
    if action == "set_rule_interval":
        try:
            interval = int(text)
        except Exception:
            await send_message_safe(chat_id=message.chat.id, text="❌ Введите интервал в секундах, например 3600", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return

        if interval < 1:
            await send_message_safe(chat_id=message.chat.id, text="❌ Интервал должен быть не меньше 1 секунды", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return

        choice = state["choice"]

        rule_id = await run_db(
            _create_rule_sync,
            choice,
            interval,
            message.from_user.id if message.from_user else settings.admin_id,
        )

        if rule_id:
            await ensure_rule_workers()
            if not is_admin_user(message.from_user.id if message.from_user else None):
                tenant_id = await run_db(ensure_user_tenant, message.from_user.id if message.from_user else 0)
                logger.info("пользователь создал правило rule_id=%s tenant_id=%s", rule_id, tenant_id)
                text, keyboard = await build_user_rule_card_payload(int(rule_id))
                if text and keyboard:
                    await send_message_safe(chat_id=message.chat.id, text=f"✅ Правило создано #{rule_id}. Первый пост выйдет сразу, дальше — каждые {interval_to_text(interval)}")
                    await send_message_safe(chat_id=message.chat.id, text=text, parse_mode="HTML", reply_markup=keyboard)
                else:
                    await send_message_safe(chat_id=message.chat.id, text=f"✅ Правило создано #{rule_id}. Первый пост выйдет сразу, дальше — каждые {interval_to_text(interval)}", reply_markup=get_main_menu())
            else:
                await send_message_safe(chat_id=message.chat.id, text=f"✅ Правило создано #{rule_id}. Первый пост выйдет сразу, дальше — каждые {interval_to_text(interval)}", reply_markup=get_main_menu())
        else:
            tenant = await run_db(tenant_service.ensure_tenant_exists, message.from_user.id if message.from_user else settings.admin_id)
            tenant_id = int(tenant.get("id") or 1)
            can_create, reason = await run_db(limit_service.can_create_rule, tenant_id)
            if not can_create:
                sub = await run_db(subscription_service.get_active_subscription, tenant_id) or {}
                usage_today = await run_db(usage_service.get_today_usage, tenant_id)
                created_rules = await run_db(db.count_rules_for_tenant, tenant_id) if hasattr(db, "count_rules_for_tenant") else 0
                if str(reason or "").strip().lower() == "подписка неактивна":
                    await run_db(_write_billing_event, tenant_id, "subscription_blocked_action", action="create_rule", reason=reason, plan_name=str(sub.get("plan_name") or "FREE"), usage_today=usage_today)
                    await send_message_safe(chat_id=message.chat.id, text=user_ui.build_user_subscription_blocked_text(sub), reply_markup=InlineKeyboardMarkup(
                            inline_keyboard=[
                                [InlineKeyboardButton(text="💎 Тарифы", callback_data="user_plans")],
                                [InlineKeyboardButton(text="🧾 Мои счета", callback_data="user_invoices")],
                                [InlineKeyboardButton(text="🆘 Поддержка", callback_data="user_support")],
                            ]
                        ))
                else:
                    await run_db(_write_billing_event, tenant_id, "limit_rule_blocked", action="create_rule", reason=reason, plan_name=str(sub.get("plan_name") or "FREE"), usage_today=usage_today)
                    await send_message_safe(chat_id=message.chat.id, text=user_ui.build_user_limit_exceeded_text(reason, sub, usage_today, int(created_rules or 0)), reply_markup=_public_usage_keyboard())
                reset_user_state(user_id)
                return
            await send_message_safe(chat_id=message.chat.id, text="⚠️ Не удалось создать правило: возможно, оно уже существует или достигнут лимит тарифа.", reply_markup=get_main_menu())

        reset_user_state(user_id)
        return

    if action == "user_set_rule_interval":
        try:
            interval = int(text)
        except Exception:
            await send_message_safe(chat_id=message.chat.id, text="❌ Введите число секунд", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return
        if interval < 1:
            await send_message_safe(chat_id=message.chat.id, text="❌ Интервал должен быть не меньше 1 секунды", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
            return
        rule_id = int(state.get("rule_id") or 0)
        if not await run_db(is_rule_owned_by_user, rule_id, message.from_user.id if message.from_user else 0):
            await send_message_safe(chat_id=message.chat.id, text="⛔ Нет доступа к этому объекту", reply_markup=get_main_menu())
            reset_user_state(user_id)
            return
        updated = await run_db(_change_interval_sync, rule_id, "change_interval", interval, message.from_user.id if message.from_user else settings.admin_id)
        if updated.get("ok"):
            await send_message_safe(chat_id=message.chat.id, text="✅ Интервал обновлён", reply_markup=get_main_menu())
        else:
            await send_message_safe(chat_id=message.chat.id, text="❌ Не удалось обновить интервал", reply_markup=get_main_menu())
        reset_user_state(user_id)
        return

@dp.message(lambda m: m.text == "➕ Добавить правило")
async def handle_add_rule(message: Message):
    user_id = message.from_user.id if message.from_user else settings.admin_id
    if is_admin_user(user_id):
        source_rows = await run_db(db.get_channels, "source")
    else:
        tenant_id = await run_db(ensure_user_tenant, user_id)
        source_rows = await run_db(db.get_channels_for_tenant, tenant_id, "source") if hasattr(db, "get_channels_for_tenant") else []
    sources = [ChannelChoice(r["channel_id"], r["thread_id"], r["title"] or r["channel_id"]) for r in source_rows]
    if not sources:
        if is_admin_user(user_id):
            await reply_message_safe(message, "Нет источников", reply_markup=get_main_menu())
        else:
            await reply_message_safe(message, "Нет источников", reply_markup=ReplyKeyboardRemove())
            await _show_public_user_menu_message(message)
        return
    if not is_admin_user(user_id):
        await reply_message_safe(message, "Создание правила доступно через inline-кнопку «➕ Добавить правило» в разделе «⚙️ Мои правила».", reply_markup=ReplyKeyboardRemove())
        return
    keyboard = [[KeyboardButton(text=f"📤 {i}. {format_rule_channel_choice(s.title, s.thread_id)}")] for i, s in enumerate(sources, 1)]
    keyboard.append([KeyboardButton(text="❌ Отмена")])
    user_states[message.from_user.id] = {"action": "pick_rule_source", "sources": sources}
    await reply_message_safe(message, "Выберите источник", reply_markup=ReplyKeyboardMarkup(keyboard=keyboard, resize_keyboard=True))

@dp.message(lambda m: bool(re.match(r"^📤\s+\d+\.", (m.text or "").strip())))
async def handle_pick_rule_source(message: Message):
    state = user_states.get(message.from_user.id)
    if not state or state.get("action") != "pick_rule_source":
        return
    idx = int(message.text.split(".")[0].split()[1]) - 1
    choice = state["sources"][idx]
    user_id = message.from_user.id if message.from_user else settings.admin_id
    if is_admin_user(user_id):
        target_rows = await run_db(db.get_channels, "target")
    else:
        tenant_id = await run_db(ensure_user_tenant, user_id)
        target_rows = await run_db(db.get_channels_for_tenant, tenant_id, "target") if hasattr(db, "get_channels_for_tenant") else []
    targets = [ChannelChoice(r["channel_id"], r["thread_id"], r["title"] or r["channel_id"]) for r in target_rows]
    if not targets:
        await reply_message_safe(message, "Нет получателей", reply_markup=get_main_menu())
        reset_user_state(message.from_user.id)
        return
    keyboard = [[KeyboardButton(text=f"📥 {j}. {format_rule_channel_choice(t.title, t.thread_id)}")] for j, t in enumerate(targets, 1)]
    keyboard.append([KeyboardButton(text="❌ Отмена")])
    state["action"] = "pick_rule_target"
    state["choice"] = {"source_id": choice.channel_id, "source_thread_id": choice.thread_id}
    state["targets"] = targets
    await reply_message_safe(message, "Выберите получателя", reply_markup=ReplyKeyboardMarkup(keyboard=keyboard, resize_keyboard=True))
@dp.message(lambda m: bool(re.match(r"^📥\s+\d+\.", (m.text or "").strip())))
async def handle_pick_rule_target(message: Message):
    state = user_states.get(message.from_user.id)
    if not state or state.get("action") != "pick_rule_target":
        return
    idx = int(message.text.split(".")[0].split()[1]) - 1
    choice = state["targets"][idx]
    state["choice"]["target_id"] = choice.channel_id
    state["choice"]["target_thread_id"] = choice.thread_id
    user_id = message.from_user.id if message.from_user else settings.admin_id

    if is_admin_user(user_id):
        state["action"] = "set_rule_interval"
        await reply_message_safe(message, "Отправьте интервал в секундах, например 3600", reply_markup=_cancel_reply_markup_for_user(message.from_user.id if message.from_user else None))
        return

    tenant_id = await run_db(ensure_user_tenant, user_id)
    logger.info(
        "пользователь выбрал источник source_id=%s thread_id=%s",
        state["choice"]["source_id"],
        state["choice"]["source_thread_id"],
    )
    logger.info(
        "пользователь выбрал получатель target_id=%s thread_id=%s",
        state["choice"]["target_id"],
        state["choice"]["target_thread_id"],
    )

    rule_id = await run_db(_create_rule_sync, state["choice"], 3600, user_id)
    if not rule_id:
        await reply_message_safe(message, "⚠️ Не удалось создать правило: возможно, оно уже существует или достигнут лимит тарифа.", reply_markup=get_main_menu())
        reset_user_state(message.from_user.id)
        return

    logger.info("создано правило rule_id=%s tenant_id=%s is_active=False mode=repost", rule_id, tenant_id)

    scan_warning = ""
    try:
        logger.info("первичное сканирование начато rule_id=%s", rule_id)
        rule = await run_db(db.get_rule, int(rule_id))
        parsed_count = 0
        if rule and getattr(rule, "source_thread_id", None):
            parsed_count = await parse_group_history(
                telethon_client,
                db,
                str(getattr(rule, "source_id", "")),
                int(getattr(rule, "source_thread_id")),
                clean_start=False,
            )
        elif rule:
            parsed_count = await parse_channel_history(
                telethon_client,
                db,
                str(getattr(rule, "source_id", "")),
                clean_start=False,
            )
        backfilled_count = await run_db(db.backfill_rule, int(rule_id))
        logger.info(
            "первичное сканирование завершено rule_id=%s parsed_count=%s backfilled_count=%s",
            rule_id,
            parsed_count,
            backfilled_count,
        )
    except Exception as exc:
        logger.warning("первичное сканирование не удалось rule_id=%s error=%s", rule_id, exc)
        scan_warning = (
            "⚠️ Правило создано, но источник пока не удалось просканировать.\n\n"
            "Проверьте доступ к источнику или попробуйте пересканировать позже."
        )

    invalidate_rule_card_cache(int(rule_id))
    await ensure_rule_workers()
    text, keyboard = await build_user_rule_card_payload(int(rule_id))
    if scan_warning:
        await send_message_safe(chat_id=message.chat.id, text=scan_warning, reply_markup=ReplyKeyboardRemove())
    if text and keyboard:
        await send_message_safe(chat_id=message.chat.id, text=text, parse_mode="HTML", reply_markup=keyboard)
    else:
        await send_message_safe(chat_id=message.chat.id, text=f"✅ Правило создано #{rule_id}", reply_markup=get_main_menu() if is_admin_user(user_id) else ReplyKeyboardRemove())
        if not is_admin_user(user_id):
            await _show_public_user_menu_message(message)
    reset_user_state(message.from_user.id)


@dp.callback_query(lambda c: c.data and c.data.startswith("user_rule_pick_source:"))
async def handle_user_rule_pick_source_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    state = user_states.get(callback.from_user.id if callback.from_user else 0)
    if not state or state.get("action") != "pick_rule_source":
        await answer_callback_safe(callback, "Сессия выбора источника устарела", show_alert=True)
        return
    try:
        idx = int((callback.data or "").split(":", 1)[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    sources = state.get("sources") or []
    if idx < 0 or idx >= len(sources):
        await answer_callback_safe(callback, "Источник не найден", show_alert=True)
        return
    choice = sources[idx]
    user_id = callback.from_user.id if callback.from_user else 0
    tenant_id = await run_db(ensure_user_tenant, user_id)
    target_rows = await run_db(db.get_channels_for_tenant, tenant_id, "target") if hasattr(db, "get_channels_for_tenant") else []
    targets = [ChannelChoice(r["channel_id"], r["thread_id"], r["title"] or r["channel_id"]) for r in target_rows]
    if not targets:
        reset_user_state(user_id)
        await answer_callback_safe_once(callback)
        await edit_message_text_safe(
            message=callback.message,
            text="Нет получателей. Добавьте получатель и повторите создание правила.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ К правилам", callback_data="user_rules")]]),
        )
        return
    state["action"] = "pick_rule_target"
    state["choice"] = {"source_id": choice.channel_id, "source_thread_id": choice.thread_id}
    state["targets"] = targets
    rows = [
        [InlineKeyboardButton(text=f"📥 {i}. {format_rule_channel_choice(t.title, t.thread_id)}", callback_data=f"user_rule_pick_target:{i - 1}")]
        for i, t in enumerate(targets, 1)
    ]
    rows.append([InlineKeyboardButton(text="➕ Добавить получатель", callback_data="user_targets_add")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад к источникам", callback_data="user_rules_add")])
    await answer_callback_safe_once(callback)
    await edit_message_text_safe(
        message=callback.message,
        text="🎯 Выберите получатель\n\nПолучатель — канал или тема группы, куда ViMi будет отправлять публикации.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )


@dp.callback_query(lambda c: c.data and c.data.startswith("user_rule_pick_target:"))
async def handle_user_rule_pick_target_callback(callback: CallbackQuery):
    if _is_admin_user(callback.from_user.id if callback.from_user else None):
        await answer_callback_safe(callback, "Раздел только для пользователей", show_alert=True)
        return
    user_id = callback.from_user.id if callback.from_user else 0
    state = user_states.get(user_id)
    if not state or state.get("action") != "pick_rule_target":
        await answer_callback_safe(callback, "Сессия выбора получателя устарела", show_alert=True)
        return
    try:
        idx = int((callback.data or "").split(":", 1)[1])
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    targets = state.get("targets") or []
    if idx < 0 or idx >= len(targets):
        await answer_callback_safe(callback, "Получатель не найден", show_alert=True)
        return
    choice = targets[idx]
    state["choice"]["target_id"] = choice.channel_id
    state["choice"]["target_thread_id"] = choice.thread_id
    tenant_id = await run_db(ensure_user_tenant, user_id)
    await answer_callback_safe_once(callback)
    rule_id = await run_db(_create_rule_sync, state["choice"], 3600, user_id)
    if not rule_id:
        reset_user_state(user_id)
        await edit_message_text_safe(
            message=callback.message,
            text="⚠️ Не удалось создать правило: возможно, оно уже существует или достигнут лимит тарифа.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ К правилам", callback_data="user_rules")]]),
        )
        return
    scan_warning = ""
    try:
        rule = await run_db(db.get_rule, int(rule_id))
        parsed_count = 0
        if rule and getattr(rule, "source_thread_id", None):
            parsed_count = await parse_group_history(telethon_client, db, str(getattr(rule, "source_id", "")), int(getattr(rule, "source_thread_id")), clean_start=False)
        elif rule:
            parsed_count = await parse_channel_history(telethon_client, db, str(getattr(rule, "source_id", "")), clean_start=False)
        backfilled_count = await run_db(db.backfill_rule, int(rule_id))
        logger.info("первичное сканирование завершено rule_id=%s parsed_count=%s backfilled_count=%s", rule_id, parsed_count, backfilled_count)
    except Exception as exc:
        logger.warning("первичное сканирование не удалось rule_id=%s error=%s", rule_id, exc)
        scan_warning = "⚠️ Правило создано, но источник пока не удалось просканировать.\n\nПроверьте доступ к источнику или попробуйте пересканировать позже."
    invalidate_rule_card_cache(int(rule_id))
    await ensure_rule_workers()
    text, keyboard = await build_user_rule_card_payload(int(rule_id))
    if scan_warning:
        await send_message_safe(chat_id=callback.message.chat.id, text=scan_warning, reply_markup=ReplyKeyboardRemove())
    if text and keyboard:
        await edit_message_text_safe(message=callback.message, text=text, parse_mode="HTML", reply_markup=keyboard)
    else:
        await edit_message_text_safe(
            message=callback.message,
            text=f"✅ Правило создано #{rule_id}",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ К правилам", callback_data="user_rules")]]),
        )
    reset_user_state(user_id)

@dp.callback_query(lambda c: c.data.startswith("startpos_prev:"))
async def handle_startpos_prev(callback: CallbackQuery):
    try:
        _, rule_id_raw, position_raw = parse_callback_parts(callback.data, "startpos_prev", 3)
        rule_id = int(rule_id_raw)
        position = int(position_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    rule_mode = (getattr(rule, "mode", "repost") or "repost") if rule else "repost"

    user_id = callback.from_user.id
    if user_id in preview_busy_users:
        await answer_callback_safe(callback, "⏳ Подожди, ещё обрабатываю предыдущий предпросмотр.")
        return

    preview_busy_users.add(user_id)
    try:
        item = await get_preview_item_shifted_async(rule_id, position, -1)
        if not item:
            await answer_callback_safe(callback, "Позиция не найдена", show_alert=True)
            return

        if item["position"] == position:
            await answer_callback_safe(callback, "Это уже первый пост")
            return

        old_state = user_states.get(callback.from_user.id, {})
        await answer_callback_safe_once(callback, "⏳ Готовлю предпросмотр.")
        await cleanup_preview_messages(
            callback.bot,
            callback.message.chat.id,
            old_state.get("preview_message_ids"),
        )

        preview_method, preview_message_ids = await send_preview_post(
            callback.bot,
            callback.message.chat.id,
            item,
            rule_mode=rule_mode,
        )

        try:
            await try_delete_message_safe(callback.message.chat.id, callback.message.message_id)
        except Exception:
            pass

        control_msg = await send_message_safe(chat_id=callback.message.chat.id, text=build_start_position_text(
                item,
                rule_mode=rule_mode,
                preview_method=preview_method,
            ), parse_mode="HTML", reply_markup=build_start_position_keyboard(rule_id, item["position"]))
        if not control_msg:
            return

        user_states[callback.from_user.id] = {
            "action": "start_from_number_preview",
            "rule_id": rule_id,
            "position": item["position"],
            "preview_message_ids": preview_message_ids,
            "control_message_id": control_msg.message_id,
        }
    finally:
        preview_busy_users.discard(user_id)

@dp.callback_query(lambda c: c.data.startswith("startpos_next:"))
async def handle_startpos_next(callback: CallbackQuery):
    try:
        _, rule_id_raw, position_raw = parse_callback_parts(callback.data, "startpos_next", 3)
        rule_id = int(rule_id_raw)
        position = int(position_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    rule = await run_db(db.get_rule, rule_id)
    rule_mode = (getattr(rule, "mode", "repost") or "repost") if rule else "repost"

    user_id = callback.from_user.id
    if user_id in preview_busy_users:
        await answer_callback_safe(callback, "⏳ Подожди, ещё обрабатываю предыдущий предпросмотр.")
        return

    preview_busy_users.add(user_id)
    try:
        item = await get_preview_item_shifted_async(rule_id, position, 1)
        if not item:
            await answer_callback_safe(callback, "Позиция не найдена", show_alert=True)
            return

        if item["position"] == position:
            await answer_callback_safe(callback, "Это уже последний пост")
            return

        old_state = user_states.get(callback.from_user.id, {})
        await answer_callback_safe_once(callback, "⏳ Готовлю предпросмотр.")
        await cleanup_preview_messages(
            callback.bot,
            callback.message.chat.id,
            old_state.get("preview_message_ids"),
        )

        preview_method, preview_message_ids = await send_preview_post(
            callback.bot,
            callback.message.chat.id,
            item,
            rule_mode=rule_mode,
        )

        try:
            await try_delete_message_safe(callback.message.chat.id, callback.message.message_id)
        except Exception:
            pass

        control_msg = await send_message_safe(chat_id=callback.message.chat.id, text=build_start_position_text(
                item,
                rule_mode=rule_mode,
                preview_method=preview_method,
            ), parse_mode="HTML", reply_markup=build_start_position_keyboard(rule_id, item["position"]))
        if not control_msg:
            return

        user_states[callback.from_user.id] = {
            "action": "start_from_number_preview",
            "rule_id": rule_id,
            "position": item["position"],
            "preview_message_ids": preview_message_ids,
            "control_message_id": control_msg.message_id,
        }
    finally:
        preview_busy_users.discard(user_id)

@dp.callback_query(lambda c: c.data.startswith("startpos_apply:"))
async def handle_startpos_apply(callback: CallbackQuery):
    try:
        _, rule_id_raw, position_raw = parse_callback_parts(callback.data, "startpos_apply", 3)
        rule_id = int(rule_id_raw)
        position = int(position_raw)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    selected = await run_db(db.set_rule_start_from_position, rule_id, position)
    if not selected:
        await answer_callback_safe(callback, "Не удалось изменить точку старта", show_alert=True)
        return

    invalidate_preview_cache(rule_id)

    old_state = user_states.get(callback.from_user.id, {})
    await cleanup_preview_messages(
        callback.bot,
        callback.message.chat.id,
        old_state.get("preview_message_ids"),
    )

    user_states.pop(callback.from_user.id, None)
    invalidate_rule_card_cache(rule_id)

    await refresh_rule_card_for_actor(callback, rule_id, force=True)
    await answer_callback_safe_once(
        callback,
        f"Старт с {selected['position']}",
        show_alert=False,
    )

@dp.callback_query(lambda c: c.data.startswith("startpos_cancel:"))
async def handle_startpos_cancel(callback: CallbackQuery):
    try:
        _, rule_id_raw = parse_callback_parts(callback.data, "startpos_cancel", 2)
        rule_id = int(rule_id_raw)
        invalidate_preview_cache(rule_id)
    except Exception:
        await answer_callback_safe(callback, "Ошибка данных", show_alert=True)
        return
    if not await ensure_rule_callback_access(callback, rule_id):
        return

    old_state = user_states.get(callback.from_user.id, {})
    await cleanup_preview_messages(
        callback.bot,
        callback.message.chat.id,
        old_state.get("preview_message_ids"),
    )

    user_states.pop(callback.from_user.id, None)
    await refresh_rule_card_for_actor(callback, rule_id)
    await answer_callback_safe_once(callback, "Отменено")

@dp.message(lambda m: m.chat.type != "private")
async def handle_new_message(message: Message):
    try:
        source_rows = await run_db(db.get_channels, "source")

        for row in source_rows:
            if str(message.chat.id) != str(row["channel_id"]):
                continue
            if row["thread_id"] is not None and message.message_thread_id != row["thread_id"]:
                continue

            await run_db(
                db.save_post,
                message_id=message.message_id,
                source_channel=str(row["channel_id"]),
                source_thread_id=row["thread_id"],
                content={
                    "text": message.text or message.caption or "",
                    "has_media": bool(
                        message.photo or message.video or message.document
                        or message.animation or message.audio
                    ),
                    "media_kind": detect_message_media_kind_for_storage(message),
                    "date": message.date.isoformat() if message.date else None,
                },
                media_group_id=str(message.media_group_id) if message.media_group_id else None,
            )

            await ensure_rule_workers()
            break
    except Exception as exc:
        logger.exception("Ошибка обработки нового сообщения: %s", exc)

@dp.channel_post()
async def handle_channel_post(message: Message):
    await handle_new_message(message)

async def _init_db_runtime() -> None:
    await run_db(db.init)
    await run_db(ensure_owner_and_default_tenant_bootstrap, db, settings.admin_id)
    ok, msg = await run_db(db.integrity_check)
    if not ok:
        raise RuntimeError(f"PostgreSQL недоступен: {msg}")

    # All runtime roles share PostgreSQL. An UI/scheduler restart must never
    # revoke a live worker or reopen a possibly published delivery.
    # Existing jobs are recovered by the lease/heartbeat watchdog.


async def _init_sender_runtime(*, create_ui_policy: bool) -> None:
    global bot, telethon_client, reaction_clients, sender_service, ui_policy, runtime_context, user_handlers_ctx, admin_handlers_ctx

    bot = Bot(
        token=settings.bot_token,
        session=create_bot_api_session(settings.bot_api_base),
    )
    if user_handlers_ctx is not None:
        user_handlers_ctx.bot = bot

    if create_ui_policy:
        ui_policy = UIErrorPolicy(bot)
    else:
        ui_policy = None

    telethon_client = await create_telethon_client(publication_repository=db)
    reaction_clients = await create_reaction_clients()
    if admin_handlers_ctx is not None:
        admin_handlers_ctx.bot = bot
        admin_handlers_ctx.telethon_client = telethon_client

    sender_bot = wrap_bot(
        bot,
        label="sender.bot",
        policy=build_sender_bot_policy(),
    )
    sender_telethon_client = wrap_telethon_client(
        telethon_client,
        label="sender.telethon",
        policy=build_sender_telethon_policy(),
    )
    sender_service = SenderService(
        bot=sender_bot,
        db=db,
        telethon_client=sender_telethon_client,
        reaction_clients=reaction_clients,
    )
    runtime_context = RuntimeContext(
        repo=db,
        sender_service=sender_service,
        scheduler_service=scheduler_service,
        bot=bot,
        telethon_client=telethon_client,
        reaction_clients=reaction_clients,
    )


async def _prepare_polling_runtime() -> None:
    """Настройка получения обновлений только для владельца polling."""
    if not runtime_ownership.can_poll:
        raise RuntimeError("Runtime-роль не владеет polling")
    if bot is None:
        raise RuntimeError("Bot API не инициализирован")
    for attempt in range(3):
        try:
            if await bot.delete_webhook(drop_pending_updates=False, request_timeout=90):
                break
            raise RuntimeError("Telegram не подтвердил удаление webhook")
        except Exception:
            logger.warning("POLLING_WEBHOOK_PREPARE_FAILED | attempt=%s", attempt + 1, exc_info=True)
            if attempt < 2:
                await asyncio.sleep(2 ** attempt)
            else:
                # A lost HTTP response may hide a successful deletion.
                info = await bot.get_webhook_info(request_timeout=15)
                if info.url:
                    raise RuntimeError("Polling невозможен: webhook остаётся активным")
    try:
        await bot.set_my_commands(
            DEFAULT_TELEGRAM_COMMANDS,
            scope=BotCommandScopeDefault(),
        )
    except Exception as exc:
        logger.warning("Не удалось установить команды бота: %s", exc)


def _start_channel_title_sync_runtime() -> None:
    """Refresh names immediately after deploying UI, then every 6 hours."""
    global channel_title_sync_task
    if channel_title_sync_task is not None and not channel_title_sync_task.done():
        return
    if bot is None:
        return
    channel_title_sync_task = create_background_task(
        channel_title_sync_loop(
            db=db,
            bot=bot,
            telethon_client=telethon_client,
            run_db=run_db,
            logger=logger,
        ),
        name="channel-title-sync",
    )
    logger.info("CHANNEL_TITLE_SYNC | запущена фоновая сверка названий")


def _start_repost_campaign_runtime_tasks(*, role: str) -> None:
    global repost_campaign_runtime_tasks
    if repost_campaign_runtime_tasks is None:
        repost_campaign_runtime_tasks = RepostCampaignRuntimeTasks(
            repo=db,
            bot=bot,
            telethon_client=telethon_client,
            settings=settings,
            logger_=logger,
            enabled=settings.repost_campaign_admin_test_enabled,
            role=role,
        )
    repost_campaign_runtime_tasks.start()


async def _drain_with_publication_flush(drain) -> None:
    """Persist publication evidence even while a worker is stuck in cleanup."""
    raw_client = getattr(telethon_client, "raw", telethon_client)
    flush = getattr(raw_client, "persist_publication_evidence", None)
    if not callable(flush):
        flush = getattr(raw_client, "flush_publication_inbox", None)
    if not callable(flush):
        await drain()
        return

    stop = asyncio.Event()

    async def persist_until_drained() -> None:
        while not stop.is_set():
            try:
                # A started evidence write must settle; wait_for is not an
                # absolute I/O deadline. The production path never replays
                # durable journal entries here.
                await flush()
            except Exception:
                logger.exception("PUBLICATION_SHUTDOWN_DRAIN_FLUSH_FAILED")
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass

    flusher = asyncio.create_task(persist_until_drained(), name="publication-drain-flush")
    try:
        await drain()
    finally:
        stop.set()
        await wait_for_db_task(flusher)


async def _shutdown_runtime(
    *,
    stop_workers_runtime: bool,
    close_dashboard_tasks: bool,
    close_telegram_clients: bool,
    close_bot_session: bool,
) -> bool:
    global telethon_client, reaction_clients, sender_service, bot, runtime_context, scheduler_runtime_task, job_watchdog_task, reaction_worker_task, reaction_worker_stop, repost_campaign_runtime_tasks, channel_title_sync_task, rescan_recovery_task, rescan_recovery_stop

    runtime_ownership.begin_shutdown()
    if live_status_notification_stop is not None:
        live_status_notification_stop.set()
    # Signal every producer before awaiting any join. A scheduler SQL tick
    # may still commit its already-started transaction; its jobs are durable.
    if scheduler_runtime_task and not scheduler_runtime_task.done():
        scheduler_runtime_task.cancel()
    if rescan_recovery_stop is not None:
        rescan_recovery_stop.set()
    if reaction_worker_stop is not None:
        reaction_worker_stop.set()
    if rescan_recovery_job is not None and not rescan_recovery_job.done() and not rescan_recovery_job.cancelling():
        rescan_recovery_job.cancel()
    tasks = list(rule_ui_tasks.values())
    for task in tasks:
        task.cancel()

    async def drain_producers():
        global scheduler_runtime_task, rescan_recovery_task, rescan_recovery_stop
        global live_status_notification_task, live_status_notification_stop
        # Keep each owner alive until its SQL/Telegram work has settled.
        # Consumer drains and evidence persistence run concurrently, so a
        # blocked producer cannot keep them admitting new work.
        if scheduler_runtime_task is not None:
            await asyncio.gather(scheduler_runtime_task, return_exceptions=True)
        scheduler_runtime_task = None
        if rescan_recovery_task is not None:
            await asyncio.gather(rescan_recovery_task, return_exceptions=True)
        rescan_recovery_task = None
        rescan_recovery_stop = None
        if live_status_notification_task is not None:
            await asyncio.gather(live_status_notification_task, return_exceptions=True)
        live_status_notification_task = None
        live_status_notification_stop = None
        await asyncio.gather(*tasks, return_exceptions=True)

    async def drain_workers():
        if stop_workers_runtime:
            await stop_job_workers_runtime(wait_until_complete=True)

    async def drain_campaigns():
        nonlocal repost_campaign_runtime_tasks_local
        if repost_campaign_runtime_tasks_local is not None:
            await repost_campaign_runtime_tasks_local.stop(wait_until_complete=True)
            repost_campaign_runtime_tasks_local = None

    async def drain_reactions():
        global reaction_worker_task, reaction_worker_stop
        if reaction_worker_task is not None:
            # Do not abandon in-flight reaction DB writes or Telegram calls.
            await asyncio.gather(reaction_worker_task, return_exceptions=True)
        reaction_worker_task = None
        reaction_worker_stop = None

    async def drain_consumers():
        # All runtimes must stop admitting work even if another is stuck.
        # Join all before propagating errors or closing clients.
        results = await wait_for_db_task(asyncio.gather(
            drain_producers(), drain_workers(), drain_campaigns(), drain_reactions(),
            return_exceptions=True,
        ))
        for result in results:
            if isinstance(result, BaseException):
                raise result

    # Keep one flusher alive across producer and consumer joins.
    repost_campaign_runtime_tasks_local = repost_campaign_runtime_tasks
    drain_error = None
    try:
        await _drain_with_publication_flush(drain_consumers)
    except (Exception, asyncio.CancelledError) as exc:
        # Do not bypass the final evidence gate on a failed drain.
        # Shared resources must not be closed on this error path.
        drain_error = exc
    repost_campaign_runtime_tasks = repost_campaign_runtime_tasks_local
    workers_drain_complete = drain_error is None
    campaign_drain_complete = drain_error is None

    if close_dashboard_tasks:
        tasks = list(dashboard_tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        dashboard_tasks.clear()

    if channel_title_sync_task is not None:
        channel_title_sync_task.cancel()
        await asyncio.gather(channel_title_sync_task, return_exceptions=True)
        channel_title_sync_task = None

    resource_drain_complete = workers_drain_complete and campaign_drain_complete

    if job_watchdog_task and not job_watchdog_task.done():
        job_watchdog_task.cancel()
        await asyncio.gather(job_watchdog_task, return_exceptions=True)
    job_watchdog_task = None

    # Drain publication evidence before stopping its retry tasks or closing
    # Telethon. If both the SQLite spool and fsynced fallback journal were
    # unavailable, failing shutdown loudly is safer than silently discarding
    # the only in-memory scheduled-to-published mappings.
    if telethon_client is not None:
        raw_publication_client = getattr(telethon_client, "raw", telethon_client)
        flush_publication = getattr(raw_publication_client, "persist_publication_evidence", None)
        if not callable(flush_publication):
            flush_publication = getattr(raw_publication_client, "flush_publication_inbox", None)
        if callable(flush_publication):
            try:
                await flush_publication()
            except Exception:
                logger.exception("PUBLICATION_SHUTDOWN_FLUSH_FAILED | recovery=next_startup")
        while getattr(raw_publication_client, "publication_evidence_unpersisted", False):
            raw_publication_client.publication_write_blocked = True
            logger.critical(
                "PUBLICATION_UNSAFE_SHUTDOWN | evidence_only_in_memory | "
                "action=restore_local_storage_or_database"
            )
            await asyncio.sleep(5)
            try:
                await flush_publication()
            except Exception:
                logger.exception("PUBLICATION_SHUTDOWN_RETRY_FAILED")

    if drain_error is not None:
        raise drain_error

    await stop_background_tasks()
    if sender_service is not None and workers_drain_complete:
        await sender_service.video_processor.shutdown()

    if close_telegram_clients and resource_drain_complete and telethon_client:
        raw_telethon = getattr(telethon_client, "raw", telethon_client)
        while getattr(raw_telethon, "publication_evidence_unpersisted", False):
            raw_telethon.publication_write_blocked = True
            await asyncio.sleep(5)
            try:
                persist_evidence = getattr(raw_telethon, "persist_publication_evidence", None)
                if not callable(persist_evidence):
                    persist_evidence = raw_telethon.flush_publication_inbox
                await persist_evidence()
            except Exception:
                logger.exception("PUBLICATION_SHUTDOWN_RETRY_FAILED")
        try:
            await raw_telethon.disconnect()
        except Exception as exc:
            logger.warning("Ошибка при закрытии Telethon: %s", exc)
        telethon_client = None

    if close_telegram_clients and resource_drain_complete:
        for reactor in reaction_clients:
            try:
                raw_client = getattr(reactor.client, "raw", reactor.client)
                await raw_client.disconnect()
            except Exception as exc:
                logger.warning("Ошибка при закрытии реактора %s: %s", reactor.session_name, exc)
        reaction_clients = []
        sender_service = None
        runtime_context = None

    if close_bot_session and resource_drain_complete and bot:
        try:
            await bot.session.close()
        except Exception as exc:
            logger.warning("Ошибка при закрытии Bot session: %s", exc)
        bot = None

    return resource_drain_complete


async def _run_scheduler_role_loop() -> None:
    logger.info("🚀 Режим scheduler запущен")
    while True:
        try:
            await run_db(db.get_rule_stats)
        except Exception as exc:
            logger.warning("SCHEDULER_LOOP | ошибка тика: %s", exc)
        await asyncio.sleep(30)


async def _run_worker_role_loop() -> None:
    await start_job_workers_runtime(resume=True)
    logger.info("🚀 Режим worker запущен")
    await _supervise_job_workers()


async def _start_bot_role() -> None:
    global posting_active
    runtime_ownership.bind("bot")
    posting_active = False
    await _init_db_runtime()
    await _init_sender_runtime(create_ui_policy=True)
    await _prepare_polling_runtime()
    start_background_task(heartbeat_loop("bot", db), name="bot-heartbeat")
    start_background_task(watchdog_loop(db), name="health-watchdog")
    _start_live_status_notification_runtime()
    _start_repost_campaign_runtime_tasks(role="bot")
    _start_channel_title_sync_runtime()
    _start_rescan_recovery_runtime()
    logger.info("STARTUP | Роль UI (bot) запущена")
    await dp.start_polling(
        bot,
        polling_timeout=30,
        handle_as_tasks=True,
        # Campaign tasks must finish before the shared Bot API session closes.
        close_bot_session=False,
    )


async def _start_scheduler_role() -> None:
    global posting_active
    runtime_ownership.bind("scheduler")
    posting_active = False
    await _init_db_runtime()
    logger.info("STARTUP | Запуск роли scheduler")
    start_background_task(heartbeat_loop("scheduler", db), name="scheduler-heartbeat")
    watchdog_task = create_background_task(run_watchdog_loop(db, interval_seconds=10.0))
    try:
        await run_scheduler_loop(
            db,
            interval_seconds=1.0,
            is_enabled=lambda: True,
        )
    finally:
        watchdog_task.cancel()
        await asyncio.gather(watchdog_task, return_exceptions=True)


async def _start_worker_role() -> None:
    runtime_ownership.bind("worker")
    await _init_db_runtime()
    await _init_sender_runtime(create_ui_policy=False)
    logger.info("STARTUP | Запуск роли worker")
    start_background_task(heartbeat_loop("worker", db), name="worker-heartbeat")
    await _run_worker_role_loop()


async def _start_all_role() -> None:
    global posting_active, scheduler_runtime_task, job_watchdog_task, reaction_worker_task, reaction_worker_stop
    runtime_ownership.bind("all")
    posting_active = False
    await _init_db_runtime()
    await _init_sender_runtime(create_ui_policy=True)
    await _prepare_polling_runtime()
    start_background_task(heartbeat_loop("bot", db), name="bot-heartbeat")
    start_background_task(heartbeat_loop("scheduler", db), name="scheduler-heartbeat")
    start_background_task(heartbeat_loop("worker", db), name="worker-heartbeat")
    start_background_task(watchdog_loop(db), name="health-watchdog")
    _start_live_status_notification_runtime()
    _start_repost_campaign_runtime_tasks(role="all")
    _start_channel_title_sync_runtime()
    _start_rescan_recovery_runtime()
    if scheduler_runtime_task is None or scheduler_runtime_task.done():
        scheduler_runtime_task = create_background_task(
            run_scheduler_loop(
                db,
                interval_seconds=1.0,
                is_enabled=lambda: posting_active,
            )
        )
    if job_watchdog_task is None or job_watchdog_task.done():
        job_watchdog_task = create_background_task(run_watchdog_loop(db, interval_seconds=10.0))
    if reaction_worker_task is None or reaction_worker_task.done():
        reaction_worker = ReactionWorker(db=db, worker_id="reaction-worker-1", poll_interval_sec=2.0, lock_timeout_seconds=300)
        reaction_worker_stop = asyncio.Event()
        reaction_worker_task = create_background_task(reaction_worker.run_forever(stop_event=reaction_worker_stop))
        logger.info("Reaction worker запущен: reaction-worker-1")
    await start_job_workers_runtime(resume=True)
    start_background_task(_supervise_job_workers(), name="job-workers-supervisor")
    logger.info("STARTUP | Legacy режим all запущен")
    await dp.start_polling(
        bot,
        polling_timeout=30,
        handle_as_tasks=True,
        # The runtime shutdown owns the session. Workers may still be
        # uploading media when polling stops; closing Bot API here would
        # interrupt their in-flight delivery before drain completes.
        close_bot_session=False,
    )


async def _supervise_job_workers() -> None:
    await job_workers.supervise(start_job_workers_runtime)


async def start_job_workers_runtime(*, resume: bool = False) -> None:
    if not runtime_ownership.can_start_workers or sender_service is None:
        return
    job_workers.ensure_running({
        "light-worker-1": lambda stop: run_light_worker(db, sender_service, "light-worker-1", stop_event=stop),
        "heavy-worker-1": lambda stop: run_heavy_worker(db, sender_service, "heavy-worker-1", stop_event=stop),
    }, resume=resume)


async def stop_job_workers_runtime(*, wait_until_complete: bool = False) -> None:
    if wait_until_complete:
        await job_workers.stop(
            timeout_sec=WORKER_RESOURCE_POLICY.graceful_shutdown_timeout_sec + 20,
            wait_until_complete=True,
        )
    else:
        await job_workers.stop(timeout_sec=WORKER_RESOURCE_POLICY.graceful_shutdown_timeout_sec + 20)


def _register_user_saas_handlers() -> None:
    global user_handlers_ctx
    ctx = UserHandlersContext(
        bot=bot,
        db=db,
        tenant_service=tenant_service,
        subscription_service=subscription_service,
        usage_service=usage_service,
        limit_service=limit_service,
        user_states=user_states,
        invoice_service=invoice_service,
        billing_service=billing_service,
        payment_service=payment_service,
        recovery_service=recovery_service,
        run_db=run_db,
        answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
        send_message_safe=send_message_safe,
        send_photo_safe=send_photo_safe,
        send_video_safe=send_video_safe,
        send_document_safe=send_document_safe,
        is_admin_user=is_admin_user,
        ensure_user_tenant=ensure_user_tenant,
        is_rule_owned_by_user=is_rule_owned_by_user,
        logger=logger,
        answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
        edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
        invalidate_rich_edit_cache=invalidate_rule_rich_edit_cache,
        get_ui_policy=lambda: ui_policy,
        edit_message_reply_markup_safe=edit_message_reply_markup_safe,
        with_recovery_button=_with_recovery_button,
        recovery_has_items=_recovery_has_items,
        rules_page_size=RULES_PAGE_SIZE,
        get_user_invoices_payload=_get_user_invoices_payload,
        invoice_plan_name=_invoice_plan_name,
        public_invoice_keyboard=_public_invoice_keyboard,
        public_plans_keyboard=_public_plans_keyboard,
        public_usage_keyboard=_public_usage_keyboard,
        get_plan_info=_get_plan_info,
        find_active_manual_payment_intent_for_invoice=find_active_manual_payment_intent_for_invoice,
        find_latest_payment_intent_for_invoice=_find_latest_payment_intent_for_invoice,
        is_supported_receipt_document=_is_supported_receipt_document,
        is_admin_callback=is_admin_callback,
        utc_now_iso=utc_now_iso,
        settings=settings,
        channel_choice_cls=ChannelChoice,
        build_rule_card_payload_cached=build_rule_card_payload_cached,
        build_rule_extra_keyboard=build_rule_extra_keyboard,
        compact_rule_text=compact_rule_text,
        manual_payment_providers=MANUAL_PAYMENT_PROVIDERS,
        manual_payment_active_statuses=MANUAL_PAYMENT_ACTIVE_STATUSES,
    )
    register_user_reaction_handlers(dp, ctx)
    register_user_payment_handlers(dp, ctx)
    register_user_recovery_handlers(dp, ctx)
    register_user_rule_handlers(dp, ctx)
    user_handlers_ctx = ctx



def _register_admin_handlers() -> None:
    global admin_handlers_ctx
    ctx = AdminHandlersContext(
        bot=bot,
        db=db,
        scheduler_service=scheduler_service,
        sender_service=sender_service,
        runtime_context=runtime_context,
            dashboard_tasks=dashboard_tasks,
        run_db=run_db,
        is_admin=is_admin,
        is_admin_callback=is_admin_callback,
        answer_callback_safe=lambda *a, **k: answer_callback_safe(*a, **k),
        answer_callback_safe_once=lambda *a, **k: answer_callback_safe_once(*a, **k),
        send_message_safe=send_message_safe,
        send_photo_safe=send_photo_safe,
        send_video_safe=send_video_safe,
        send_document_safe=send_document_safe,
        copy_message_safe=copy_message_safe,
        forward_message_safe=forward_message_safe,
        get_main_menu=get_main_menu,
        logger=logger,
        reset_user_state=reset_user_state,
        user_states=user_states,
        ensure_rule_workers=ensure_rule_workers,
        stop_all_workers=stop_all_workers,
        parse_callback_parts=parse_callback_parts,
        clamp_page=clamp_page,
        build_faulty_pages=build_faulty_pages,
        build_faulty_inline_keyboard=build_faulty_inline_keyboard,
        build_system_journal_pages=build_system_journal_pages,
        build_system_journal_inline_keyboard=build_system_journal_inline_keyboard,
        edit_message_text_safe=lambda *a, **k: edit_message_text_safe(*a, **k),
        get_channels_menu=get_channels_menu,
        get_diagnostics_menu=get_diagnostics_menu,
        get_system_menu=get_system_menu,
        get_rules_menu=get_rules_menu,
        get_channel_type_keyboard=get_channel_type_keyboard,
        get_entity_kind_keyboard=get_entity_kind_keyboard,
        get_cancel_keyboard=get_cancel_keyboard,
        reply_keyboard_markup_cls=ReplyKeyboardMarkup,
        keyboard_button_cls=KeyboardButton,
        channel_choice_cls=ChannelChoice,
        settings=settings,
        ensure_user_tenant=ensure_user_tenant,
        is_admin_user=is_admin_user,
        parse_channel_history=parse_channel_history,
        telethon_client=telethon_client,
        show_public_user_menu_message=_show_public_user_menu_message,
        validate_forwarding_command=runtime_ownership.validate_forwarding_command,
        start_forwarding=start_forwarding,
        stop_forwarding=stop_forwarding,
        is_posting_active=lambda: posting_active,
        ensure_rule_callback_access=ensure_rule_callback_access,
        show_admin_rule_manager=show_admin_rule_manager,
    )
    register_admin_menu_handlers(dp, ctx)
    register_admin_channel_handlers(dp, ctx)
    register_admin_diagnostics_handlers(dp, ctx)
    register_admin_system_handlers(dp, ctx)
    admin_handlers_ctx = ctx


async def main(role: str = "all"):
    normalized_role = normalize_runtime_role(role)
    logger.info("STARTUP | Инициализация роли %s", normalized_role)
    try:
        preflight_result = run_preflight_checks(normalized_role, settings_obj=settings)
        for message in preflight_result.messages:
            logger.info("PREFLIGHT | %s", message)
    except PreflightError as exc:
        logger.error("PREFLIGHT | Критическая ошибка: %s", exc)
        raise SystemExit(2) from exc

    try:
        await run_runtime_role(
            normalized_role,
            run_bot=_start_bot_role,
            run_scheduler=_start_scheduler_role,
            run_worker=_start_worker_role,
            run_all=_start_all_role,
        )
    finally:
        logger.info("SHUTDOWN | Остановка роли %s", normalized_role)
        shutdown_complete = await _shutdown_runtime(
            stop_workers_runtime=(normalized_role in {"worker", "all"}),
            close_dashboard_tasks=(normalized_role in {"bot", "all"}),
            close_telegram_clients=(normalized_role in {"bot", "worker", "all"}),
            close_bot_session=(normalized_role in {"bot", "worker", "all"}),
        )
        if shutdown_complete:
            logger.info("SHUTDOWN | Роль %s остановлена", normalized_role)
        else:
            logger.error(
                "SHUTDOWN | Роль %s остановлена частично: job workers или задачи кампании "
                "не завершены, Telegram-клиенты оставлены открытыми",
                normalized_role,
            )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Telegram forwarder bot runtime")
    parser.add_argument(
        "--role",
        choices=["bot", "ui", "scheduler", "worker", "all"],
        default="all",
        help="Роль процесса: bot|ui|scheduler|worker|all",
    )
    parser.add_argument(
        "--preflight-only",
        action="store_true",
        help="Проверить preflight и завершить процесс без запуска роли",
    )
    parser.add_argument(
        "--ops-status",
        action="store_true",
        help="Показать operational статус (для smoke-check/runbook) и завершить процесс",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Вывести результат в JSON (используется для operational-скриптов)",
    )
    return parser.parse_args()


dp.message.outer_middleware(UiDatabaseMiddleware())
dp.callback_query.outer_middleware(UiDatabaseMiddleware())
dp.callback_query.outer_middleware(CallbackNavigationMiddleware(answer_callback_safe_once))
dp.callback_query.outer_middleware(DashboardNavigationMiddleware())
_register_admin_handlers()
_register_user_saas_handlers()
register_rule_folder_handlers(dp, SimpleNamespace(
    get_bot=lambda: bot,
    db=db,
    run_db=run_db,
    ensure_user_tenant=ensure_user_tenant,
    ensure_rule_callback_access=ensure_rule_callback_access,
    is_admin_user=is_admin_user,
    answer_callback_safe_once=answer_callback_safe_once,
    edit_message_text_safe=edit_message_text_safe,
    invalidate_rich_edit_cache=invalidate_rule_rich_edit_cache,
    get_ui_policy=lambda: ui_policy,
    send_message_safe=send_message_safe,
    try_delete_message_safe=try_delete_message_safe,
    refresh_rule_card_for_actor=refresh_rule_card_for_actor,
    get_main_menu=get_main_menu,
    user_states=user_states,
    channel_choice_cls=ChannelChoice,
    logger=logger,
))
register_repost_campaign_handlers(dp, campaign_handlers_ctx)
register_repost_campaign_schedule_handlers(dp, campaign_handlers_ctx)
register_repost_campaign_report_handlers(dp, campaign_handlers_ctx)
register_repost_campaign_scheduled_post_handlers(dp, campaign_handlers_ctx)


if __name__ == "__main__":
    args = _parse_args()
    role = normalize_runtime_role(args.role)
    if args.ops_status:
        snapshot = build_operational_snapshot(db).as_dict()
        if args.json:
            print(json.dumps(snapshot, ensure_ascii=False))
        else:
            print(
                "OPS STATUS\n"
                f"- overall_status: {snapshot['overall_status']}\n"
                f"- system_mode: {snapshot['system_mode']}\n"
                f"- roles: {snapshot['roles']}\n"
                f"- role_problems: {snapshot['role_problems']}\n"
                f"- backlog: {snapshot['backlog']}\n"
                f"- restart_loop_symptoms: {snapshot['restart_loop_symptoms']}"
            )
        raise SystemExit(0)

    if args.preflight_only:
        try:
            result = run_preflight_checks(role, settings_obj=settings)
            if args.json:
                print(json.dumps({"ok": result.ok, "role": result.role, "messages": result.messages}, ensure_ascii=False))
            else:
                print(f"PREFLIGHT OK ({result.role})")
                for item in result.messages:
                    print(f"- {item}")
            raise SystemExit(0)
        except PreflightError as exc:
            print(f"PREFLIGHT ERROR: {exc}")
            raise SystemExit(2) from exc

    try:
        asyncio.run(main(role=role))
    except KeyboardInterrupt:
        logger.info("👋 Бот остановлен")
    finally:
        shutdown_ui_db_executor()
        db.close_all_connections()
