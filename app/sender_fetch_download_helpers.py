from __future__ import annotations

import logging
import time
import uuid
from pathlib import Path

from telethon.errors import FloodWaitError

from .transport_policy import TransportRateLimited
from .transport import TelethonTransportProxy

from .config import settings
from .local_bot_api_video_download import try_local_bot_api_video
from .parallel_video_download import VideoDownloadCleanupFailed
from .runtime_utils import run_db
from . import sender_primitives as _sender_primitives

_format_bytes_ru = _sender_primitives._format_bytes_ru
_format_speed_ru = _sender_primitives._format_speed_ru
_format_eta_ru = _sender_primitives._format_eta_ru

logger = logging.getLogger("forwarder")


class SenderFetchDownloadHelpers:
    def __init__(self, owner):
        self.owner = owner

    def _read_client(self):
        return getattr(self.owner, "telethon_read", None) or getattr(self.owner, "telethon", None)

    async def fetch_message(self, source_channel, message_id):
        client = self._read_client()
        if client is None:
            logger.warning("Telethon клиент недоступен для получения сообщения %s/%s", source_channel, message_id)
            return None
        try:
            entity = int(source_channel) if str(source_channel).lstrip("-").isdigit() else source_channel
            return await client.get_messages(entity, ids=message_id)
        except TransportRateLimited:
            raise
        except FloodWaitError as exc:
            raise TransportRateLimited(
                retry_after_seconds=max(1, int(exc.seconds)),
                backend="telethon", op_name="get_messages", key=str(source_channel),
            ) from exc
        except Exception as exc:
            logger.warning("Telethon не смог получить сообщение %s/%s: %s", source_channel, message_id, exc); return None

    async def download_video_source(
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
        started_at = time.monotonic()
        first_progress_at: float | None = None
        last_progress_at: float | None = None
        max_progress_gap_sec = 0.0
        last_progress_bytes = 0
        last_emit_at = 0.0
        last_emit_percent = -1
        last_ui_emit_at = 0.0
        emitted_ui_milestones: set[int] = set()
        ui_milestones = (0, 10, 25, 50, 75, 100)
        ui_min_interval_sec = 20.0

        cache_dir = settings.media_cache_path
        cache_dir.mkdir(parents=True, exist_ok=True)

        message_id = source_message_id or getattr(message, "id", None) or "unknown"
        delivery_part = delivery_id if delivery_id is not None else "manual"
        ext = getattr(getattr(message, "file", None), "ext", None) or ".mp4"
        if not str(ext).startswith("."):
            ext = f".{ext}"
        download_target_path = cache_dir / (
            f"video_src_{delivery_part}_{message_id}_{int(time.time() * 1000)}_{uuid.uuid4().hex}{ext}"
        )

        def progress_callback(current: int, total: int):
            nonlocal last_emit_at, last_emit_percent, last_ui_emit_at
            nonlocal first_progress_at, last_progress_at, max_progress_gap_sec, last_progress_bytes

            now = time.monotonic()
            if current != last_progress_bytes:
                if current > 0:
                    if first_progress_at is None:
                        first_progress_at = now
                    if last_progress_at is not None:
                        max_progress_gap_sec = max(max_progress_gap_sec, now - last_progress_at)
                    last_progress_at = now
                # A reset to zero is display progress, not newly received data.
                last_progress_bytes = current
            elapsed = max(now - started_at, 0.001)
            speed = current / elapsed if elapsed > 0 else 0.0
            percent = int((current / total) * 100) if total else 0
            remaining_bytes = max(total - current, 0)
            eta_sec = (remaining_bytes / speed) if speed > 0 else 0.0

            should_emit = False
            if now - last_emit_at >= 1.0:
                should_emit = True
            if percent >= last_emit_percent + 5:
                should_emit = True
            if current == total and total > 0:
                should_emit = True

            if not should_emit:
                return

            last_emit_at = now
            last_emit_percent = percent

            logger.info(
                "📥 Скачивание видео: %s%% | %s из %s | скорость %s | осталось %s",
                percent,
                _format_bytes_ru(current),
                _format_bytes_ru(total),
                _format_speed_ru(speed),
                _format_eta_ru(eta_sec),
            )

            should_emit_ui = False
            for milestone in ui_milestones:
                if percent >= milestone and milestone not in emitted_ui_milestones:
                    emitted_ui_milestones.add(milestone)
                    should_emit_ui = True
                    break
            if now - last_ui_emit_at >= ui_min_interval_sec:
                should_emit_ui = True

            if should_emit_ui and delivery_id is not None and rule_id is not None:
                last_ui_emit_at = now
                try:
                    self.owner._schedule_video_event_log(
                        event_type="video_download_progress",
                        delivery_id=delivery_id,
                        rule_id=rule_id,
                        post_id=post_id,
                        status="processing",
                        extra={
                            "source_channel": source_channel,
                            "target_id": target_id,
                            "source_message_id": source_message_id,
                            "stage": "download",
                            "percent": percent,
                            "downloaded_bytes": current,
                            "total_bytes": total,
                            "speed_bytes_per_sec": round(speed, 2),
                            "eta_sec": int(eta_sec),
                            "downloaded_human": _format_bytes_ru(current),
                            "total_human": _format_bytes_ru(total),
                            "speed_human": _format_speed_ru(speed),
                            "eta_human": _format_eta_ru(eta_sec),
                        },
                    )
                except Exception:
                    pass

        owns_staging = False
        try:
            logger.info("📥 Начинаю скачивание исходного видео...")

            client = self._read_client()
            if client is None:
                logger.warning("Telethon клиент недоступен для скачивания медиа")
                return None
            owns_staging = True
            file_path = await try_local_bot_api_video(
                self.owner, client, message, download_target_path,
                rule_id=rule_id, source_channel=source_channel,
                source_message_id=source_message_id, delivery_id=delivery_id,
                progress_callback=progress_callback,
            )
            transport = "local_bot_api" if file_path else "telethon"
            logger.info("VIDEO_DOWNLOAD_ROUTE | delivery_id=%s | transport=%s", delivery_id, transport)
            if not file_path:
                owns_staging = isinstance(client, TelethonTransportProxy)
                download = client.download_source_video if owns_staging else client.download_media
                file_path = await download(
                    message,
                    file=str(download_target_path),
                    progress_callback=progress_callback,
                )

            if not file_path:
                logger.warning("Не удалось скачать исходное видео: путь не получен")
                return None

            path = Path(file_path)
            if not path.exists() or not path.is_file():
                logger.warning("Не удалось скачать исходное видео: файл не найден после скачивания")
                return None

            file_size = path.stat().st_size
            if file_size <= 0:
                try:
                    path.unlink(missing_ok=True)
                except Exception:
                    pass
                logger.warning("Не удалось скачать исходное видео: файл пустой")
                return None

            finished_at = time.monotonic()
            elapsed_total = finished_at - started_at
            first_progress_sec = (
                first_progress_at - started_at if first_progress_at is not None else None
            )
            transfer_elapsed_sec = (
                finished_at - first_progress_at if first_progress_at is not None else None
            )
            avg_speed = file_size / elapsed_total if elapsed_total > 0 else 0.0

            logger.info(
                "✅ Скачивание завершено: %s за %.1f сек | средняя скорость %s",
                _format_bytes_ru(file_size),
                elapsed_total,
                _format_speed_ru(avg_speed),
            )

            logger.info(
                "VIDEO_DOWNLOAD_TIMING | delivery_id=%s | elapsed_sec=%.3f | "
                "first_progress_sec=%s | transfer_after_first_progress_sec=%s | "
                "max_progress_gap_sec=%.3f",
                delivery_id, elapsed_total, first_progress_sec, transfer_elapsed_sec,
                max_progress_gap_sec,
            )

            if delivery_id is not None and rule_id is not None:
                try:
                    await run_db(
                        self.owner._log_video_event_sync,
                        event_type="video_download_completed",
                        delivery_id=delivery_id,
                        rule_id=rule_id,
                        post_id=post_id,
                        status="completed",
                        extra={
                            "source_channel": source_channel,
                            "target_id": target_id,
                            "source_message_id": source_message_id,
                            "stage": "download",
                            "file_path": str(path),
                            "transport": transport,
                            "downloaded_bytes": file_size,
                            "total_bytes": file_size,
                            "downloaded_human": _format_bytes_ru(file_size),
                            "elapsed_sec": round(elapsed_total, 2),
                            "first_progress_sec": round(first_progress_sec, 3) if first_progress_sec is not None else None,
                            "transfer_after_first_progress_sec": round(transfer_elapsed_sec, 3) if transfer_elapsed_sec is not None else None,
                            "max_progress_gap_sec": round(max_progress_gap_sec, 3),
                            "avg_speed_bytes_per_sec": round(avg_speed, 2),
                            "avg_speed_human": _format_speed_ru(avg_speed),
                        },
                    )
                except Exception:
                    pass

            return path

        except (FloodWaitError, TransportRateLimited) as exc:
            if not owns_staging:
                try:
                    download_target_path.unlink(missing_ok=True)
                except OSError:
                    logger.warning("Не удалось удалить незавершённую загрузку: %s", download_target_path)
            if isinstance(exc, TransportRateLimited):
                raise
            raise TransportRateLimited(
                retry_after_seconds=max(1, int(exc.seconds)),
                backend="telethon", op_name="download_media",
                key=str(source_channel or "video_source"),
            ) from exc
        except Exception as exc:
            logger.warning("Не удалось скачать исходное видео: %s", exc)
            if isinstance(exc, VideoDownloadCleanupFailed):
                # The owner-fenced terminal finalizer writes the audit and
                # recovery marker together. Never await optional diagnostics first.
                raise

            if delivery_id is not None and rule_id is not None:
                try:
                    await run_db(
                        self.owner._log_video_event_sync,
                        event_type="video_download_failed",
                        delivery_id=delivery_id,
                        rule_id=rule_id,
                        post_id=post_id,
                        status="failed",
                        error_text=str(exc),
                        extra={
                            "source_channel": source_channel,
                            "target_id": target_id,
                            "source_message_id": source_message_id,
                            "stage": "download",
                            "terminal_cleanup": False,
                        },
                    )
                except Exception:
                    pass

            return None
