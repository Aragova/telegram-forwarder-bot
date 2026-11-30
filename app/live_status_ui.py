"""Rich and classic views for the owner's live publication dashboard."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import escape

from aiogram.types import InlineKeyboardMarkup

from app.live_status_repository import parse_time
from app.repository_models import USER_TZ
from app.user_ui import build_button

STATE_LABELS = {
    "waiting": "🟢 Ожидает публикации", "processing": "⚡ В работе",
    "completed": "🏁 Очередь завершена", "errors": "⚠️ Завершено с ошибками",
    "paused": "⏸ На паузе", "rescan": "🔄 Пересканирование",
    "uncertain": "⚠️ Требуется подтверждение отправки",
    "empty": "⚪ Нет публикаций", "attention": "⚠️ Требуется проверка",
}
STAGES = {
    "video_download": "📥 Скачивание видео", "video_process": "🎬 Обработка видео",
    "video_send": "📤 Отправка видео", "video_delivery": "📤 Отправка видео",
    "repost_single": "📤 Отправка поста",
    "repost_album": "📤 Отправка альбома",
}
SEND_LABELS = {
    "pending": "Ожидает отправки", "sending": "Отправляется",
    "sent": "Отправлено", "uncertain": "Доставка уведомления не подтверждена",
    "disabled": "Уведомление отключено", "failed": "Не удалось доставить уведомление",
}
PAGE_SIZE = 10


def number(value):
    return f"{int(value):,}".replace(",", " ")


def time_label(value, *, full=False):
    dt = parse_time(value)
    if dt is None:
        return "не запланировано"
    local = dt.astimezone(USER_TZ)
    return local.strftime("%d.%m.%Y %H:%M" if full else "%d.%m %H:%M")


def _short(value, limit=52):
    clean = " ".join(str(value).split())
    return clean if len(clean) <= limit else clean[:limit-1] + "…"


def _channel(value, thread, limit=52):
    suffix = f" · тема {thread}" if thread else ""
    return _short(value, max(8, limit-len(suffix))) + suffix


def route(row):
    return (
        _channel(row["source_title"] or row["source_id"], row["source_thread_id"])
        + " → " +
        _channel(row["target_title"] or row["target_id"], row["target_thread_id"])
    )


@dataclass
class View:
    lines: list[str] = field(default_factory=list)
    rich: list[str] = field(default_factory=list)
    classic_rows: list = field(default_factory=list)
    footer_rows: list = field(default_factory=list)
    refresh_delay: int = 30

    def line(self, text=""):
        self.lines.append(text)
        self.rich.append(f"<p>{text}</p>" if text else "<p>&#160;</p>")

    def buttons(self, *specs, footer=False):
        row = []
        rich = []
        for label, callback, style in specs:
            row.append(build_button(text=label, callback_data=callback, style=style))
            attrs = f' style="{escape(style, quote=True)}"' if style else ""
            rich.append(
                f'<tg-button type="callback_data"{attrs} data="{escape(callback, quote=True)}">'
                f'{escape(label)}</tg-button>'
            )
        if footer:
            self.footer_rows.append(row)
        else:
            self.classic_rows.append(row)
            self.rich.append('<tg-button-row align="center">' + "".join(rich) + "</tg-button-row>")

    @property
    def text(self):
        return "\n".join(self.lines)

    @property
    def rich_html(self):
        return "\n".join(self.rich)

    @property
    def keyboard(self):
        return InlineKeyboardMarkup(inline_keyboard=self.classic_rows + self.footer_rows)

    @property
    def footer(self):
        return InlineKeyboardMarkup(inline_keyboard=self.footer_rows)


def _rule_button(v, row, style="primary"):
    v.line(escape(route(row)))
    v.buttons((f'📂 Правило №{row["id"]}', f'rule_card:{row["id"]}', style))


def _event_title(event):
    return "🏁 Очередь завершена" if event["kind"] == "success" else "⚠️ Очередь завершена с ошибками"


def home_view(snapshot, *, running, forwarding_active):
    v = View()
    v.refresh_delay = 5 if snapshot.get("refresh_pending") else 30
    v.line("📊 <b>ЖИВОЙ СТАТУС</b>")
    roles = {row["role"]: parse_time(row["last_seen_at"]) for row in snapshot["roles"]}
    now = datetime.now(timezone.utc)
    healthy = all(roles.get(role) and -5 <= (now-roles[role]).total_seconds() < 15
                  for role in ("bot", "scheduler", "worker"))
    v.line("🟢 Все сервисы на связи" if healthy else "⚠️ Проверьте состояние сервисов")
    if forwarding_active is False:
        v.line("⏸ Планировщик остановлен")
    v.line()
    rows = snapshot["rules"]
    counts = snapshot["counts"]
    missing = snapshot.get("summary_missing", 0)
    active = counts.get("waiting", 0) + counts.get("processing", 0)
    finished = counts.get("completed", 0) + counts.get("errors", 0)
    remaining = sum(r["summary"].get("pending", 0) + r["summary"].get("processing", 0) for r in rows)
    faults = snapshot.get("uncleared_faulty")
    fault_label = number(faults) if faults is not None else "уточняется"
    def count_label(value):
        return "уточняется" if missing else number(value)
    v.line("📋 <b>ПРАВИЛА И ПУБЛИКАЦИИ</b>")
    v.line(f"🟢 Активные: <b>{count_label(active)}</b>")
    v.line(f"🏁 Завершены: <b>{count_label(finished)}</b>")
    v.line(f"📦 Осталось отправить: <b>{count_label(remaining)}</b>")
    v.line(f"⚠️ Ошибки доставки: <b>{fault_label}</b>")
    if missing:
        v.line(f"⏳ Уточняются данные правил: {number(missing)} из {number(len(rows))}")
    elif snapshot.get("refresh_pending"):
        v.line("⏳ Обновляются ранее рассчитанные счётчики")
    other = [(label, counts.get(key, 0)) for key, label in (
        ("paused", "⏸ Пауза"), ("rescan", "🔄 Пересканирование"),
        ("uncertain", "⚠️ Без подтверждения"), ("empty", "⚪ Пустые"),
        ("attention", "⚠️ Проверка"),
    ) if counts.get(key)]
    if other:
        v.line(" · ".join(f"{label}: <b>{number(n)}</b>" for label,n in other))
    current = [r for r in rows if r["state"] == "processing"]
    v.line()
    v.line("⚡ <b>ТЕКУЩИЕ ЗАДАЧИ</b>")
    if not current:
        v.line("Нет активных задач" if not missing else "Данные уточняются")
    for row in current[:3]:
        v.line(f'<b>№{row["id"]}</b> · {STAGES.get(row["stage"], "⏳ Задача ожидает выполнения")}')
        v.line(escape(route(row)))
    if len(current) > 3:
        v.line(f'Ещё {number(len(current)-3)} в работе')
    v.line()
    v.line("📅 <b>БЛИЖАЙШИЕ ПУБЛИКАЦИИ</b>")
    due = [
        r for r in rows if forwarding_active is not False and r["state"] == "waiting"
        and r["summary"].get("pending", 0) and parse_time(r["next_run_at"])
        and not r["advertising_pause"]
    ]
    due.sort(key=lambda r: (parse_time(r["next_run_at"]), r["id"]))
    if not due:
        v.line("Нет запланированных публикаций" if not missing else "Данные уточняются")
    for row in due[:3]:
        v.line(f'🕒 <b>{time_label(row["next_run_at"])} · №{row["id"]}</b>')
        v.line(escape(route(row)))
        v.line(f'Осталось: <b>{number(row["summary"]["pending"])}</b>')
        v.line()
    if not due:
        v.line()
    v.line("🔔 <b>ПОСЛЕДНИЕ ЗАВЕРШЕНИЯ</b>")
    if not snapshot["events"]:
        v.line("Новых завершений пока нет")
    for event in snapshot["events"]:
        v.line(f'{_event_title(event)} · №{event["rule_id"]} · {time_label(event["created_at"])}')
    v.line()
    stamp = snapshot["read_at"].astimezone(USER_TZ).strftime("%H:%M:%S")
    v.line(f"<i>Обновлено: {stamp}</i>")
    v.line("🟢 Автообновление включено" if running else "⏸ Автообновление на паузе")
    for group in (current[:3], due[:3]):
        if group:
            v.buttons(*[(f'№{r["id"]}', f'rule_card:{r["id"]}', None) for r in group], footer=True)
    v.buttons(("📋 Все правила", "rf:list:-1:0", "primary"),
              (f"🏁 Завершённые · {finished}" if not missing else "🏁 Завершённые", "dashboard_done:0", "success"), footer=True)
    v.buttons((f"⚠️ Ошибки · {fault_label}", "faulty_page:0", "danger" if faults else None),
              ("🔔 Уведомления", "dashboard_notifications", None), footer=True)
    v.buttons(("🧾 Журнал событий", "syslog_page:all:0", None),
              ("⚙️ Диагностика", "diag_center", None), footer=True)
    v.buttons(("🔄 Обновить", "dashboard_refresh", "primary"),
              ("⏸ Пауза" if running else "▶️ Возобновить", "dashboard_stop" if running else "dashboard_resume", None),
              footer=True)
    v.buttons(("⬅️ Назад", "dashboard_back", None), footer=True)
    return v


def completed_view(snapshot, page):
    rows = [r for r in snapshot["rules"] if r["state"] in {"completed", "errors"}]
    rows.sort(key=lambda r: (parse_time(r["last_sent_at"]) or datetime.min.replace(tzinfo=timezone.utc), r["id"]), reverse=True)
    pages = max(1, (len(rows)+PAGE_SIZE-1)//PAGE_SIZE)
    page = max(0, min(page, pages-1))
    v = View()
    v.line("🏁 <b>ЗАВЕРШЁННЫЕ ПРАВИЛА</b>")
    if snapshot.get("summary_missing"):
        v.line(f"Подтверждено: <b>{number(len(rows))}</b> · данные уточняются")
        v.line(f"Страница {page+1}/{pages}")
    else:
        v.line(f"Всего: <b>{number(len(rows))}</b> · страница {page+1}/{pages}")
    if not rows:
        v.line("Данные уточняются" if snapshot.get("summary_missing") else "Завершённых очередей пока нет.")
    for row in rows[page*PAGE_SIZE:(page+1)*PAGE_SIZE]:
        s = row["summary"]
        v.line()
        v.line(f'{STATE_LABELS[row["state"]]} · <b>{number(s["completed"])} из {number(s["total"])}</b>')
        if s["faulty"]:
            v.line(f'С ошибками: {number(s["faulty"])}')
        _rule_button(v, row, "success" if row["state"] == "completed" else "danger")
    _pagination(v, "dashboard_done", page, pages)
    if snapshot.get("summary_missing") or snapshot.get("refresh_pending"):
        v.buttons(("🔄 Обновить список", f"dashboard_done:{page}", "primary"), footer=True)
    v.buttons(("⬅️ Живой статус", "dashboard_home", None), footer=True)
    return v


def _pagination(v, prefix, page, pages):
    if pages <= 1:
        return
    start = max(0, min(page-2, pages-5))
    v.buttons(*[(f"· {i+1} ·" if i==page else str(i+1), f"{prefix}:{i}", "primary" if i==page else None)
                for i in range(start, min(start+5, pages))], footer=True)


def settings_view(prefs):
    v = View()
    v.line("🔔 <b>УВЕДОМЛЕНИЯ</b>")
    v.line("Сообщения приходят в личный чат, даже если живой статус закрыт.")
    v.line()
    for key, label in (("success", "Успешное завершение очереди"),
                       ("errors", "Завершение с ошибками")):
        enabled = prefs[f"{key}_enabled"]
        v.buttons((f"{'🟢' if enabled else '⚪'} {label}", f"dashboard_notify:{key}:{int(not enabled)}",
                   "success" if enabled else None))
    v.line("Системные предупреждения работают отдельно.")
    v.buttons(("🧾 История уведомлений", "dashboard_history:0", "primary"))
    v.buttons(("⬅️ Живой статус", "dashboard_home", None), footer=True)
    return v


def history_view(events, page, pages):
    v = View()
    v.line("🧾 <b>ИСТОРИЯ УВЕДОМЛЕНИЙ</b>")
    v.line(f"Страница {page+1}/{pages}")
    if not events:
        v.line("История пока пуста.")
    for event in events:
        p = event["payload"]
        v.line()
        v.line(f'{_event_title(event)} · <b>№{event["rule_id"]}</b>')
        v.line(f'{time_label(event["created_at"], full=True)} · {number(p["completed"])} из {number(p["total"])}')
        v.line(SEND_LABELS[event["send_status"]])
        v.buttons((f'📂 Правило №{event["rule_id"]}', f'rule_card:{event["rule_id"]}', "primary"))
    _pagination(v, "dashboard_history", page, pages)
    v.buttons(("⬅️ Уведомления", "dashboard_notifications", None), footer=True)
    return v


def notification_view(event):
    p = event["payload"]
    v = View()
    v.line(f"<b>{_event_title(event).upper()}</b>")
    v.line(f'📋 <b>Правило №{event["rule_id"]}</b>')
    v.line(f'📥 Источник: {escape(_channel(p["source"], p.get("source_thread"), 120))}')
    v.line(f'📤 Получатель: {escape(_channel(p["target"], p.get("target_thread"), 120))}')
    v.line()
    v.line(f'📦 Всего постов: <b>{number(p["total"])}</b>')
    v.line(f'✅ Завершено: <b>{number(p["completed"])}</b>')
    v.line(f'⚠️ С ошибками: <b>{number(p["faulty"])}</b>')
    v.line(f'🕒 Зафиксировано: {time_label(event["created_at"], full=True)}')
    v.line()
    if event["kind"] == "success":
        v.line("На момент завершения в очереди не осталось элементов к отправке. Правило остаётся включённым и ждёт новые посты.")
    else:
        v.line("Часть публикаций завершилась с ошибками или без подтверждения. Откройте правило и проверьте ошибки.")
        v.buttons(("⚠️ Посмотреть ошибки", "faulty_page:0", "danger"))
    v.buttons(("📂 Открыть правило", f'rule_card:{event["rule_id"]}', "primary"))
    v.buttons(("📊 Живой статус", "dashboard_home", None), footer=True)
    return v
