"""Read-only live publication snapshots and owner completion notifications."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from itertools import chain, groupby
import json
import logging
from uuid import uuid4

from app.delivery_job_fence import DELIVERY_JOB_TYPES


# Separate tables: never change the publishing, recovery or problem ledgers.
SCHEMA = """
CREATE TABLE IF NOT EXISTS live_status_notification_settings (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    success_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    errors_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    initialized_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS live_status_rule_observations (
    rule_id BIGINT PRIMARY KEY REFERENCES routing(id) ON DELETE CASCADE,
    -- Same representation as routing.last_sent_at; normalized in parse_time.
    last_sent_at TEXT NULL,
    faulty_count BIGINT NOT NULL,
    logical_faulty_count BIGINT NOT NULL DEFAULT 0,
    fault_signature TEXT NOT NULL DEFAULT '',
    logical_total BIGINT NOT NULL DEFAULT 0,
    logical_completed BIGINT NOT NULL DEFAULT 0,
    logical_fault_keys JSONB NULL,
    mode TEXT NULL,
    last_open_scan_key JSONB NULL,
    last_open_scan_at TIMESTAMPTZ NULL
);
ALTER TABLE live_status_rule_observations
    ADD COLUMN IF NOT EXISTS logical_faulty_count BIGINT NOT NULL DEFAULT 0;
ALTER TABLE live_status_rule_observations
    ADD COLUMN IF NOT EXISTS fault_signature TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS logical_total BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS logical_completed BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS logical_fault_keys JSONB NULL,
    ADD COLUMN IF NOT EXISTS mode TEXT NULL,
    ADD COLUMN IF NOT EXISTS last_open_scan_key JSONB NULL,
    ADD COLUMN IF NOT EXISTS last_open_scan_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS logical_completed_keys JSONB NULL,
    ADD COLUMN IF NOT EXISTS reopened BOOLEAN NOT NULL DEFAULT FALSE;
CREATE TABLE IF NOT EXISTS live_status_completion_events (
    id BIGSERIAL PRIMARY KEY,
    rule_id BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('success','errors')),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    send_status TEXT NOT NULL CHECK (send_status IN
        ('pending','sending','sent','uncertain','disabled','failed')),
    claimed_at TIMESTAMPTZ NULL,
    notified_at TIMESTAMPTZ NULL,
    send_started BOOLEAN NOT NULL DEFAULT TRUE
);
-- Existing sending rows may already have reached Telegram; default TRUE is conservative.
ALTER TABLE live_status_completion_events
    ADD COLUMN IF NOT EXISTS send_started BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE live_status_completion_events
    ADD COLUMN IF NOT EXISTS claim_token TEXT NULL;
CREATE INDEX IF NOT EXISTS idx_live_status_completion_pending
    ON live_status_completion_events(id) WHERE send_status='pending';
CREATE INDEX IF NOT EXISTS idx_live_status_completion_sending
    ON live_status_completion_events(claimed_at) WHERE send_status='sending';
CREATE INDEX IF NOT EXISTS idx_live_status_completion_rule
    ON live_status_completion_events(rule_id, id DESC);
"""

# Explicit maintenance migration: never run from ordinary role startup.
# Run when no other role is performing schema initialization.
def ensure_active_jobs_index(client):
    with client.connect_ddl() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(174526031, 2) AS acquired")
            if not cur.fetchone()["acquired"]:
                return
            cur.execute("""
                SELECT indisvalid FROM pg_index
                WHERE indexrelid=to_regclass('idx_live_status_active_jobs_rule')
            """)
            existing = cur.fetchone()
            if existing and existing["indisvalid"]:
                return
            if existing:
                cur.execute("DROP INDEX CONCURRENTLY IF EXISTS idx_live_status_active_jobs_rule")
            try:
                cur.execute("""
                    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_live_status_active_jobs_rule
                    ON jobs ((payload_json->>'rule_id'), status, job_type)
                    WHERE status IN ('pending','leased','processing','retry')
                """)
            except BaseException:
                # Best effort: never drop a valid index after an ambiguous failure.
                try:
                    cur.execute("""
                        SELECT indisvalid FROM pg_index
                        WHERE indexrelid=to_regclass('idx_live_status_active_jobs_rule')
                    """)
                    failed = cur.fetchone()
                    if failed and not failed["indisvalid"]:
                        cur.execute("DROP INDEX CONCURRENTLY IF EXISTS idx_live_status_active_jobs_rule")
                except Exception:
                    logging.getLogger(__name__).exception("LIVE_STATUS_INVALID_INDEX_CLEANUP_FAILED")
                raise


# Use the existing rule/status indexes for cheap background observation.
# In-flight attempts and unresolved publication receipts fence a completion.
# Terminal faulty deliveries remain errors; this view never authorizes replay.
_METADATA_SQL = """
SELECT r.id, r.mode, r.is_active, r.rescan_owner_token, r.rescan_operation,
       r.next_run_at, r.last_sent_at, r.created_date,
       r.source_id, r.source_thread_id, r.target_id, r.target_thread_id,
       s.title AS source_title, t.title AS target_title,
       EXISTS (
           SELECT 1 FROM jobs j WHERE j.payload_json->>'rule_id'=r.id::text
             AND j.status IN ('pending','leased','processing','retry')
             AND j.job_type=ANY(%s)
       ) AS active_job,
       (SELECT j.job_type FROM jobs j WHERE j.payload_json->>'rule_id'=r.id::text
          AND j.status='processing' AND j.job_type=ANY(%s)
        ORDER BY j.job_type LIMIT 1) AS stage,
       EXISTS (SELECT 1 FROM deliveries d WHERE d.rule_id=r.id AND d.status='pending') AS has_pending,
       EXISTS (SELECT 1 FROM deliveries d WHERE d.rule_id=r.id AND d.status='processing') AS has_processing,
       faults.faulty_count, faults.fault_signature, opened.open_signature,
       EXISTS (
           SELECT 1 FROM delivery_attempts a
           LEFT JOIN deliveries d ON d.id=a.delivery_id AND d.rule_id=a.rule_id
           LEFT JOIN telegram_publication_receipts pr ON pr.idempotency_key=a.idempotency_key
           WHERE a.rule_id=r.id AND a.status IN ('sending','accepted','failed_after_send')
             AND a.idempotency_key NOT LIKE 'archived:%%'
             AND a.idempotency_key NOT LIKE '%%:rescan:%%'
             AND (
                 (pr.idempotency_key IS NULL AND d.status IN ('pending','processing'))
                 OR (a.status='accepted' AND pr.rule_id=a.rule_id
                     AND pr.published_ids IS NULL AND pr.manual_review IS NULL)
             )
       ) AS uncertain,
       EXISTS (
           SELECT 1 FROM campaign_top_time_pauses cp
           WHERE cp.target_id=r.target_id
             AND cp.target_thread_id IS NOT DISTINCT FROM r.target_thread_id
             AND cp.status='active' AND cp.ends_at>NOW()
       ) AS advertising_pause
FROM routing r
LEFT JOIN LATERAL (
    SELECT title FROM channels c WHERE c.channel_id=r.source_id
      AND c.thread_id IS NOT DISTINCT FROM r.source_thread_id
      AND c.channel_type='source' AND COALESCE(c.tenant_id,1)=COALESCE(r.tenant_id,1)
    ORDER BY c.is_active DESC,c.id DESC LIMIT 1
) s ON TRUE
LEFT JOIN LATERAL (
    SELECT title FROM channels c WHERE c.channel_id=r.target_id
      AND c.thread_id IS NOT DISTINCT FROM r.target_thread_id
      AND c.channel_type='target' AND COALESCE(c.tenant_id,1)=COALESCE(r.tenant_id,1)
    ORDER BY c.is_active DESC,c.id DESC LIMIT 1
) t ON TRUE
CROSS JOIN LATERAL (
    SELECT COUNT(*) AS faulty_count,
           COALESCE(MD5(STRING_AGG(d.id::text, ',' ORDER BY d.id)), '') AS fault_signature
    FROM deliveries d WHERE d.rule_id=r.id AND d.status='faulty'
) faults
CROSS JOIN LATERAL (
    SELECT COALESCE(MD5(STRING_AGG(d.id::text || ':' || d.status, ',' ORDER BY d.id)), '') AS open_signature
    FROM deliveries d WHERE d.rule_id=r.id
      AND d.status IN ('pending','processing')
) opened
ORDER BY r.id
"""

_LOGICAL_SQL = """
SELECT r.id AS rule_id, r.mode, d.status, p.id AS post_id,
       p.source_channel, p.source_thread_id, p.media_group_id,
       CASE WHEN r.mode='video' THEN p.content_json ELSE NULL END AS content_json
FROM routing r JOIN deliveries d ON d.rule_id=r.id JOIN posts p ON p.id=d.post_id
WHERE r.id=ANY(%s)
ORDER BY r.id, p.id
"""


# Without the optional index, scan active jobs once instead of once per rule.
_METADATA_FALLBACK_SQL = (
    """
    WITH active_jobs AS MATERIALIZED (
        SELECT payload_json->>'rule_id' AS rule_id,
               MIN(job_type) FILTER (WHERE status='processing') AS stage
        FROM jobs
        WHERE status IN ('pending','leased','processing','retry') AND job_type=ANY(%s)
        GROUP BY payload_json->>'rule_id'
    )
    """
    + _METADATA_SQL.replace(
        """       EXISTS (
           SELECT 1 FROM jobs j WHERE j.payload_json->>'rule_id'=r.id::text
             AND j.status IN ('pending','leased','processing','retry')
             AND j.job_type=ANY(%s)
       ) AS active_job,
       (SELECT j.job_type FROM jobs j WHERE j.payload_json->>'rule_id'=r.id::text
          AND j.status='processing' AND j.job_type=ANY(%s)
        ORDER BY j.job_type LIMIT 1) AS stage,""",
        "       (aj.rule_id IS NOT NULL) AS active_job, aj.stage AS stage,",
    ).replace("FROM routing r\n", "FROM routing r\nLEFT JOIN active_jobs aj ON aj.rule_id=r.id::text\n", 1)
)


def _metadata(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT indisvalid FROM pg_index
            WHERE indexrelid=to_regclass('idx_live_status_active_jobs_rule')
        """)
        index = cur.fetchone()
        types = sorted(DELIVERY_JOB_TYPES)
        if index and index["indisvalid"]:
            cur.execute(_METADATA_SQL, (types, types))
        else:
            cur.execute(_METADATA_FALLBACK_SQL, (types,))
        return [dict(row) for row in cur.fetchall()]


def _summaries(repo, conn, ids, *, include_fault_keys=False):
    if not ids:
        return {}
    result = {}
    with conn.cursor(name="live_status_logical") as cur:
        cur.itersize = 512
        cur.execute(_LOGICAL_SQL, (list(ids),))
        for rule_id, group in groupby(cur, key=lambda row: row["rule_id"]):
            first = next(group)
            items = repo._build_rule_logical_items_from_rows(
                rule_id=int(rule_id), rows=chain((first,), group),
                mode=first["mode"], compact=True, include_identity=include_fault_keys,
            )
            # The canonical builder returns a list and the summary is eager.
            # Consume each group before advancing, without copying raw rows.
            summary = repo._summarize_rule_logical_items(
                items, include_fault_keys=include_fault_keys,
            )
            if include_fault_keys:
                summary["open_keys"] = sorted(item["logical_key"] for item in items if not item["is_done"])
                summary["completed_keys"] = (
                    sorted(item["logical_key"] for item in items)
                    if summary["total"] == summary["completed"] else None
                )
            result[int(rule_id)] = summary
    for rule_id in ids:
        if int(rule_id) not in result:
            result[int(rule_id)] = repo._summarize_rule_logical_items(
                [], include_fault_keys=include_fault_keys,
            )
            if include_fault_keys:
                result[int(rule_id)].update(open_keys=[], completed_keys=[])
    return result


def rule_state(row, summary):
    """A drained backlog is not a disabled rule."""
    if row["rescan_owner_token"] or row["rescan_operation"]:
        return "rescan"
    if row["uncertain"]:
        return "uncertain"
    if not row["is_active"]:
        return "paused"
    if row["active_job"] or (summary and summary.get("processing")):
        return "processing"
    if summary is None:
        return "checking"
    if summary.get("pending"):
        return "waiting"
    if summary.get("faulty"):
        return "errors"
    # Physical rows for text/photos are deliberately excluded by the video
    # builder. For repost, a disagreement is an integrity warning, not success.
    if row["mode"] != "video" and (row["has_pending"] or row["has_processing"] or row["faulty_count"]):
        return "attention"
    if not summary.get("total"):
        return "empty"
    if summary["completed"] == summary["total"]:
        return "completed"
    return "attention"


def _event_rows(conn, limit=3, offset=0):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT id, rule_id, kind, payload, created_at, send_status
            FROM live_status_completion_events
            ORDER BY id DESC LIMIT %s OFFSET %s
        """, (limit, offset))
        return [dict(row) for row in cur.fetchall()]


LOGICAL_REFRESH_SECONDS = 120
_SUMMARY_KEYS = ("mode", "source_id", "source_thread_id", "target_id", "target_thread_id",
                 "is_active", "rescan_owner_token", "rescan_operation", "last_sent_at",
                 "has_pending", "has_processing", "active_job", "uncertain", "fault_signature", "open_signature")


# Dashboard only: stagger expensive logical rebuilds, independently of the
# completion observer's safety/reconciliation interval.
DASHBOARD_REFRESH_SECONDS = 300
DASHBOARD_SCAN_BATCH = 16


def _summary_key(row):
    return tuple(row.get(key) for key in _SUMMARY_KEYS)


def _summary_plan(previous, rows, now, max_rules):
    """Retain per-rule timestamps; prioritize missing/changed, then oldest."""
    old = (previous or {}).get("summary_cache", {})
    cache = {int(row["id"]): old[int(row["id"])] for row in rows
             if int(row["id"]) in old}
    dirty = []
    expired = []
    for row in rows:
        rid = int(row["id"])
        entry = cache.get(rid)
        if entry is None or entry["key"] != _summary_key(row):
            dirty.append(rid)
        elif not 0 <= (now - entry["at"]).total_seconds() < DASHBOARD_REFRESH_SECONDS:
            expired.append(rid)
    def age(rid):
        return (cache[rid]["at"] if rid in cache else datetime.min.replace(tzinfo=timezone.utc), rid)
    requested = sorted(dirty, key=age) + sorted(expired, key=age)
    selected = requested if max_rules is None else requested[:max_rules]
    return cache, selected, len(requested) - len(selected)


def read_live_status(repo, *, previous=None, max_rules=None):
    """Read fresh metadata and a bounded batch of canonical logical summaries.

    A changed rule with no new summary is explicitly unknown; unchanged but
    expired summaries can be displayed as last-known while awaiting refresh.
    """
    now = datetime.now(timezone.utc)
    with repo.connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        rows = _metadata(conn)
        cache, selected, refresh_pending = _summary_plan(previous, rows, now, max_rules)
        row_by_id = {int(row["id"]): row for row in rows}
        summaries = _summaries(repo, conn, selected) if selected else {}
        for rid, summary in summaries.items():
            cache[rid] = {"key": _summary_key(row_by_id[rid]), "summary": summary, "at": now}
        events = _event_rows(conn)
        errors = repo.count_uncleared_faulty_deliveries(conn=conn)
        with conn.cursor() as cur:
            cur.execute("SELECT role, last_seen_at FROM runtime_heartbeat")
            roles = [dict(row) for row in cur.fetchall()]
    counts = Counter()
    missing = 0
    stamps = []
    for row in rows:
        entry = cache.get(int(row["id"]))
        valid = entry is not None and entry["key"] == _summary_key(row)
        summary = entry["summary"] if valid else None
        row["summary"] = summary if valid else {}
        row["state"] = rule_state(row, summary)
        counts[row["state"]] += 1
        if valid:
            stamps.append(entry["at"])
        else:
            missing += 1
    return {"rules": rows, "counts": dict(counts), "events": events,
            "roles": roles, "read_at": datetime.now(timezone.utc),
            "logical_read_at": min(stamps, default=now), "summary_cache": cache,
            "summary_missing": missing, "refresh_pending": refresh_pending,
            "uncleared_faulty": errors}


def parse_time(value):
    if not value:
        return None
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def _sent_changed(row, previous, initialized_at):
    last = parse_time(row["last_sent_at"])
    old = parse_time(previous["last_sent_at"]) if previous is not None else initialized_at
    return bool(last and (old is None or last > old))


def _new_rule(row, initialized_at):
    created = parse_time(row["created_date"])
    return bool(created and created > initialized_at)


def preserve_open_baseline(row, previous, initialized_at):
    """Keep new evidence until outstanding work finishes, including first sight."""
    if previous is not None:
        return True
    return _sent_changed(row, None, initialized_at) or bool(
        _new_rule(row, initialized_at) and row["faulty_count"]
    )


def completion_candidate(row, previous, initialized_at):
    """Physical counts only prefilter; the canonical summary decides completion."""
    if (not row["is_active"] or row["rescan_owner_token"] or row["rescan_operation"]
            or row["active_job"] or row["uncertain"]):
        return False
    if row["mode"] != "video" and (row["has_pending"] or row["has_processing"]):
        return False
    if previous is not None and "mode" in previous and previous["mode"] != row["mode"]:
        return False
    if _sent_changed(row, previous, initialized_at):
        return True
    if previous is None:
        return bool(_new_rule(row, initialized_at) and row["faulty_count"])
    return (int(row["faulty_count"]) > int(previous["faulty_count"])
            or row.get("fault_signature", "") != previous.get("fault_signature", ""))


def completion_kind(row, summary, previous, initialized_at):
    """An ignored non-video fault must not generate a completion notification."""
    if previous is not None and "mode" in previous and previous["mode"] != row["mode"]:
        return None
    state = rule_state(row, summary)
    sent_changed = _sent_changed(row, previous, initialized_at)
    if state == "completed":
        if not sent_changed:
            return None
        if previous is not None:
            # A single new live post appended to an already drained backlog
            # is ordinary forwarding, not a new backlog completion.
            total = previous.get("logical_total", 0)
            done = previous.get("logical_completed", 0)
            if (not previous.get("reopened") and total > 0
                    and summary["total"] == total + 1 and summary["completed"] == done + 1):
                return None
        return "success"
    if state != "errors":
        return None
    if previous is None:
        new_fault = _new_rule(row, initialized_at)
    elif previous.get("logical_fault_keys") is not None and "fault_keys" in summary:
        # Membership, not just net count: a recovered item and a newly
        # failed item may coexist in one observation interval.
        new_fault = bool(set(summary["fault_keys"]) - set(previous["logical_fault_keys"]))
    else:
        # Upgrade from a count-only baseline without replaying old faults.
        new_fault = int(summary["faulty"]) > int(previous["logical_faulty_count"])
    return "errors" if new_fault else None


def _snapshot_payload(row, summary):
    return {
        "source": str(row["source_title"] or row["source_id"]),
        "target": str(row["target_title"] or row["target_id"]),
        "source_thread": row["source_thread_id"],
        "target_thread": row["target_thread_id"],
        "total": int(summary["total"]),
        "completed": int(summary["completed"]),
        "faulty": int(summary["faulty"]),
    }


def _ensure_settings(cur):
    cur.execute("""
        INSERT INTO live_status_notification_settings(singleton)
        VALUES(TRUE) ON CONFLICT DO NOTHING
    """)


def _sent_at_key(value):
    """Canonical JSON/text representation for both legacy TEXT and TIMESTAMPTZ."""
    parsed = parse_time(value)
    return parsed.astimezone(timezone.utc).isoformat() if parsed is not None else value


def _open_scan_key(row):
    # This is a cache key, never publication evidence or an eligibility fence.
    return [row["mode"], _sent_at_key(row["last_sent_at"]), row["fault_signature"],
            row["has_pending"], row["has_processing"], row["active_job"], row["uncertain"],
            row.get("open_signature", "")]


def _skip_open_scan(row, old, now):
    if (old is None or old["mode"] != row["mode"] or not row["is_active"]
            or row["rescan_owner_token"] or row["rescan_operation"]):
        return False
    if row["active_job"] or row["uncertain"]:
        return True
    if row["mode"] != "video":
        return row["has_pending"] or row["has_processing"]
    stamp = old["last_open_scan_at"]
    return bool(stamp and old["last_open_scan_key"] == _open_scan_key(row)
                and 0 <= (now - stamp).total_seconds() < LOGICAL_REFRESH_SECONDS)


def _needs_reopen_scan(row, old, now):
    """Check actual logical identities only for a previously drained queue."""
    return bool(
        old and old["mode"] == row["mode"] and row["is_active"]
        and not row["rescan_owner_token"] and not row["rescan_operation"]
        and not old["reopened"] and old["logical_completed_keys"]
        and (row["has_pending"] or row["has_processing"] or row["faulty_count"])
        and not (old["last_open_scan_at"]
                 and old["last_open_scan_key"] == _open_scan_key(row)
                 and 0 <= (now - old["last_open_scan_at"]).total_seconds() < LOGICAL_REFRESH_SECONDS)
    )


def observe_completions(repo):
    """Retry only an explicitly rolled-back serialization conflict."""
    for attempt in range(3):
        try:
            return _observe_completions_once(repo)
        except Exception as exc:
            if getattr(exc, "sqlstate", None) != "40001" or attempt == 2:
                raise
    raise AssertionError("unreachable")


def _observe_completions_once(repo):
    """Observe committed terminal states and persist events and baselines atomically.

    A transaction advisory lock serializes observers. Known open queues do
    not require logical scans; negative reopen scans have a bounded cache.
    """
    with repo.connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cur.execute("SELECT pg_try_advisory_xact_lock(174526031, 1) AS acquired")
            if not cur.fetchone()["acquired"]:
                return 0
            _ensure_settings(cur)
            cur.execute("SELECT * FROM live_status_notification_settings WHERE singleton")
            settings = dict(cur.fetchone())
            cur.execute("SELECT * FROM live_status_rule_observations")
            previous = {int(row["rule_id"]): dict(row) for row in cur.fetchall()}
        rows = _metadata(conn)
        initialized_at = settings["initialized_at"]
        candidates = {
            int(row["id"]) for row in rows
            if completion_candidate(row, previous.get(int(row["id"])), initialized_at)
        }
        # Establish a canonical baseline once; later scan changed fault
        # membership (even count-neutral photo-to-video transitions).
        baselines = {
            int(row["id"]) for row in rows
            if int(row["id"]) not in previous
            or previous[int(row["id"])]["logical_fault_keys"] is None
            or (previous[int(row["id"])]["logical_completed_keys"] is None
                and previous[int(row["id"])]["logical_total"] > 0
                and previous[int(row["id"])]["logical_total"] == previous[int(row["id"])]["logical_completed"])
            or row["mode"] != previous[int(row["id"])]["mode"]
            or row.get("fault_signature", "") != previous[int(row["id"])]["fault_signature"]
        }
        watched = candidates | baselines
        now = datetime.now(timezone.utc)
        scan_ids = sorted(
            int(row["id"]) for row in rows
            if _needs_reopen_scan(row, previous.get(int(row["id"])), now)
            or (int(row["id"]) in watched
                and not _skip_open_scan(row, previous.get(int(row["id"])), now)
                and (row["is_active"] or int(row["id"]) not in previous
                     or previous[int(row["id"])]["mode"] != row["mode"]
                     or row["rescan_owner_token"] or row["rescan_operation"]))
        )
        summaries = _summaries(repo, conn, scan_ids, include_fault_keys=True) if scan_ids else {}
        created = 0
        settings_locked = False
        with conn.cursor() as cur:
            for row in rows:
                rid = int(row["id"])
                old = previous.get(rid)
                mode_changed = old is not None and old["mode"] != row["mode"]
                rescanning = bool(row["rescan_owner_token"] or row["rescan_operation"])
                summary = summaries.get(rid)
                if old is not None and not row["is_active"] and not mode_changed and not rescanning:
                    # Preserve new evidence until the rule is resumed.
                    continue
                if _needs_reopen_scan(row, old, now) and summary is not None:
                    if set(summary["open_keys"]).intersection(old["logical_completed_keys"]):
                        cur.execute("UPDATE live_status_rule_observations SET reopened=TRUE WHERE rule_id=%s", (rid,))
                        old["reopened"] = True
                    else:
                        # Unchanged open deliveries cannot reveal a new reopen.
                        # Bound negative checks in both publication modes.
                        cur.execute("""
                            UPDATE live_status_rule_observations
                            SET last_open_scan_key=%s::jsonb,last_open_scan_at=NOW()
                            WHERE rule_id=%s
                        """, (json.dumps(_open_scan_key(row)), rid))
                kind = (
                    completion_kind(row, summary, old, initialized_at)
                    if rid in candidates and summary is not None else None
                )
                if kind is not None:
                    if not settings_locked:
                        # Serialize event creation with category changes. A
                        # changed row under REPEATABLE READ aborts this snapshot.
                        cur.execute("SELECT * FROM live_status_notification_settings WHERE singleton FOR SHARE")
                        settings = dict(cur.fetchone())
                        settings_locked = True
                    enabled = settings["success_enabled" if kind == "success" else "errors_enabled"]
                    cur.execute("""
                        INSERT INTO live_status_completion_events(rule_id,kind,payload,send_status)
                        VALUES(%s,%s,%s::jsonb,%s)
                    """, (rid, kind, json.dumps(_snapshot_payload(row, summary), ensure_ascii=False),
                          "pending" if enabled else "disabled"))
                    created += 1
                # Never consume evidence while an actual job, unresolved
                # publication or relevant processing delivery is outstanding.
                # Retain the prior drained logical counts until the entire
                # backlog settles. Excluded photos do not keep video open.
                open_now = row["active_job"] or row["uncertain"] or (
                    bool(summary.get("processing") or summary.get("pending")) if summary is not None
                    else row["has_processing"] or row["has_pending"]
                )
                # For a pre-existing rule first observed mid-cycle, retain its
                # current fault identities but do not consume the recent send.
                first_open = (old is None and row["is_active"] and open_now
                              and not rescanning and not _new_rule(row, initialized_at)
                              and _sent_changed(row, None, initialized_at))
                if (row["is_active"] and open_now and not rescanning and not mode_changed
                        and not first_open and preserve_open_baseline(row, old, initialized_at)):
                    if old is None:
                        # A new rule may already have sent or failed work.
                        # Persist only a pre-evidence baseline and scan key:
                        # the eventual terminal snapshot still reports it.
                        cur.execute("""
                            INSERT INTO live_status_rule_observations(
                                rule_id,last_sent_at,faulty_count,mode,logical_fault_keys,
                                last_open_scan_key,last_open_scan_at)
                            VALUES(%s,%s,0,%s,'[]'::jsonb,%s::jsonb,NOW())
                        """, (rid, initialized_at.isoformat(), row["mode"],
                              json.dumps(_open_scan_key(row))))
                    elif summary is not None:
                        # Keep the drained baseline intact; only record the
                        # observation of a still-open logical queue.
                        cur.execute("""
                            UPDATE live_status_rule_observations
                            SET last_open_scan_key=%s::jsonb,last_open_scan_at=NOW()
                            WHERE rule_id=%s
                        """, (json.dumps(_open_scan_key(row)), rid))
                    elif (old is not None and (row["active_job"] or row["uncertain"])
                          and old["last_open_scan_key"] is not None
                          and old["last_open_scan_key"] != _open_scan_key(row)):
                        # Invalidate a stale observation when a fence changes.
                        # An unchanged negative reopen check remains reusable.
                        cur.execute("""
                            UPDATE live_status_rule_observations
                            SET last_open_scan_key=NULL,last_open_scan_at=NULL WHERE rule_id=%s
                        """, (rid,))
                    continue
                if summary is not None:
                    logical_faults = int(summary["faulty"])
                    fault_keys = summary["fault_keys"]
                elif not row["faulty_count"]:
                    logical_faults = 0
                    fault_keys = []
                else:
                    logical_faults = int(old["logical_faulty_count"]) if old else 0
                    fault_keys = old["logical_fault_keys"] if old else None
                logical_total = int(summary["total"]) if summary is not None else int(old["logical_total"]) if old else 0
                logical_completed = int(summary["completed"]) if summary is not None else int(old["logical_completed"]) if old else 0
                baseline_sent = _sent_at_key(initialized_at if first_open else row["last_sent_at"])
                completed_keys = (summary["completed_keys"] if summary is not None
                                  else old["logical_completed_keys"] if old else None)
                new = (baseline_sent, int(row["faulty_count"]), logical_faults,
                       row["fault_signature"], logical_total, logical_completed, row["mode"],
                       fault_keys, completed_keys, False)
                fields = ("last_sent_at", "faulty_count", "logical_faulty_count",
                          "fault_signature", "logical_total", "logical_completed", "mode",
                          "logical_fault_keys", "logical_completed_keys", "reopened")
                if old and new == (_sent_at_key(old["last_sent_at"]), *(old[field] for field in fields[1:])):
                    continue
                cur.execute("""
                    INSERT INTO live_status_rule_observations(
                        rule_id,last_sent_at,faulty_count,logical_faulty_count,
                        fault_signature,logical_total,logical_completed,mode,logical_fault_keys,
                        logical_completed_keys,reopened)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s)
                    ON CONFLICT(rule_id) DO UPDATE SET last_sent_at=EXCLUDED.last_sent_at,
                        faulty_count=EXCLUDED.faulty_count,
                        logical_faulty_count=EXCLUDED.logical_faulty_count,
                        fault_signature=EXCLUDED.fault_signature,
                        logical_total=EXCLUDED.logical_total,
                        logical_completed=EXCLUDED.logical_completed,
                        mode=EXCLUDED.mode,logical_fault_keys=EXCLUDED.logical_fault_keys,
                        logical_completed_keys=EXCLUDED.logical_completed_keys,reopened=FALSE,
                        last_open_scan_key=NULL,last_open_scan_at=NULL
                """, (rid, *new[:7], json.dumps(fault_keys) if fault_keys is not None else None,
                      json.dumps(completed_keys) if completed_keys is not None else None, False))
        return created


def notification_settings(repo):
    with repo.connect() as conn:
        with conn.cursor() as cur:
            _ensure_settings(cur)
            cur.execute("SELECT success_enabled,errors_enabled FROM live_status_notification_settings WHERE singleton")
            return dict(cur.fetchone())


def set_notification(repo, kind, enabled):
    column = {"success": "success_enabled", "errors": "errors_enabled"}[kind]
    with repo.connect() as conn:
        with conn.cursor() as cur:
            _ensure_settings(cur)
            cur.execute(f"UPDATE live_status_notification_settings SET {column}=%s WHERE singleton", (bool(enabled),))
            if not enabled:
                cur.execute("""
                    UPDATE live_status_completion_events SET send_status='disabled'
                    WHERE kind=%s AND (send_status='pending'
                        OR (send_status='sending' AND NOT send_started))
                """, (kind,))


def notification_history(repo, page, size=10):
    with repo.connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            cur.execute("SELECT COUNT(*) AS n FROM live_status_completion_events")
            count = int(cur.fetchone()["n"])
        pages = max(1, (count + size - 1) // size)
        page = max(0, min(page, pages - 1))
        return _event_rows(conn, size, page * size), page, pages


def claim_notification(repo):
    """Commit a claim before sending; do not blindly repeat an ambiguous send."""
    with repo.connect() as conn:
        with conn.cursor() as cur:
            _ensure_settings(cur)
            cur.execute("SELECT singleton FROM live_status_notification_settings WHERE singleton FOR UPDATE")
            cur.execute("""
                UPDATE live_status_completion_events
                SET send_status=CASE WHEN send_started THEN 'uncertain' ELSE 'pending' END,
                    claimed_at=NULL, claim_token=NULL
                WHERE send_status='sending' AND claimed_at < NOW()-INTERVAL '5 minutes'
            """)
            cur.execute("""
                UPDATE live_status_completion_events e SET send_status='disabled'
                FROM live_status_notification_settings s
                WHERE s.singleton AND e.send_status='pending'
                  AND ((e.kind='success' AND NOT s.success_enabled)
                    OR (e.kind='errors' AND NOT s.errors_enabled)
                    OR NOT EXISTS (SELECT 1 FROM routing r WHERE r.id=e.rule_id))
            """)
            cur.execute("""
                WITH candidate AS (
                    SELECT id FROM live_status_completion_events
                    WHERE send_status='pending' ORDER BY id
                    FOR UPDATE SKIP LOCKED LIMIT 1
                )
                UPDATE live_status_completion_events e
                SET send_status='sending', claimed_at=NOW(), send_started=FALSE, claim_token=%s
                FROM candidate c WHERE e.id=c.id
                RETURNING e.id,e.rule_id,e.kind,e.payload,e.created_at,e.send_status,e.claim_token
            """, (uuid4().hex,))
            row = cur.fetchone()
            return dict(row) if row else None


def begin_notification(repo, event_id, claim_token):
    """Serialize send admission with category changes; do not hold locks over Telegram."""
    with repo.connect() as conn:
        with conn.cursor() as cur:
            _ensure_settings(cur)
            cur.execute("SELECT singleton FROM live_status_notification_settings WHERE singleton FOR UPDATE")
            # Serialize admission with rule deletion. Once admitted, the
            # external send cannot be recalled, just as with category disable.
            cur.execute("""
                SELECT r.id FROM routing r
                JOIN live_status_completion_events e ON e.rule_id=r.id
                WHERE e.id=%s AND e.claim_token=%s AND e.send_status='sending'
                AND NOT e.send_started FOR KEY SHARE OF r
            """, (event_id, claim_token))
            if cur.fetchone() is None:
                cur.execute("""
                    UPDATE live_status_completion_events SET send_status='disabled'
                    WHERE id=%s AND claim_token=%s AND send_status='sending' AND NOT send_started
                """, (event_id, claim_token))
                return False
            cur.execute("""
                UPDATE live_status_completion_events e SET send_started=TRUE, claimed_at=NOW()
                FROM live_status_notification_settings s
                WHERE s.singleton AND e.id=%s AND e.send_status='sending'
                  AND e.claim_token=%s AND NOT e.send_started
                  AND ((e.kind='success' AND s.success_enabled)
                    OR (e.kind='errors' AND s.errors_enabled))
                RETURNING e.id
            """, (event_id, claim_token))
            return cur.fetchone() is not None


def finish_notification(repo, event_id, claim_token, outcome):
    if outcome not in {"sent", "pending", "uncertain", "failed"}:
        raise ValueError("Invalid notification outcome")
    with repo.connect() as conn:
        with conn.cursor() as cur:
            if outcome == "pending":
                # A definite rejection may be retried only while the category is enabled.
                _ensure_settings(cur)
                cur.execute("SELECT singleton FROM live_status_notification_settings WHERE singleton FOR UPDATE")
                cur.execute("""
                    UPDATE live_status_completion_events e
                    SET send_status=CASE WHEN ((e.kind='success' AND s.success_enabled)
                        OR (e.kind='errors' AND s.errors_enabled))
                        AND EXISTS (SELECT 1 FROM routing r WHERE r.id=e.rule_id)
                        THEN 'pending' ELSE 'disabled' END,
                        notified_at=NULL, claimed_at=NULL, claim_token=NULL
                    FROM live_status_notification_settings s
                    WHERE s.singleton AND e.id=%s AND e.send_status='sending' AND e.claim_token=%s
                """, (event_id, claim_token))
            else:
                cur.execute("""
                    UPDATE live_status_completion_events
                    SET send_status=%s, notified_at=CASE WHEN %s='sent' THEN NOW() ELSE NULL END
                    WHERE id=%s AND send_status='sending' AND claim_token=%s
                """, (outcome, outcome, event_id, claim_token))


def notification_failure_status(reason):
    # These are definitive rejections from UIErrorPolicy._classify_bad_request.
    if reason in {
        "forbidden", "chat_not_found", "telegram_bad_request_unknown",
        "callback_query_too_old", "callback_query_invalid", "message_not_modified",
        "message_to_edit_not_found", "message_cant_be_edited", "message_id_invalid",
        "message_to_delete_not_found", "message_cant_be_deleted", "no_text_to_edit",
    }:
        return "failed"
    return "uncertain"
