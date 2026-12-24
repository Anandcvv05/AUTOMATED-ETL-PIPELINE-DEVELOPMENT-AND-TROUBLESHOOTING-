"""
Member 4 - ETL Audit Logging (NovaMart ETL Pipeline)

Manages lifecycle audit records in the existing MySQL `etl_run_log` table
created by Member 3 (`sql/database_schema.sql`), reusing Member 3's
`python/db_connection.py` connector without altering the database schema.

Tracked fields:
- run_id (UUID4, VARCHAR(36))
- batch_name
- start_time (UTC naive DATETIME matching MySQL etl_run_log)
- end_time (UTC naive DATETIME)
- duration (computed in seconds from start_time & end_time)
- status ('running' while active; final: 'success', 'partial_success', 'failed')
- source_count, valid_count, rejected_count, loaded_count
- inserted_count, updated_count
- error_details

When MySQL is unavailable, audit records are also persisted to a local JSONL
fallback log (`reports/audit_fallback_log.jsonl`) so failed executions are
never silently lost.
"""

from __future__ import annotations

import json
import sys
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PYTHON_DIR = PROJECT_ROOT / "python"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"
DEFAULT_FALLBACK_LOG_PATH = DEFAULT_REPORTS_DIR / "audit_fallback_log.jsonl"

VALID_FINAL_STATUSES = frozenset({"success", "partial_success", "failed"})
VALID_ALL_STATUSES = VALID_FINAL_STATUSES | frozenset({"running"})


def _ensure_member3_path() -> None:
    """Ensure Member 3's `python/` directory is importable for db_connection."""
    py_dir_str = str(PYTHON_DIR)
    if py_dir_str not in sys.path:
        sys.path.insert(0, py_dir_str)


def get_db_connection():
    """Obtain a MySQL connection using Member 3's `python/db_connection.py`."""
    _ensure_member3_path()
    from db_connection import get_connection  # type: ignore[import-not-found]

    return get_connection()


def utc_now_naive() -> datetime:
    """Return current UTC datetime without tzinfo (matches Member 3's DATETIME usage)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def generate_run_id() -> str:
    """Generate a unique UUID4 run_id compatible with `etl_run_log.run_id VARCHAR(36)`."""
    return str(uuid.uuid4())


def compute_duration(
    start_time: datetime | str | None,
    end_time: datetime | str | None,
) -> float | None:
    """Compute execution duration in seconds rounded to 4 decimal places."""
    if start_time is None or end_time is None:
        return None
    start_dt = _parse_datetime(start_time)
    end_dt = _parse_datetime(end_time)
    if start_dt is None or end_dt is None:
        return None
    return round(max((end_dt - start_dt).total_seconds(), 0.0), 4)


def _parse_datetime(value: datetime | str | None) -> datetime | None:
    """Safely parse datetime objects or ISO/MySQL datetime strings."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    text = str(value).strip()
    if not text:
        return None
    for fmt in (
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=None) if parsed.tzinfo else parsed
    except ValueError:
        return None


def _format_datetime(value: datetime | str | None) -> str:
    """Format datetime consistently as `YYYY-MM-DD HH:MM:SS` (or empty string)."""
    dt = _parse_datetime(value)
    if dt is None:
        return ""
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def validate_status(status: str, allow_running: bool = False) -> str:
    """Normalise and validate an ETL run status value."""
    normalised = str(status).strip().lower()
    allowed = VALID_ALL_STATUSES if allow_running else VALID_FINAL_STATUSES
    if normalised not in allowed:
        raise ValueError(
            f"Invalid audit status '{status}'. Expected one of: {sorted(allowed)}"
        )
    return normalised


def determine_status(
    source_count: int,
    valid_count: int,
    rejected_count: int,
    loaded_count: int,
    *,
    has_error: bool = False,
    reconciliation_ok: bool = True,
) -> str:
    """
    Determine the final ETL run status following Member 4 rules:
    - 'failed'          when a fatal error occurred, source != valid + rejected (with 0 loaded),
                        or no valid rows could be loaded when valid_count > 0.
    - 'partial_success' when some rows loaded but loaded_count != valid_count,
                        or source count mismatch / reconciliation warning occurred.
    - 'success'         when no error, counts reconcile, and all valid rows are loaded.
    """
    if has_error:
        return "failed"
    if valid_count > 0 and loaded_count == 0:
        return "failed"
    if loaded_count != valid_count:
        return "partial_success"
    if source_count != (valid_count + rejected_count):
        return "partial_success"
    if not reconciliation_ok:
        return "partial_success"
    return "success"


@dataclass
class AuditRecord:
    """Structured representation of a single ETL pipeline execution audit entry."""

    run_id: str
    batch_name: str
    start_time: datetime
    end_time: datetime | None = None
    duration: float | None = None
    status: str = "running"
    source_count: int = 0
    valid_count: int = 0
    rejected_count: int = 0
    loaded_count: int = 0
    inserted_count: int = 0
    updated_count: int = 0
    error_details: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize record into a JSON/CSV-friendly dictionary."""
        data = asdict(self)
        data["start_time"] = _format_datetime(self.start_time)
        data["end_time"] = _format_datetime(self.end_time)
        data["duration"] = (
            self.duration
            if self.duration is not None
            else compute_duration(self.start_time, self.end_time)
        )
        data["error_details"] = self.error_details or ""
        return data


def append_fallback_log(
    record: AuditRecord,
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> Path:
    """Append an audit record to the local JSONL fallback log (used when DB is unavailable)."""
    path = Path(fallback_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record.to_dict(), ensure_ascii=False) + "\n")
    return path


def read_fallback_log(
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> list[dict[str, Any]]:
    """Read audit entries from the local JSONL fallback log, keeping latest state per run_id."""
    path = Path(fallback_path)
    if not path.exists():
        return []
    latest_by_run: dict[str, dict[str, Any]] = {}
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            try:
                entry = json.loads(text)
            except json.JSONDecodeError:
                continue
            run_id = entry.get("run_id")
            if run_id:
                latest_by_run[run_id] = entry
    return list(latest_by_run.values())


def upsert_audit_record_db(connection, record: AuditRecord) -> None:
    """
    Insert or update an AuditRecord in MySQL `etl_run_log`.

    Commits immediately so the run_id exists for foreign-key references from
    `sales` and `rejected_records`, and survives subsequent transaction rollbacks.
    """
    validate_status(record.status, allow_running=True)
    sql = """
        INSERT INTO etl_run_log (
            run_id, batch_name, start_time, end_time, status,
            source_count, valid_count, rejected_count,
            loaded_count, inserted_count, updated_count, error_details
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            batch_name = VALUES(batch_name),
            start_time = VALUES(start_time),
            end_time = VALUES(end_time),
            status = VALUES(status),
            source_count = VALUES(source_count),
            valid_count = VALUES(valid_count),
            rejected_count = VALUES(rejected_count),
            loaded_count = VALUES(loaded_count),
            inserted_count = VALUES(inserted_count),
            updated_count = VALUES(updated_count),
            error_details = VALUES(error_details)
    """
    params = (
        record.run_id,
        record.batch_name,
        _parse_datetime(record.start_time),
        _parse_datetime(record.end_time),
        record.status.lower(),
        int(record.source_count),
        int(record.valid_count),
        int(record.rejected_count),
        int(record.loaded_count),
        int(record.inserted_count),
        int(record.updated_count),
        record.error_details,
    )
    cursor = connection.cursor()
    try:
        cursor.execute(sql, params)
        connection.commit()
    finally:
        cursor.close()


def start_audit_run(
    batch_name: str,
    *,
    run_id: str | None = None,
    start_time: datetime | None = None,
    source_count: int = 0,
    valid_count: int = 0,
    rejected_count: int = 0,
    connection=None,
    connection_factory=None,
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> tuple[AuditRecord, bool]:
    """
    Create and persist an initial `running` entry in `etl_run_log`.

    Returns:
        (record, persisted_to_db)
    """
    record = AuditRecord(
        run_id=run_id or generate_run_id(),
        batch_name=batch_name,
        start_time=start_time or utc_now_naive(),
        status="running",
        source_count=int(source_count),
        valid_count=int(valid_count),
        rejected_count=int(rejected_count),
    )

    if connection is not None:
        upsert_audit_record_db(connection, record)
        return record, True

    own_conn = None
    try:
        factory = connection_factory or get_db_connection
        own_conn = factory()
        upsert_audit_record_db(own_conn, record)
        return record, True
    except Exception:
        append_fallback_log(record, fallback_path=fallback_path)
        return record, False
    finally:
        if own_conn is not None and getattr(own_conn, "is_connected", lambda: False)():
            own_conn.close()


def finalize_audit_run(
    record: AuditRecord,
    *,
    status: str,
    source_count: int | None = None,
    valid_count: int | None = None,
    rejected_count: int | None = None,
    loaded_count: int | None = None,
    inserted_count: int | None = None,
    updated_count: int | None = None,
    error_details: str | None = None,
    end_time: datetime | None = None,
    connection=None,
    connection_factory=None,
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> tuple[AuditRecord, bool]:
    """
    Finalize an AuditRecord with end_time, duration, final status, counts, and error details.

    Enforces status in {'success', 'partial_success', 'failed'}. Always saves to the
    fallback JSONL log if MySQL persistence fails.

    Returns:
        (updated_record, persisted_to_db)
    """
    record.status = validate_status(status, allow_running=False)
    record.end_time = end_time or utc_now_naive()
    record.duration = compute_duration(record.start_time, record.end_time)

    if source_count is not None:
        record.source_count = int(source_count)
    if valid_count is not None:
        record.valid_count = int(valid_count)
    if rejected_count is not None:
        record.rejected_count = int(rejected_count)
    if loaded_count is not None:
        record.loaded_count = int(loaded_count)
    if inserted_count is not None:
        record.inserted_count = int(inserted_count)
    if updated_count is not None:
        record.updated_count = int(updated_count)
    if error_details is not None:
        record.error_details = str(error_details)

    if connection is not None:
        try:
            upsert_audit_record_db(connection, record)
            return record, True
        except Exception as db_err:
            note = f"[DB_AUDIT_ERROR: {db_err}]"
            record.error_details = f"{record.error_details} | {note}" if record.error_details else note
            append_fallback_log(record, fallback_path=fallback_path)
            return record, False

    own_conn = None
    try:
        factory = connection_factory or get_db_connection
        own_conn = factory()
        upsert_audit_record_db(own_conn, record)
        return record, True
    except Exception:
        append_fallback_log(record, fallback_path=fallback_path)
        return record, False
    finally:
        if own_conn is not None and getattr(own_conn, "is_connected", lambda: False)():
            own_conn.close()


def log_failed_run(
    batch_name: str,
    error_details: str,
    *,
    run_id: str | None = None,
    start_time: datetime | None = None,
    source_count: int = 0,
    valid_count: int = 0,
    rejected_count: int = 0,
    loaded_count: int = 0,
    inserted_count: int = 0,
    updated_count: int = 0,
    connection=None,
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> tuple[AuditRecord, bool]:
    """Convenience helper to record a failed pipeline run inside `etl_run_log` (or fallback)."""
    record = AuditRecord(
        run_id=run_id or generate_run_id(),
        batch_name=batch_name,
        start_time=start_time or utc_now_naive(),
    )
    return finalize_audit_run(
        record,
        status="failed",
        source_count=source_count,
        valid_count=valid_count,
        rejected_count=rejected_count,
        loaded_count=loaded_count,
        inserted_count=inserted_count,
        updated_count=updated_count,
        error_details=error_details,
        connection=connection,
        fallback_path=fallback_path,
    )


def fetch_audit_runs(
    connection=None,
    *,
    connection_factory=None,
    include_fallback: bool = True,
    fallback_path: str | Path = DEFAULT_FALLBACK_LOG_PATH,
) -> list[dict[str, Any]]:
    """
    Fetch pipeline run logs from MySQL `etl_run_log` ordered by `start_time DESC`.

    Computes `duration` in seconds dynamically (no schema modification required).
    When `include_fallback=True`, merges any run_ids recorded in the local fallback log
    that are not present in MySQL (e.g., runs that failed because MySQL was down).
    """
    rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    own_conn = None
    active_conn = connection

    query = """
        SELECT
            run_id,
            batch_name,
            start_time,
            end_time,
            TIMESTAMPDIFF(MICROSECOND, start_time, end_time) / 1000000.0 AS duration,
            status,
            source_count,
            valid_count,
            rejected_count,
            loaded_count,
            inserted_count,
            updated_count,
            error_details
        FROM etl_run_log
        ORDER BY start_time DESC
    """

    try:
        if active_conn is None:
            factory = connection_factory or get_db_connection
            own_conn = factory()
            active_conn = own_conn
        cursor = active_conn.cursor(dictionary=True)
        try:
            cursor.execute(query)
            for db_row in cursor.fetchall():
                dur = db_row.get("duration")
                if dur is None:
                    dur = compute_duration(db_row.get("start_time"), db_row.get("end_time"))
                else:
                    dur = round(float(dur), 4)
                entry = {
                    "run_id": str(db_row.get("run_id", "")),
                    "batch_name": db_row.get("batch_name") or "",
                    "start_time": _format_datetime(db_row.get("start_time")),
                    "end_time": _format_datetime(db_row.get("end_time")),
                    "duration": dur if dur is not None else "",
                    "status": str(db_row.get("status", "")).lower(),
                    "source_count": int(db_row.get("source_count") or 0),
                    "valid_count": int(db_row.get("valid_count") or 0),
                    "rejected_count": int(db_row.get("rejected_count") or 0),
                    "loaded_count": int(db_row.get("loaded_count") or 0),
                    "inserted_count": int(db_row.get("inserted_count") or 0),
                    "updated_count": int(db_row.get("updated_count") or 0),
                    "error_details": db_row.get("error_details") or "",
                }
                rows.append(entry)
                seen_ids.add(entry["run_id"])
        finally:
            cursor.close()
    except Exception:
        # Leave rows as whatever was read; fallback log handles DB-unavailable cases
        pass
    finally:
        if own_conn is not None and getattr(own_conn, "is_connected", lambda: False)():
            own_conn.close()

    if include_fallback:
        for entry in read_fallback_log(fallback_path=fallback_path):
            rid = str(entry.get("run_id", ""))
            if rid and rid not in seen_ids:
                rows.append(
                    {
                        "run_id": rid,
                        "batch_name": entry.get("batch_name") or "",
                        "start_time": entry.get("start_time") or "",
                        "end_time": entry.get("end_time") or "",
                        "duration": entry.get("duration") if entry.get("duration") is not None else "",
                        "status": str(entry.get("status", "")).lower(),
                        "source_count": int(entry.get("source_count") or 0),
                        "valid_count": int(entry.get("valid_count") or 0),
                        "rejected_count": int(entry.get("rejected_count") or 0),
                        "loaded_count": int(entry.get("loaded_count") or 0),
                        "inserted_count": int(entry.get("inserted_count") or 0),
                        "updated_count": int(entry.get("updated_count") or 0),
                        "error_details": entry.get("error_details") or "",
                    }
                )
                seen_ids.add(rid)

    rows.sort(key=lambda r: r.get("start_time", ""), reverse=True)
    return rows


if __name__ == "__main__":
    runs = fetch_audit_runs(include_fallback=True)
    print(f"Found {len(runs)} audit run(s).")
    for r in runs[:10]:
        print(
            f"  {r['run_id']} | {r['status']:<15} | src={r['source_count']} "
            f"val={r['valid_count']} rej={r['rejected_count']} load={r['loaded_count']} "
            f"| dur={r['duration']}s | {r['start_time']}"
        )
