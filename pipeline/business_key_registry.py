"""
NEXUS AI - BUSINESS KEY REGISTRY

Remembers the analyst-approved business key (primary key) of every
dataset so it does not have to be rediscovered and re-approved on
every run.

Storage:
    Primary  : Databricks Delta table (business_key_registry)
    Fallback : local JSON file (data/business_key_registry.json),
               used only when Databricks is not reachable.

Rules:
    * One ACTIVE key per dataset_id.
    * A saved key is never trusted blindly. The Business Key Agent
      revalidates it (NULLs + uniqueness) on both snapshots every run.
    * If a saved key fails revalidation it is marked INVALIDATED and
      normal discovery + analyst approval starts again.
"""

import json
from datetime import datetime, timezone
from pathlib import Path

from pipeline.ingestion import execute_query, get_full_table_name

from config.settings import business_key_registry_table


LOCAL_REGISTRY_FILE = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "business_key_registry.json"
)


# ============================================================
# 1. HELPERS
# ============================================================

def _now():
    return datetime.now(timezone.utc).isoformat()


def _escape(value):
    if value is None:
        return ""
    return str(value).replace("\\", "\\\\").replace("'", "''")


def _clean_key(key_columns):
    """Return an ordered, de-duplicated list of column names."""

    if isinstance(key_columns, str):
        key_columns = [
            item.strip()
            for item in key_columns.split(",")
        ]

    cleaned = []
    seen = set()

    for column in key_columns or []:

        if isinstance(column, dict):
            column = (
                column.get("column_name")
                or column.get("name")
                or column.get("column")
            )

        if not isinstance(column, str):
            continue

        column = column.strip()

        if column and column.lower() not in seen:
            cleaned.append(column)
            seen.add(column.lower())

    return cleaned


def get_registry_table():
    return get_full_table_name(business_key_registry_table)


# ============================================================
# 2. DATABRICKS TABLE
# ============================================================

def create_registry_table():

    execute_query(f"""
        CREATE TABLE IF NOT EXISTS {get_registry_table()} (
            dataset_id STRING,
            key_columns STRING,
            status STRING,
            approved_by STRING,
            approved_at STRING,
            last_validated_at STRING,
            source_snapshot_id STRING,
            note STRING
        )
        USING DELTA
    """)


# ============================================================
# 3. LOCAL JSON FALLBACK
# ============================================================

def _read_local():

    if not LOCAL_REGISTRY_FILE.exists():
        return {}

    try:
        return json.loads(
            LOCAL_REGISTRY_FILE.read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return {}


def _write_local(data):

    LOCAL_REGISTRY_FILE.parent.mkdir(parents=True, exist_ok=True)

    LOCAL_REGISTRY_FILE.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8"
    )


# ============================================================
# 4. READ SAVED KEY
# ============================================================

def get_saved_business_key(dataset_id):
    """
    Return the ACTIVE saved key for a dataset as a list of column
    names, or None when no usable key is saved.
    """

    if not dataset_id:
        return None

    try:
        create_registry_table()

        rows = execute_query(f"""
            SELECT key_columns
            FROM {get_registry_table()}
            WHERE dataset_id = '{_escape(dataset_id)}'
              AND status = 'ACTIVE'
            LIMIT 1
        """)

        if rows:
            key = _clean_key(json.loads(rows[0][0]))
            return key or None

    except Exception as error:
        print(
            "\nWARNING: Could not read business key registry "
            f"from Databricks ({error}). Trying local file."
        )

    record = _read_local().get(str(dataset_id))

    if record and record.get("status") == "ACTIVE":
        return _clean_key(record.get("key_columns")) or None

    return None


# ============================================================
# 5. SAVE KEY
# ============================================================

def save_business_key(
    dataset_id,
    key_columns,
    approved_by=None,
    snapshot_id=None,
    note=None
):
    """
    Save (insert or replace) the approved business key of a dataset.

    Never raises: a registry problem must not stop the workflow.
    Returns True when the key was saved somewhere.
    """

    key = _clean_key(key_columns)

    if not dataset_id or not key:
        return False

    now = _now()
    saved = False

    try:
        create_registry_table()

        execute_query(f"""
            MERGE INTO {get_registry_table()} AS target
            USING (
                SELECT
                    '{_escape(dataset_id)}' AS dataset_id,
                    '{_escape(json.dumps(key))}' AS key_columns,
                    'ACTIVE' AS status,
                    '{_escape(approved_by)}' AS approved_by,
                    '{now}' AS approved_at,
                    '{now}' AS last_validated_at,
                    '{_escape(snapshot_id)}' AS source_snapshot_id,
                    '{_escape(note)}' AS note
            ) AS source
            ON target.dataset_id = source.dataset_id
            WHEN MATCHED THEN UPDATE SET
                target.key_columns = source.key_columns,
                target.status = source.status,
                target.approved_by = source.approved_by,
                target.approved_at = source.approved_at,
                target.last_validated_at = source.last_validated_at,
                target.source_snapshot_id = source.source_snapshot_id,
                target.note = source.note
            WHEN NOT MATCHED THEN INSERT *
        """)

        saved = True

    except Exception as error:
        print(
            "\nWARNING: Could not save business key to Databricks "
            f"({error}). Saving to local file instead."
        )

    try:
        data = _read_local()

        data[str(dataset_id)] = {
            "key_columns": key,
            "status": "ACTIVE",
            "approved_by": approved_by,
            "approved_at": now,
            "last_validated_at": now,
            "source_snapshot_id": snapshot_id,
            "note": note,
        }

        _write_local(data)
        saved = True

    except OSError as error:
        print(f"\nWARNING: Could not write local registry ({error}).")

    return saved


# ============================================================
# 6. TOUCH / INVALIDATE
# ============================================================

def mark_business_key_validated(dataset_id):
    """Record that the saved key just passed revalidation."""

    if not dataset_id:
        return

    try:
        execute_query(f"""
            UPDATE {get_registry_table()}
            SET last_validated_at = '{_now()}'
            WHERE dataset_id = '{_escape(dataset_id)}'
              AND status = 'ACTIVE'
        """)
    except Exception:
        pass

    try:
        data = _read_local()
        record = data.get(str(dataset_id))

        if record and record.get("status") == "ACTIVE":
            record["last_validated_at"] = _now()
            _write_local(data)

    except OSError:
        pass


def invalidate_business_key(dataset_id, reason=None):
    """
    Stop reusing the saved key for a dataset (it failed validation).
    The record is kept for audit with status INVALIDATED.
    """

    if not dataset_id:
        return

    try:
        execute_query(f"""
            UPDATE {get_registry_table()}
            SET status = 'INVALIDATED',
                note = '{_escape(reason)}'
            WHERE dataset_id = '{_escape(dataset_id)}'
              AND status = 'ACTIVE'
        """)
    except Exception as error:
        print(
            "\nWARNING: Could not invalidate key in Databricks "
            f"({error})."
        )

    try:
        data = _read_local()
        record = data.get(str(dataset_id))

        if record:
            record["status"] = "INVALIDATED"
            record["note"] = reason
            _write_local(data)

    except OSError:
        pass
