
"""
NEXUS AI - OPTIMIZED BUSINESS KEY VALIDATOR

Validates single-column and composite business-key candidates
against previous and current Databricks snapshots.

Optimizations:
1. Reads each snapshot schema only once per validation run.
2. Combines NULL and duplicate checks into one SQL query.
3. Processes all full-table data inside Databricks.
4. Returns only aggregate validation results to Python.
"""

from pipeline.ingestion import (
    execute_query,
    get_full_table_name,
    get_table_schema
)


METADATA_COLUMNS = {
    "row_id",
    "snapshot_id",
    "snapshot_timestamp",
    "source_table",
    "dataset_id"
}


def normalize_name(value):
    return str(value).strip().lower()


def quote_column(column_name):
    if not isinstance(column_name, str) or not column_name.strip():
        raise ValueError("Invalid business-key column.")

    return "`" + column_name.replace("`", "``") + "`"


def normalize_key_columns(key_columns):
    if isinstance(key_columns, str):
        key_columns = [
            item.strip()
            for item in key_columns.split(",")
            if item.strip()
        ]

    if not isinstance(key_columns, (list, tuple)):
        return []

    result = []
    seen = set()

    for item in key_columns:
        if isinstance(item, dict):
            item = (
                item.get("column_name")
                or item.get("name")
                or item.get("column")
            )

        if not item:
            continue

        column = str(item).strip()
        normalized = normalize_name(column)

        if normalized not in seen:
            result.append(column)
            seen.add(normalized)

    return result


def get_snapshot_column_map(snapshot_table):
    """
    Read schema metadata once for a snapshot.
    """

    schema = get_table_schema(snapshot_table)

    return {
        normalize_name(column["column_name"]): column["column_name"]
        for column in schema
        if column.get("column_name")
        and normalize_name(column["column_name"])
        not in METADATA_COLUMNS
    }


def validate_business_key_on_table(
    snapshot_table,
    key_columns,
    column_map=None
):
    """
    Validate one key against one snapshot.

    One SQL query checks:
        - NULL values
        - Duplicate non-NULL key combinations

    Duplicate detection uses a window function.
    """

    key_columns = normalize_key_columns(key_columns)

    if not key_columns:
        return {
            "valid": False,
            "reason_code": "BUSINESS_KEY_MISSING",
            "message": "No business-key columns were supplied.",
            "null_rows": None,
            "duplicate_groups": None,
            "duplicate_rows": None
        }

    # Reuse a previously loaded schema when available.
    if column_map is None:
        column_map = get_snapshot_column_map(snapshot_table)

    missing_columns = [
        column
        for column in key_columns
        if normalize_name(column) not in column_map
    ]

    if missing_columns:
        return {
            "valid": False,
            "reason_code": "BUSINESS_KEY_COLUMN_MISSING",
            "message": (
                "Columns not found in snapshot: "
                + ", ".join(missing_columns)
            ),
            "missing_columns": missing_columns,
            "null_rows": None,
            "duplicate_groups": None,
            "duplicate_rows": None
        }

    actual_columns = [
        column_map[normalize_name(column)]
        for column in key_columns
    ]

    quoted_columns = [
        quote_column(column)
        for column in actual_columns
    ]

    table = get_full_table_name(snapshot_table)

    null_condition = " OR ".join(
        f"{column} IS NULL"
        for column in quoted_columns
    )

    non_null_condition = " AND ".join(
        f"{column} IS NOT NULL"
        for column in quoted_columns
    )

    partition_columns = ", ".join(quoted_columns)

    # One SQL statement for both checks.
    validation_query = f"""
        WITH keyed_rows AS (
            SELECT
                {partition_columns},
                COUNT(*) OVER (
                    PARTITION BY {partition_columns}
                ) AS key_frequency
            FROM {table}
        )

        SELECT
            COALESCE(
                SUM(
                    CASE
                        WHEN {null_condition} THEN 1
                        ELSE 0
                    END
                ),
                0
            ) AS null_rows,

            COALESCE(
                SUM(
                    CASE
                        WHEN {non_null_condition}
                             AND key_frequency > 1
                        THEN 1
                        ELSE 0
                    END
                ),
                0
            ) AS duplicate_rows

        FROM keyed_rows
    """

    rows = execute_query(validation_query)

    if not rows:
        null_rows = 0
        duplicate_rows = 0
    else:
        null_rows = int(rows[0][0] or 0)
        duplicate_rows = int(rows[0][1] or 0)

    # duplicate_rows counts affected records, not duplicate groups.
    is_valid = (
        null_rows == 0
        and duplicate_rows == 0
    )

    if null_rows > 0:
        reason_code = "BUSINESS_KEY_NULL_VALUES"
        message = (
            f"Found {null_rows} rows containing NULL values "
            "in the proposed business key."
        )

    elif duplicate_rows > 0:
        reason_code = "BUSINESS_KEY_DUPLICATES"
        message = (
            f"Found {duplicate_rows} records belonging to "
            "duplicate business-key combinations."
        )

    else:
        reason_code = None
        message = "Business key passed validation."

    return {
        "valid": is_valid,
        "reason_code": reason_code,
        "message": message,
        "key_columns": actual_columns,
        "null_rows": null_rows,
        "duplicate_groups": None,
        "duplicate_rows": duplicate_rows
    }


def validate_business_key_on_both_snapshots(
    previous_snapshot_table,
    current_snapshot_table,
    key_columns,
    previous_column_map=None,
    current_column_map=None
):
    """
    Validate the same key against both snapshots.
    """

    key_columns = normalize_key_columns(key_columns)

    previous_result = validate_business_key_on_table(
        previous_snapshot_table,
        key_columns,
        column_map=previous_column_map
    )

    current_result = validate_business_key_on_table(
        current_snapshot_table,
        key_columns,
        column_map=current_column_map
    )

    is_valid = (
        previous_result["valid"]
        and current_result["valid"]
    )

    return {
        "is_valid": is_valid,
        "key_columns": key_columns,
        "previous_snapshot_valid": previous_result["valid"],
        "current_snapshot_valid": current_result["valid"],
        "previous_snapshot_result": previous_result,
        "current_snapshot_result": current_result,
        "message": (
            "Business key passed validation in both snapshots."
            if is_valid
            else "Business key failed validation in one or both snapshots."
        )
    }


def validate_business_key_candidates(
    previous_snapshot_table,
    current_snapshot_table,
    candidates
):
    """
    Validate every candidate against both snapshots.

    Snapshot schemas are loaded only once per run.
    """

    if not isinstance(candidates, list):
        raise ValueError("Candidates must be supplied as a list.")

    results = []
    valid_candidates = []
    invalid_candidates = []

    # -----------------------------------------------------
    # LOAD BOTH SNAPSHOT SCHEMAS ONCE
    # -----------------------------------------------------

    previous_column_map = get_snapshot_column_map(
        previous_snapshot_table
    )

    current_column_map = get_snapshot_column_map(
        current_snapshot_table
    )

    # -----------------------------------------------------
    # VALIDATE CANDIDATES
    # -----------------------------------------------------

    for candidate in candidates:

        if isinstance(candidate, dict):
            key_columns = normalize_key_columns(
                candidate.get("key_columns")
                or candidate.get("columns")
            )

            candidate_type = candidate.get(
                "candidate_type",
                "UNKNOWN"
            )

            priority = candidate.get("priority", 0)

        else:
            key_columns = normalize_key_columns(candidate)

            candidate_type = (
                "SINGLE" if len(key_columns) == 1
                else "COMPOSITE"
            )

            priority = 0

        if not key_columns:
            continue

        validation = validate_business_key_on_both_snapshots(
            previous_snapshot_table=previous_snapshot_table,
            current_snapshot_table=current_snapshot_table,
            key_columns=key_columns,
            previous_column_map=previous_column_map,
            current_column_map=current_column_map
        )

        result = {
            "key_columns": key_columns,
            "candidate_type": candidate_type,
            "priority": priority,
            "is_valid": validation["is_valid"],
            "previous_snapshot_valid": validation[
                "previous_snapshot_valid"
            ],
            "current_snapshot_valid": validation[
                "current_snapshot_valid"
            ],
            "previous_snapshot_result": validation[
                "previous_snapshot_result"
            ],
            "current_snapshot_result": validation[
                "current_snapshot_result"
            ],
            "message": validation["message"]
        }

        results.append(result)

        if result["is_valid"]:
            valid_candidates.append(result)
        else:
            invalid_candidates.append(result)

    valid_candidates.sort(
        key=lambda item: (
            item.get("priority", 0),
            -len(item.get("key_columns", []))
        ),
        reverse=True
    )

    return {
        "total_candidates": len(results),
        "valid_candidates": valid_candidates,
        "invalid_candidates": invalid_candidates,
        "candidate_validation_results": results
    }
