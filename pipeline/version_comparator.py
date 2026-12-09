
from pipeline.ingestion import (
    execute_query,
    get_full_table_name,
    get_table_schema
)

from pipeline.snapshot_manager import (
    get_snapshot_info,
    validate_snapshot_id,
    validate_same_table_snapshots
)


# ============================================================
# 1. CONSTANTS
# ============================================================

METADATA_COLUMNS = {
    "row_id",
    "snapshot_id",
    "snapshot_timestamp",
    "source_table",
    "dataset_id"
}

SAMPLE_CHANGE_LIMIT = 20
MAX_SAMPLE_CHANGE_LIMIT = 100


# ============================================================
# 2. SQL HELPERS
# ============================================================

def quote_column(column_name):
    """
    Safely quote a Databricks column identifier.
    Supports spaces and special characters.
    """

    if not isinstance(column_name, str) or not column_name.strip():
        raise ValueError("Invalid column name.")

    return "`" + column_name.replace("`", "``") + "`"


def get_business_columns(table_schema):
    """
    Remove snapshot metadata columns.
    """

    return [
        column["column_name"]
        for column in table_schema
        if normalize_column_name(
            column["column_name"]
        ) not in METADATA_COLUMNS
    ]


def get_scalar(query):
    """
    Execute an aggregate query and return its first value.
    """

    rows = execute_query(query)

    if not rows:
        return 0

    return rows[0][0] or 0


def normalize_column_name(column_name):
    return str(column_name).strip().lower()


def normalize_value(value):
    """
    Convert database values into JSON-friendly values.
    """

    if value is None:
        return None

    if hasattr(value, "isoformat"):
        return value.isoformat()

    if isinstance(value, (str, int, float, bool)):
        return value

    return str(value)


# ============================================================
# 3. COMPARE COLUMN STRUCTURE
# ============================================================

def compare_columns(previous_schema, current_schema):
    """
    Compare column names using schema metadata only.
    """

    previous_columns = get_business_columns(previous_schema)
    current_columns = get_business_columns(current_schema)

    previous_normalized = {
        normalize_column_name(column): column
        for column in previous_columns
    }

    current_normalized = {
        normalize_column_name(column): column
        for column in current_columns
    }

    previous_names = set(previous_normalized)
    current_names = set(current_normalized)

    added_columns = [
        current_normalized[column]
        for column in sorted(current_names - previous_names)
    ]

    removed_columns = [
        previous_normalized[column]
        for column in sorted(previous_names - current_names)
    ]

    common_columns = previous_names & current_names

    unchanged_columns = [
        previous_normalized[column]
        for column in sorted(common_columns)
        if previous_normalized[column] == current_normalized[column]
    ]

    renamed_case_columns = [
        {
            "previous_name": previous_normalized[column],
            "current_name": current_normalized[column]
        }
        for column in sorted(common_columns)
        if previous_normalized[column] != current_normalized[column]
    ]

    return {
        "added_columns": added_columns,
        "removed_columns": removed_columns,
        "unchanged_columns": unchanged_columns,
        "renamed_case_columns": renamed_case_columns,
        "previous_column_count": len(previous_columns),
        "current_column_count": len(current_columns)
    }


# ============================================================
# 4. COMPARE DATA TYPES
# ============================================================

def compare_data_types(previous_schema, current_schema):
    """
    Detect datatype changes using Databricks schema metadata.
    """

    previous_types = {
        normalize_column_name(column["column_name"]): {
            "name": column["column_name"],
            "type": str(column["data_type"])
        }
        for column in previous_schema
        if normalize_column_name(
            column["column_name"]
        ) not in METADATA_COLUMNS
    }

    current_types = {
        normalize_column_name(column["column_name"]): {
            "name": column["column_name"],
            "type": str(column["data_type"])
        }
        for column in current_schema
        if normalize_column_name(
            column["column_name"]
        ) not in METADATA_COLUMNS
    }

    changes = []

    common_columns = set(previous_types) & set(current_types)

    for normalized_name in sorted(common_columns):

        previous = previous_types[normalized_name]
        current = current_types[normalized_name]

        if previous["type"].lower() != current["type"].lower():

            changes.append({
                "column": current["name"],
                "previous_type": previous["type"],
                "current_type": current["type"],
                "status": "TYPE_CHANGED"
            })

    return {
        "status": "CHANGES_FOUND" if changes else "NO_CHANGES",
        "changes": changes
    }


# ============================================================
# 5. COMPARE ROW COUNTS
# ============================================================

def compare_row_counts(previous_table, current_table):
    """
    Count rows directly inside Databricks.
    """

    previous_count = get_scalar(
        f"SELECT COUNT(*) FROM {previous_table}"
    )

    current_count = get_scalar(
        f"SELECT COUNT(*) FROM {current_table}"
    )

    difference = current_count - previous_count

    return {
        "previous_rows": int(previous_count),
        "current_rows": int(current_count),
        "difference": int(difference),
        "status": (
            "INCREASED" if difference > 0
            else "DECREASED" if difference < 0
            else "UNCHANGED"
        )
    }


# ============================================================
# 6. COMPARE NULL COUNTS
# ============================================================

def get_null_counts(table_name, columns):
    """
    Calculate null counts for all dataset columns
    using one SQL query.
    """

    if not columns:
        return {
            "total_nulls": 0,
            "column_nulls": {}
        }

    expressions = []

    for index, column in enumerate(columns):

        quoted_column = quote_column(column)

        expressions.append(
            f"SUM(CASE WHEN {quoted_column} IS NULL "
            f"THEN 1 ELSE 0 END) AS null_count_{index}"
        )

    query = f"""
        SELECT
            {", ".join(expressions)}
        FROM {table_name}
    """

    rows = execute_query(query)

    column_nulls = {}
    total_nulls = 0

    if rows:

        for index, column in enumerate(columns):

            count = int(rows[0][index] or 0)

            column_nulls[column] = count
            total_nulls += count

    return {
        "total_nulls": total_nulls,
        "column_nulls": column_nulls
    }


def compare_null_counts(
    previous_table,
    current_table,
    previous_columns,
    current_columns
):
    """
    Compare total and individual column null counts.
    """

    previous_result = get_null_counts(
        previous_table,
        previous_columns
    )

    current_result = get_null_counts(
        current_table,
        current_columns
    )

    previous_normalized = {
        normalize_column_name(column): column
        for column in previous_columns
    }

    current_normalized = {
        normalize_column_name(column): column
        for column in current_columns
    }

    common_columns = (
        set(previous_normalized) &
        set(current_normalized)
    )

    changes = []

    for normalized_name in sorted(common_columns):

        previous_column = previous_normalized[normalized_name]
        current_column = current_normalized[normalized_name]

        previous_count = previous_result["column_nulls"].get(
            previous_column, 0
        )

        current_count = current_result["column_nulls"].get(
            current_column, 0
        )

        difference = current_count - previous_count

        if difference != 0:

            changes.append({
                "column": current_column,
                "previous_nulls": previous_count,
                "current_nulls": current_count,
                "difference": difference
            })

    return {
        "previous_total_nulls": previous_result["total_nulls"],
        "current_total_nulls": current_result["total_nulls"],
        "changed_columns": changes
    }


# ============================================================
# 7. COMPARE DUPLICATE COUNTS
# ============================================================

def get_duplicate_count(table_name, columns):
    """
    Count duplicate rows inside Databricks.

    For three identical rows, duplicate count is two.
    Snapshot metadata and generated row_id are excluded.
    """

    if not columns:
        return 0

    quoted_columns = [
        quote_column(column)
        for column in columns
    ]

    group_columns = ", ".join(quoted_columns)

    query = f"""
        SELECT COALESCE(SUM(duplicate_count), 0)
        FROM (
            SELECT COUNT(*) - 1 AS duplicate_count
            FROM {table_name}
            GROUP BY {group_columns}
            HAVING COUNT(*) > 1
        ) duplicate_groups
    """

    return int(get_scalar(query))


def compare_duplicates(
    previous_table,
    current_table,
    previous_columns,
    current_columns
):
    """
    Compare duplicate counts using Databricks SQL.
    """

    previous_duplicates = get_duplicate_count(
        previous_table,
        previous_columns
    )

    current_duplicates = get_duplicate_count(
        current_table,
        current_columns
    )

    return {
        "previous_duplicates": previous_duplicates,
        "current_duplicates": current_duplicates,
        "difference": current_duplicates - previous_duplicates
    }


# ============================================================
# 8. VALIDATE BUSINESS KEY
# ============================================================

def validate_business_key(table_name, key_columns):
    """
    Validate the approved business key.

    Checks:
    1. Key columns exist.
    2. No NULL values.
    3. Unique key combinations.

    All checks execute inside Databricks.
    """

    if isinstance(key_columns, str):
        key_columns = [key_columns]

    if not key_columns:
        return {
            "valid": False,
            "reason_code": "BUSINESS_KEY_MISSING",
            "message": "Business key confirmation is required."
        }

    quoted_keys = [
        quote_column(column)
        for column in key_columns
    ]

    key_expression = ", ".join(quoted_keys)

    null_condition = " OR ".join(
        f"{column} IS NULL"
        for column in quoted_keys
    )

    null_count = get_scalar(f"""
        SELECT COUNT(*)
        FROM {table_name}
        WHERE {null_condition}
    """)

    if null_count > 0:
        return {
            "valid": False,
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": (
                f"Business key contains {null_count} "
                "rows with NULL values."
            )
        }

    duplicate_count = get_scalar(f"""
        SELECT COUNT(*)
        FROM (
            SELECT {key_expression}
            FROM {table_name}
            GROUP BY {key_expression}
            HAVING COUNT(*) > 1
        ) duplicate_keys
    """)

    if duplicate_count > 0:
        return {
            "valid": False,
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": (
                "Business key is not unique. "
                f"Found {duplicate_count} duplicate key combinations."
            )
        }

    return {
        "valid": True,
        "reason_code": None,
        "message": "Business key is valid."
    }


# ============================================================
# 9. DETECT INSERTED, DELETED AND MODIFIED RECORDS
# ============================================================

def detect_changed_values(
    previous_table,
    current_table,
    previous_columns,
    current_columns,
    key_columns,
    sample_limit=SAMPLE_CHANGE_LIMIT,
    candidate_columns=None
):
    """
    Compare snapshots using an approved business key.

    Missing key:
        BUSINESS_KEY_MISSING

    Invalid key:
        BUSINESS_KEY_INVALID

    Valid key:
        Count inserted, deleted and modified records
        directly inside Databricks.

    Only a limited sample of modified records is returned.
    """

    if isinstance(key_columns, str):
        key_columns = [key_columns]

    key_columns = key_columns or []

    try:
        sample_limit = max(
            1,
            min(int(sample_limit), MAX_SAMPLE_CHANGE_LIMIT)
        )
    except (TypeError, ValueError):
        sample_limit = SAMPLE_CHANGE_LIMIT

    # --------------------------------------------------------
    # A. BUSINESS KEY IS MISSING
    # --------------------------------------------------------

    if not key_columns:
        return {
            "status": "REVIEW_REQUIRED",
            "reason_code": "BUSINESS_KEY_MISSING",
            "message": (
                "Business key is missing. "
                "LLM recommendation and analyst approval are required."
            ),
            "key_columns": [],
            "candidate_columns": candidate_columns or [],
            "inserted_records": None,
            "deleted_records": None,
            "modified_records": None,
            "changes": []
        }

    # --------------------------------------------------------
    # B. MATCH COLUMN NAMES
    # --------------------------------------------------------

    previous_lookup = {
        normalize_column_name(column): column
        for column in previous_columns
    }

    current_lookup = {
        normalize_column_name(column): column
        for column in current_columns
    }

    normalized_keys = [
        normalize_column_name(column)
        for column in key_columns
    ]

    if len(normalized_keys) != len(set(normalized_keys)):
        return {
            "status": "REVIEW_REQUIRED",
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": "Business key contains repeated column names.",
            "key_columns": key_columns,
            "inserted_records": None,
            "deleted_records": None,
            "modified_records": None,
            "changes": []
        }

    missing_keys = [
        column
        for column, normalized in zip(key_columns, normalized_keys)
        if normalized not in previous_lookup
        or normalized not in current_lookup
    ]

    if missing_keys:
        return {
            "status": "REVIEW_REQUIRED",
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": (
                "Business key columns are not present in both snapshots: "
                + ", ".join(missing_keys)
            ),
            "key_columns": key_columns,
            "missing_key_columns": missing_keys,
            "inserted_records": None,
            "deleted_records": None,
            "modified_records": None,
            "changes": []
        }

    actual_previous_keys = [
        previous_lookup[column]
        for column in normalized_keys
    ]

    actual_current_keys = [
        current_lookup[column]
        for column in normalized_keys
    ]

    # --------------------------------------------------------
    # C. VALIDATE PREVIOUS SNAPSHOT
    # --------------------------------------------------------

    previous_validation = validate_business_key(
        previous_table,
        actual_previous_keys
    )

    if not previous_validation["valid"]:
        return {
            "status": "REVIEW_REQUIRED",
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": (
                "Previous snapshot: "
                + previous_validation["message"]
            ),
            "key_columns": key_columns,
            "inserted_records": None,
            "deleted_records": None,
            "modified_records": None,
            "changes": []
        }

    # --------------------------------------------------------
    # D. VALIDATE CURRENT SNAPSHOT
    # --------------------------------------------------------

    current_validation = validate_business_key(
        current_table,
        actual_current_keys
    )

    if not current_validation["valid"]:
        return {
            "status": "REVIEW_REQUIRED",
            "reason_code": "BUSINESS_KEY_INVALID",
            "message": (
                "Current snapshot: "
                + current_validation["message"]
            ),
            "key_columns": key_columns,
            "inserted_records": None,
            "deleted_records": None,
            "modified_records": None,
            "changes": []
        }

    # --------------------------------------------------------
    # E. FIND COMMON NON-KEY COLUMNS
    # --------------------------------------------------------

    common_normalized = (
        set(previous_lookup) & set(current_lookup)
    )

    common_columns = [
        (previous_lookup[column], current_lookup[column])
        for column in sorted(common_normalized)
        if column not in normalized_keys
        and column not in METADATA_COLUMNS
    ]

    # --------------------------------------------------------
    # F. BUILD JOIN CONDITION
    # --------------------------------------------------------

    join_conditions = []

    for previous_key, current_key in zip(
        actual_previous_keys,
        actual_current_keys
    ):
        join_conditions.append(
            f"p.{quote_column(previous_key)} "
            f"<=> c.{quote_column(current_key)}"
        )

    join_condition = " AND ".join(join_conditions)

    # --------------------------------------------------------
    # G. COUNT INSERTED RECORDS
    # --------------------------------------------------------

    inserted_query = f"""
        SELECT COUNT(*)
        FROM {current_table} c
        LEFT ANTI JOIN {previous_table} p
            ON {join_condition}
    """

    inserted_records = int(get_scalar(inserted_query))

    # --------------------------------------------------------
    # H. COUNT DELETED RECORDS
    # --------------------------------------------------------

    deleted_query = f"""
        SELECT COUNT(*)
        FROM {previous_table} p
        LEFT ANTI JOIN {current_table} c
            ON {join_condition}
    """

    deleted_records = int(get_scalar(deleted_query))

    # --------------------------------------------------------
    # I. COUNT MODIFIED RECORDS
    # --------------------------------------------------------

    modified_records = 0
    changes = []

    if common_columns:

        change_conditions = []

        for previous_column, current_column in common_columns:
            change_conditions.append(
                f"NOT (p.{quote_column(previous_column)} "
                f"<=> c.{quote_column(current_column)})"
            )

        change_condition = " OR ".join(change_conditions)

        from_clause = f"""
            FROM {previous_table} p
            INNER JOIN {current_table} c
                ON {join_condition}
            WHERE {change_condition}
        """

        count_query = f"""
            SELECT COUNT(*)
            {from_clause}
        """

        modified_records = int(get_scalar(count_query))

        # ----------------------------------------------------
        # J. FETCH LIMITED SAMPLE OF MODIFIED RECORDS
        # ----------------------------------------------------

        if modified_records > 0:

            select_expressions = []

            for index, previous_key in enumerate(
                actual_previous_keys
            ):
                select_expressions.append(
                    f"p.{quote_column(previous_key)} AS __key_{index}"
                )

            for index, (previous_column, current_column) in enumerate(
                common_columns
            ):
                select_expressions.append(
                    f"p.{quote_column(previous_column)} AS __prev_{index}"
                )

                select_expressions.append(
                    f"c.{quote_column(current_column)} AS __curr_{index}"
                )

            query = f"""
                SELECT
                    {", ".join(select_expressions)}
                {from_clause}
                LIMIT {sample_limit}
            """

            rows = execute_query(query)

            for row in rows:

                position = 0
                key_values = []

                for _ in actual_previous_keys:
                    key_values.append(
                        normalize_value(row[position])
                    )
                    position += 1

                changed_fields = {}

                for previous_column, _ in common_columns:

                    previous_value = normalize_value(row[position])
                    current_value = normalize_value(row[position + 1])

                    position += 2

                    if previous_value != current_value:
                        changed_fields[previous_column] = {
                            "previous_value": previous_value,
                            "current_value": current_value
                        }

                if len(key_values) == 1:
                    key_value = key_values[0]
                else:
                    key_value = dict(
                        zip(actual_previous_keys, key_values)
                    )

                changes.append({
                    "key": key_value,
                    "changed_fields": changed_fields
                })

    # --------------------------------------------------------
    # K. RETURN RESULT
    # --------------------------------------------------------

    return {
        "status": "SUCCESS",
        "reason_code": None,
        "message": "Business key validated. Record comparison completed.",
        "key_columns": key_columns,
        "inserted_records": inserted_records,
        "deleted_records": deleted_records,
        "modified_records": modified_records,
        "changes": changes,
        "sample_limit": sample_limit
    }


# ============================================================
# 10. MAIN DATABRICKS SNAPSHOT COMPARISON
# ============================================================

def compare_snapshot_versions(
    previous_snapshot_id,
    current_snapshot_id,
    key_columns=None
):
    """
    Compare two Databricks snapshots.

    Large-data comparisons execute inside Databricks SQL.
    Only aggregate results and limited samples are returned.
    """

    # --------------------------------------------------------
    # A. VALIDATE SNAPSHOT IDS
    # --------------------------------------------------------

    previous_snapshot_id = validate_snapshot_id(
        previous_snapshot_id
    )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    if previous_snapshot_id == current_snapshot_id:
        raise ValueError(
            "Cannot compare a snapshot with itself."
        )

    snapshot_info = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    # --------------------------------------------------------
    # B. GET PHYSICAL SNAPSHOT TABLE INFORMATION
    # --------------------------------------------------------

    previous_info = get_snapshot_info(
        previous_snapshot_id
    )

    current_info = get_snapshot_info(
        current_snapshot_id
    )

    previous_snapshot_table = previous_info.get(
        "snapshot_table"
    )

    current_snapshot_table = current_info.get(
        "snapshot_table"
    )

    if not previous_snapshot_table or not current_snapshot_table:
        raise ValueError(
            "Physical snapshot table information is missing."
        )

    previous_table = get_full_table_name(
        previous_snapshot_table
    )

    current_table = get_full_table_name(
        current_snapshot_table
    )

    source_table = snapshot_info["source_table"]

    # --------------------------------------------------------
    # C. READ SCHEMA METADATA
    # --------------------------------------------------------

    previous_schema = get_table_schema(
        previous_snapshot_table
    )

    current_schema = get_table_schema(
        current_snapshot_table
    )

    previous_columns = get_business_columns(
        previous_schema
    )

    current_columns = get_business_columns(
        current_schema
    )

    # --------------------------------------------------------
    # D. COMPARE SCHEMA AND DATATYPES
    # --------------------------------------------------------

    column_comparison = compare_columns(
        previous_schema,
        current_schema
    )

    datatype_comparison = compare_data_types(
        previous_schema,
        current_schema
    )

    # --------------------------------------------------------
    # E. COMPARE ROW COUNTS
    # --------------------------------------------------------

    row_comparison = compare_row_counts(
        previous_table,
        current_table
    )

    # --------------------------------------------------------
    # F. COMPARE NULL COUNTS
    # --------------------------------------------------------

    null_comparison = compare_null_counts(
        previous_table,
        current_table,
        previous_columns,
        current_columns
    )

    # --------------------------------------------------------
    # G. COMPARE DUPLICATE COUNTS
    # --------------------------------------------------------

    duplicate_comparison = compare_duplicates(
        previous_table,
        current_table,
        previous_columns,
        current_columns
    )

    # --------------------------------------------------------
    # H. PREPARE CANDIDATE COLUMN INFORMATION FOR LLM
    # --------------------------------------------------------

    previous_type_lookup = {
        normalize_column_name(column["column_name"]): {
            "name": column["column_name"],
            "type": str(column["data_type"])
        }
        for column in previous_schema
        if normalize_column_name(
            column["column_name"]
        ) not in METADATA_COLUMNS
    }

    current_type_lookup = {
        normalize_column_name(column["column_name"]): {
            "name": column["column_name"],
            "type": str(column["data_type"])
        }
        for column in current_schema
        if normalize_column_name(
            column["column_name"]
        ) not in METADATA_COLUMNS
    }

    common_candidate_names = (
        set(previous_type_lookup) & set(current_type_lookup)
    )

    candidate_columns = [
        {
            "column_name": current_type_lookup[column]["name"],
            "previous_type": previous_type_lookup[column]["type"],
            "current_type": current_type_lookup[column]["type"]
        }
        for column in sorted(common_candidate_names)
    ]

    # --------------------------------------------------------
    # I. COMPARE INDIVIDUAL RECORD VALUES
    # --------------------------------------------------------

    value_comparison = detect_changed_values(
        previous_table=previous_table,
        current_table=current_table,
        previous_columns=previous_columns,
        current_columns=current_columns,
        key_columns=key_columns,
        candidate_columns=candidate_columns
    )

    # --------------------------------------------------------
    # J. DETERMINE OVERALL STATUS
    # --------------------------------------------------------

    has_changes = any([
        column_comparison["added_columns"],
        column_comparison["removed_columns"],
        column_comparison["renamed_case_columns"],
        datatype_comparison["changes"],
        row_comparison["difference"] != 0,
        null_comparison["changed_columns"],
        duplicate_comparison["difference"] != 0,
        value_comparison.get("inserted_records", 0) or 0,
        value_comparison.get("deleted_records", 0) or 0,
        value_comparison.get("modified_records", 0) or 0
    ])

    if value_comparison["status"] == "REVIEW_REQUIRED":
        overall_status = "REVIEW_REQUIRED"

    else:
        overall_status = (
            "CHANGES_FOUND" if has_changes
            else "NO_CHANGES"
        )

    # --------------------------------------------------------
    # K. RETURN COMPARISON RESULT
    # --------------------------------------------------------

    return {
        "status": overall_status,

        "dataset_name": source_table,

        "column_comparison": column_comparison,

        "datatype_comparison": datatype_comparison,

        "row_comparison": row_comparison,

        "null_comparison": null_comparison,

        "duplicate_comparison": duplicate_comparison,

        "value_comparison": value_comparison,

        "snapshot_information": {
            "previous_snapshot_id": previous_snapshot_id,
            "current_snapshot_id": current_snapshot_id,
            "source_table": source_table,
            "previous_snapshot_table": previous_snapshot_table,
            "current_snapshot_table": current_snapshot_table
        }
    }
