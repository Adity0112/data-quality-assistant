
import re
import pandas as pd
from datetime import datetime

from pipeline.snapshot_manager import (
    validate_snapshot_id,
    validate_same_table_snapshots
)

from pipeline.schema_check import (
    get_snapshot_schema,
    normalize_data_type
)

from pipeline.ingestion import (
    execute_query
)

from pipeline.null_duplicate_check import (
    get_snapshot_data_table
)


# ========================================================
# 1. COMPARE DATA TYPES BETWEEN TWO DATABRICKS SNAPSHOTS
# ========================================================

def check_data_types(previous_snapshot_id, current_snapshot_id):

    previous_snapshot_id = validate_snapshot_id(
        previous_snapshot_id
    )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    if previous_snapshot_id == current_snapshot_id:
        raise ValueError(
            "Please provide two different snapshot IDs."
        )

    snapshot_info = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    previous_schema = get_snapshot_schema(
        previous_snapshot_id
    )

    current_schema = get_snapshot_schema(
        current_snapshot_id
    )

    previous_columns = set(previous_schema.keys())
    current_columns = set(current_schema.keys())

    added_columns = sorted(
        current_columns - previous_columns
    )

    removed_columns = sorted(
        previous_columns - current_columns
    )

    common_columns = sorted(
        previous_columns & current_columns
    )

    changed_data_types = []
    unchanged_data_types = []

    for column in common_columns:

        old_type = normalize_data_type(
            previous_schema[column]
        )

        new_type = normalize_data_type(
            current_schema[column]
        )

        if old_type != new_type:

            changed_data_types.append({
                "column_name": column,
                "previous_data_type": old_type,
                "current_data_type": new_type
            })

        else:

            unchanged_data_types.append({
                "column_name": column,
                "data_type": new_type
            })

    has_schema_changes = bool(
        added_columns or removed_columns
    )

    has_type_changes = bool(changed_data_types)

    return {
        "source_table": snapshot_info["source_table"],
        "previous_snapshot_id": previous_snapshot_id,
        "current_snapshot_id": current_snapshot_id,
        "added_columns": added_columns,
        "removed_columns": removed_columns,
        "changed_data_types": changed_data_types,
        "unchanged_data_types": unchanged_data_types,
        "has_schema_changes": has_schema_changes,
        "has_datatype_changes": (
            has_schema_changes or has_type_changes
        ),
        "has_type_changes": has_type_changes
    }


# ========================================================
# 2. RUN DATABRICKS SNAPSHOT DATA TYPE CHECK
# ========================================================

def run_datatype_check(
    previous_snapshot_id,
    current_snapshot_id
):

    return check_data_types(
        previous_snapshot_id,
        current_snapshot_id
    )


# ========================================================
# 3. VALIDATE INDIVIDUAL DATA VALUES
# ========================================================

def validate_value(value, expected_type):

    if pd.isna(value):
        return {
            "valid": True,
            "reason": None,
            "review_required": False
        }

    value = str(value).strip()

    expected_type = str(
        normalize_data_type(expected_type)
    ).lower().strip()

    if value == "":
        return {
            "valid": False,
            "reason": "Empty string",
            "review_required": False
        }

    # ---------------- INTEGER ----------------

    if any(
        x in expected_type
        for x in ["int", "long", "short", "byte"]
    ):

        try:
            number = float(value)

            if not number.is_integer():
                raise ValueError

            return {
                "valid": True,
                "reason": None,
                "review_required": False
            }

        except (ValueError, TypeError):

            return {
                "valid": False,
                "reason": "Expected an integer value",
                "review_required": False
            }

    # ---------------- FLOAT / DOUBLE / DECIMAL ----------------

    elif any(
        x in expected_type
        for x in ["float", "double", "decimal"]
    ):

        try:
            number = float(value)

            if (
                not pd.notna(number)
                or number in [float("inf"), float("-inf")]
            ):
                raise ValueError

            return {
                "valid": True,
                "reason": None,
                "review_required": False
            }

        except (ValueError, TypeError):

            return {
                "valid": False,
                "reason": "Expected a numeric value",
                "review_required": False
            }

    # ---------------- DATE / TIMESTAMP ----------------

    elif (
        "date" in expected_type
        or "timestamp" in expected_type
    ):

        if re.match(
            r"^\d{1,2}[/-]\d{1,2}[/-]\d{4}$",
            value
        ):

            return {
                "valid": False,
                "reason": (
                    "Ambiguous date format; "
                    "analyst confirmation required"
                ),
                "review_required": True
            }

        try:

            if "timestamp" in expected_type:

                pd.to_datetime(
                    value,
                    format="ISO8601",
                    errors="raise"
                )

            else:

                datetime.strptime(
                    value,
                    "%Y-%m-%d"
                )

            return {
                "valid": True,
                "reason": None,
                "review_required": False
            }

        except (ValueError, TypeError):

            return {
                "valid": False,
                "reason": "Invalid or unsupported date format",
                "review_required": False
            }

    # ---------------- BOOLEAN ----------------

    elif "bool" in expected_type:

        if value.lower() in [
            "true", "false", "1", "0", "yes", "no"
        ]:

            return {
                "valid": True,
                "reason": None,
                "review_required": False
            }

        return {
            "valid": False,
            "reason": "Expected a boolean value",
            "review_required": False
        }

    # ---------------- STRING ----------------

    elif any(
        x in expected_type
        for x in ["string", "str", "object", "varchar", "char"]
    ):

        return {
            "valid": True,
            "reason": None,
            "review_required": False
        }

    # ---------------- UNKNOWN TYPE ----------------

    return {
        "valid": False,
        "reason": f"Unsupported data type: {expected_type}",
        "review_required": False
    }


# ========================================================
# 4. VALIDATE ALL VALUES IN A PANDAS COLUMN
# ========================================================

def validate_column_values(series, expected_type):

    valid_count = 0
    invalid_count = 0
    null_count = 0
    review_count = 0

    invalid_values = []

    for index, value in series.items():

        if pd.isna(value):
            null_count += 1
            continue

        result = validate_value(
            value,
            expected_type
        )

        if result["valid"]:

            valid_count += 1

        else:

            invalid_count += 1

            if result["review_required"]:
                review_count += 1

            invalid_values.append({
                "row_index": str(index),
                "value": str(value),
                "reason": result["reason"],
                "review_required": result["review_required"]
            })

    if review_count > 0:
        status = "REVIEW_REQUIRED"

    elif invalid_count > 0:
        status = "ISSUES_FOUND"

    else:
        status = "PASSED"

    return {
        "expected_type": expected_type,
        "total_rows": int(len(series)),
        "valid_count": valid_count,
        "invalid_count": invalid_count,
        "null_count": null_count,
        "review_required_count": review_count,
        "invalid_values": invalid_values,
        "status": status
    }


# ========================================================
# 5. VALIDATE COMPLETE PANDAS DATASET
# ========================================================

def validate_dataset_values(
    df,
    approved_schema,
    mapping_result,
    max_invalid_samples=20
):

    if not isinstance(df, pd.DataFrame):
        raise TypeError(
            "Input must be a Pandas DataFrame"
        )

    if not isinstance(approved_schema, list):
        raise TypeError(
            "Approved schema must be a list"
        )

    if not isinstance(mapping_result, dict):
        raise TypeError(
            "Mapping result must be a dictionary"
        )

    if max_invalid_samples < 0:
        raise ValueError(
            "max_invalid_samples cannot be negative"
        )

    if not approved_schema:
        raise ValueError(
            "Previous approved schema is required"
        )

    previous_schema = {}

    for item in approved_schema:

        if isinstance(item, str):

            name = item
            data_type = "unknown"

        elif isinstance(item, dict):

            name = item.get(
                "original_name",
                item.get(
                    "column_name",
                    item.get("name")
                )
            )

            data_type = item.get(
                "data_type",
                item.get("dtype", "unknown")
            )

            if name is None:
                raise ValueError(
                    "Approved schema column name is missing"
                )

        else:

            raise TypeError(
                "Schema must contain strings or dictionaries"
            )

        name = str(name)

        if name in previous_schema:
            raise ValueError(
                f"Duplicate approved column: {name}"
            )

        previous_schema[name] = data_type

    column_results = {}

    mappings = mapping_result.get("mappings", [])

    if not isinstance(mappings, list):
        raise ValueError(
            "Mapping result must contain a mappings list"
        )

    used_incoming = set()
    used_previous = set()

    confirmed_statuses = {
        "AUTO_MATCH",
        "PREVIOUSLY_APPROVED"
    }

    for mapping in mappings:

        if mapping.get("status") not in confirmed_statuses:
            continue

        incoming_name = mapping.get("incoming_column")
        previous_name = mapping.get("previous_column")

        if not incoming_name or not previous_name:
            raise ValueError(
                "Confirmed mapping is missing a column name"
            )

        if incoming_name in used_incoming:
            raise ValueError(
                f"Incoming column mapped more than once: {incoming_name}"
            )

        if previous_name in used_previous:
            raise ValueError(
                f"Approved column mapped more than once: {previous_name}"
            )

        if incoming_name not in df.columns:
            raise ValueError(
                f"Incoming column not found: {incoming_name}"
            )

        if previous_name not in previous_schema:
            raise ValueError(
                f"Approved column not found: {previous_name}"
            )

        used_incoming.add(incoming_name)
        used_previous.add(previous_name)

        expected_type = previous_schema[previous_name]

        result = validate_column_values(
            df[incoming_name],
            expected_type
        )

        result["previous_column"] = previous_name
        result["mapping_status"] = mapping["status"]

        result["invalid_values"] = (
            result["invalid_values"][:max_invalid_samples]
        )

        column_results[incoming_name] = result

    if not column_results:
        raise ValueError(
            "No confirmed column mappings are available "
            "for value validation."
        )

    total_valid = sum(
        item["valid_count"]
        for item in column_results.values()
    )

    total_invalid = sum(
        item["invalid_count"]
        for item in column_results.values()
    )

    total_nulls = sum(
        item["null_count"]
        for item in column_results.values()
    )

    total_review = sum(
        item["review_required_count"]
        for item in column_results.values()
    )

    if total_review > 0:
        overall_status = "REVIEW_REQUIRED"

    elif total_invalid > 0:
        overall_status = "ISSUES_FOUND"

    else:
        overall_status = "PASSED"

    return {
        "dataset_id": mapping_result.get("dataset_id"),
        "validation_engine": "PANDAS",
        "status": overall_status,
        "total_columns_validated": len(column_results),
        "total_valid_values": total_valid,
        "total_invalid_values": total_invalid,
        "total_null_values": total_nulls,
        "total_review_required": total_review,
        "column_results": column_results,
        "message": "Pandas data value validation completed"
    }


# ========================================================
# 6. SQL HELPERS FOR DATABRICKS VALIDATION
# ========================================================

def quote_sql_column(column_name):
    """Safely quote a Databricks column name."""

    if not isinstance(column_name, str) or not column_name:
        raise ValueError("Invalid column name.")

    return f"`{column_name.replace('`', '``')}`"


def escape_sql_value(value):
    """Escape a SQL string literal."""

    return str(value).replace("'", "''")


def get_sql_validation_rule(column_name, expected_type):
    """
    Build SQL conditions for validating a column.

    Returns:
        invalid_condition
        review_condition
        unsupported_reason

    This function tests values. It never modifies them.
    """

    column = quote_sql_column(column_name)

    normalized_type = str(
        normalize_data_type(expected_type)
    ).lower().strip()

    value = f"TRIM(CAST({column} AS STRING))"

    empty_condition = f"{value} = ''"

    # ---------------- INTEGER TYPES ----------------

    integer_types = {
        "int": "INT",
        "integer": "INT",
        "bigint": "BIGINT",
        "long": "BIGINT",
        "smallint": "SMALLINT",
        "short": "SMALLINT",
        "tinyint": "TINYINT",
        "byte": "TINYINT"
    }

    if normalized_type in integer_types:

        target_type = integer_types[normalized_type]

        invalid = (
            f"({empty_condition} OR "
            f"TRY_CAST({value} AS {target_type}) IS NULL)"
        )

        return invalid, "FALSE", None

    # ---------------- FLOAT / DOUBLE ----------------

    if normalized_type in {"float", "double", "real"}:

        target_type = (
            "FLOAT"
            if normalized_type in {"float", "real"}
            else "DOUBLE"
        )

        invalid = (
            f"({empty_condition} OR "
            f"TRY_CAST({value} AS {target_type}) IS NULL)"
        )

        return invalid, "FALSE", None

    # ---------------- DECIMAL ----------------

    decimal_match = re.fullmatch(
        r"decimal(?:\s*\(\s*(\d+)\s*,\s*(\d+)\s*\))?",
        normalized_type
    )

    if decimal_match:

        if decimal_match.group(1):

            precision = int(decimal_match.group(1))
            scale = int(decimal_match.group(2))

            if not (
                1 <= precision <= 38
                and 0 <= scale <= precision
            ):
                return (
                    None,
                    None,
                    "Unsupported decimal precision or scale."
                )

            target_type = f"DECIMAL({precision},{scale})"

        else:

            target_type = "DECIMAL(38,18)"

        invalid = (
            f"({empty_condition} OR "
            f"TRY_CAST({value} AS {target_type}) IS NULL)"
        )

        return invalid, "FALSE", None

    # ---------------- DATE ----------------

    if normalized_type == "date":

        ambiguous = (
            f"{value} RLIKE "
            "'^[0-9]{1,2}[/-][0-9]{1,2}[/-][0-9]{4}$'"
        )

        invalid = (
            f"({empty_condition} OR "
            f"({ambiguous}) OR "
            f"TRY_CAST({value} AS DATE) IS NULL)"
        )

        return invalid, ambiguous, None

    # ---------------- TIMESTAMP ----------------

    if "timestamp" in normalized_type:

        ambiguous = (
            f"{value} RLIKE "
            "'^[0-9]{1,2}[/-][0-9]{1,2}[/-][0-9]{4}$'"
        )

        invalid = (
            f"({empty_condition} OR "
            f"({ambiguous}) OR "
            f"TRY_CAST({value} AS TIMESTAMP) IS NULL)"
        )

        return invalid, ambiguous, None

    # ---------------- BOOLEAN ----------------

    if normalized_type in {"boolean", "bool"}:

        invalid = (
            f"({empty_condition} OR "
            f"LOWER({value}) NOT IN "
            "('true', 'false', '1', '0', 'yes', 'no'))"
        )

        return invalid, "FALSE", None

    # ---------------- STRING ----------------

    if any(
        item in normalized_type
        for item in ["string", "varchar", "char"]
    ):

        return empty_condition, "FALSE", None

    return (
        None,
        None,
        f"Unsupported approved data type: {expected_type}"
    )


# ========================================================
# 7. DATABRICKS SQL-BASED SNAPSHOT VALUE VALIDATION
# ========================================================

def validate_snapshot_values_sql(
    previous_snapshot_id,
    current_snapshot_id,
    mapping_result,
    max_invalid_samples=20
):
    """
    Validate every row of a Databricks snapshot using SQL.

    Previous snapshot:
        Provides the approved schema and expected types.

    Current snapshot:
        Provides the values being validated.

    Only aggregate counts and limited invalid examples
    are returned to local Python.

    The original snapshot is never modified.
    """

    previous_snapshot_id = validate_snapshot_id(
        previous_snapshot_id
    )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    if previous_snapshot_id == current_snapshot_id:
        raise ValueError(
            "Previous and current snapshot IDs must be different."
        )

    if not isinstance(mapping_result, dict):
        raise TypeError(
            "Mapping result must be a dictionary."
        )

    if max_invalid_samples < 0:
        raise ValueError(
            "max_invalid_samples cannot be negative."
        )

    validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    # Read schema metadata only, not dataset rows.
    previous_schema = get_snapshot_schema(
        previous_snapshot_id
    )

    current_schema = get_snapshot_schema(
        current_snapshot_id
    )

    # Resolve the physical Delta table for the current snapshot.
    current_table = get_snapshot_data_table(
        current_snapshot_id
    )

    mappings = mapping_result.get("mappings", [])

    if not isinstance(mappings, list):
        raise ValueError(
            "Mappings must be a list."
        )

    confirmed_statuses = {
        "AUTO_MATCH",
        "PREVIOUSLY_APPROVED"
    }

    used_incoming = set()
    used_previous = set()

    column_results = {}
    unsupported_columns = []

    total_valid = 0
    total_invalid = 0
    total_nulls = 0
    total_review = 0

    snapshot_filter = (
        f"snapshot_id = '{escape_sql_value(current_snapshot_id)}'"
    )

    # Count rows once before validating individual columns.
    row_count_query = f"""
        SELECT COUNT(*)
        FROM {current_table}
        WHERE {snapshot_filter}
    """

    row_count_rows = execute_query(row_count_query)

    if not row_count_rows or not row_count_rows[0]:
        raise ValueError(
            "Unable to read current snapshot row count."
        )

    snapshot_total_rows = row_count_rows[0][0] or 0

    if snapshot_total_rows == 0:
        raise ValueError(
            f"Current snapshot contains no records: "
            f"{current_snapshot_id}"
        )

    confirmed_mappings = [
        mapping
        for mapping in mappings
        if isinstance(mapping, dict)
        and mapping.get("status") in confirmed_statuses
    ]

    if not confirmed_mappings:
        raise ValueError(
            "No confirmed column mappings are available "
            "for Databricks value validation."
        )

    for mapping in confirmed_mappings:

        incoming_name = mapping.get("incoming_column")
        previous_name = mapping.get("previous_column")

        if not incoming_name or not previous_name:
            raise ValueError(
                "Confirmed mapping is missing a column name."
            )

        if incoming_name in used_incoming:
            raise ValueError(
                f"Incoming column mapped more than once: "
                f"{incoming_name}"
            )

        if previous_name in used_previous:
            raise ValueError(
                f"Approved column mapped more than once: "
                f"{previous_name}"
            )

        if incoming_name not in current_schema:
            raise ValueError(
                f"Column not found in current snapshot: "
                f"{incoming_name}"
            )

        if previous_name not in previous_schema:
            raise ValueError(
                f"Column not found in approved snapshot: "
                f"{previous_name}"
            )

        used_incoming.add(incoming_name)
        used_previous.add(previous_name)

        expected_type = previous_schema[previous_name]

        (
            invalid_condition,
            review_condition,
            unsupported_reason
        ) = get_sql_validation_rule(
            incoming_name,
            expected_type
        )

        if unsupported_reason:

            unsupported_columns.append(incoming_name)

            column_results[incoming_name] = {
                "previous_column": previous_name,
                "expected_type": expected_type,
                "status": "REVIEW_REQUIRED",
                "message": unsupported_reason,
                "total_rows": snapshot_total_rows,
                "valid_count": None,
                "invalid_count": None,
                "null_count": None,
                "review_required_count": None,
                "invalid_values": []
            }

            continue

        column = quote_sql_column(incoming_name)

        # Full-column validation happens inside Databricks.
        aggregate_query = f"""
            SELECT
                COUNT(*) AS total_rows,

                COALESCE(
                    SUM(
                        CASE
                            WHEN {column} IS NULL THEN 1
                            ELSE 0
                        END
                    ),
                    0
                ) AS null_count,

                COALESCE(
                    SUM(
                        CASE
                            WHEN {invalid_condition} THEN 1
                            ELSE 0
                        END
                    ),
                    0
                ) AS invalid_count,

                COALESCE(
                    SUM(
                        CASE
                            WHEN ({review_condition})
                            THEN 1
                            ELSE 0
                        END
                    ),
                    0
                ) AS review_count

            FROM {current_table}

            WHERE {snapshot_filter}
        """

        rows = execute_query(aggregate_query)

        if not rows:
            raise ValueError(
                f"Unable to validate column: {incoming_name}"
            )

        total_rows = rows[0][0] or 0
        null_count = rows[0][1] or 0
        invalid_count = rows[0][2] or 0
        review_count = rows[0][3] or 0

        # Review count must only include non-null values
        # that were classified as invalid.
        if review_count > invalid_count:
            review_count = invalid_count

        valid_count = (
            total_rows - null_count - invalid_count
        )

        # Retrieve no more than max_invalid_samples examples.
        invalid_samples = []

        if invalid_count > 0 and max_invalid_samples > 0:

            sample_query = f"""
                SELECT
                    CAST(row_id AS STRING) AS sample_row_id,
                    CAST({column} AS STRING) AS invalid_value,

                    CASE
                        WHEN ({review_condition})
                        THEN
                            'Ambiguous date format; '
                            'analyst confirmation required'

                        WHEN TRIM(CAST({column} AS STRING)) = ''
                        THEN 'Empty string'

                        ELSE
                            'Value does not match approved data type'
                    END AS reason

                FROM {current_table}

                WHERE {snapshot_filter}
                  AND {column} IS NOT NULL
                  AND ({invalid_condition})

                LIMIT {int(max_invalid_samples)}
            """

            sample_rows = execute_query(sample_query)

            for sample in sample_rows:

                invalid_samples.append({
                    "sample_row_id": sample[0],
                    "value": sample[1],
                    "reason": sample[2],
                    "review_required": (
                        "Ambiguous date format"
                        in str(sample[2])
                    )
                })

        if review_count > 0:
            column_status = "REVIEW_REQUIRED"

        elif invalid_count > 0:
            column_status = "ISSUES_FOUND"

        else:
            column_status = "PASSED"

        column_results[incoming_name] = {
            "previous_column": previous_name,
            "mapping_status": mapping["status"],
            "expected_type": expected_type,
            "total_rows": total_rows,
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "null_count": null_count,
            "review_required_count": review_count,
            "invalid_values": invalid_samples,
            "status": column_status
        }

        total_valid += valid_count
        total_invalid += invalid_count
        total_nulls += null_count
        total_review += review_count

    if total_review > 0 or unsupported_columns:

        overall_status = "REVIEW_REQUIRED"

    elif total_invalid > 0:

        overall_status = "ISSUES_FOUND"

    else:

        overall_status = "PASSED"

    return {
        "previous_snapshot_id": previous_snapshot_id,
        "current_snapshot_id": current_snapshot_id,
        "validation_engine": "DATABRICKS_SQL",
        "status": overall_status,
        "total_rows_checked": snapshot_total_rows,
        "total_columns_validated": len(column_results),
        "total_valid_values": total_valid,
        "total_invalid_values": total_invalid,
        "total_null_values": total_nulls,
        "total_review_required": total_review,
        "unsupported_columns": unsupported_columns,
        "column_results": column_results,
        "message": (
            "Databricks SQL value validation completed. "
            "The full dataset remained inside Databricks."
        )
    }
