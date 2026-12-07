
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

    # Ensure both snapshots belong to the same source table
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

    # Null values are counted separately
    if pd.isna(value):
        return {
            "valid": True,
            "reason": None,
            "review_required": False
        }

    value = str(value).strip()

    expected_type = str(
        normalize_data_type(expected_type)
    ).lower()

    if value == "":
        return {
            "valid": False,
            "reason": "Empty string",
            "review_required": False
        }

    # ---------------- INTEGER ----------------

    if any(
        x in expected_type
        for x in ["int", "long", "short"]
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

            if not pd.notna(number) or number in [
                float("inf"), float("-inf")
            ]:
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

        # Ambiguous formats must not be guessed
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
# 4. VALIDATE ALL VALUES IN A COLUMN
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
# 5. VALIDATE DATA TYPES FOR THE COMPLETE DATASET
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

    # Prepare previous approved schema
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

        # Limit returned samples, not the actual validation
        result["invalid_values"] = (
            result["invalid_values"][:max_invalid_samples]
        )

        column_results[incoming_name] = result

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
        "status": overall_status,
        "total_columns_validated": len(column_results),
        "total_valid_values": total_valid,
        "total_invalid_values": total_invalid,
        "total_null_values": total_nulls,
        "total_review_required": total_review,
        "column_results": column_results,
        "message": "Data type value validation completed"
    }
