
from pipeline.snapshot_manager import (
    validate_snapshot_id,
    validate_same_table_snapshots
)

from pipeline.schema_check import (
    get_snapshot_schema,
    normalize_data_type
)


# ------------------------------------------------
# 1. CHECK DATA TYPES
# ------------------------------------------------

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

    return {
        "source_table": snapshot_info["source_table"],

        "previous_snapshot_id": previous_snapshot_id,
        "current_snapshot_id": current_snapshot_id,

        "added_columns": added_columns,
        "removed_columns": removed_columns,

        "changed_data_types": changed_data_types,
        "unchanged_data_types": unchanged_data_types,

        "has_datatype_changes": bool(
            added_columns
            or removed_columns
            or changed_data_types
        )
    }


# ------------------------------------------------
# 2. RUN DATA TYPE CHECK
# ------------------------------------------------

def run_datatype_check(previous_snapshot_id, current_snapshot_id):

    return check_data_types(
        previous_snapshot_id,
        current_snapshot_id
    )
