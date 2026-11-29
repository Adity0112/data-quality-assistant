
from pipeline.ingestion import (
    get_full_table_name,
    execute_query
)

from pipeline.snapshot_manager import (
    validate_snapshot_id,
    validate_same_table_snapshots
)

from config.settings import snapshot_schema_table


# ------------------------------------------------
# 1. GET SNAPSHOT SCHEMA
# ------------------------------------------------

def get_snapshot_schema(snapshot_id):

    snapshot_id = validate_snapshot_id(snapshot_id)

    schema_table = get_full_table_name(snapshot_schema_table)

    query = f"""
        SELECT column_name, data_type
        FROM {schema_table}
        WHERE snapshot_id = '{snapshot_id}'
        ORDER BY column_name
    """

    rows = execute_query(query)

    if not rows:
        raise ValueError(
            f"No schema information found for snapshot: {snapshot_id}"
        )

    return {
        row[0]: row[1]
        for row in rows
    }


# ------------------------------------------------
# 2. NORMALIZE DATA TYPES
# ------------------------------------------------

def normalize_data_type(data_type):

    if not data_type:
        return ""

    return str(data_type).strip().upper()


# ------------------------------------------------
# 3. COMPARE SNAPSHOT SCHEMAS
# ------------------------------------------------

def compare_snapshot_schemas(snapshot_id_1, snapshot_id_2):

    snapshot_id_1 = validate_snapshot_id(snapshot_id_1)
    snapshot_id_2 = validate_snapshot_id(snapshot_id_2)

    if snapshot_id_1 == snapshot_id_2:
        raise ValueError(
            "Please provide two different snapshot IDs."
        )

    # Ensure both snapshots belong to the same source table
    snapshot_info = validate_same_table_snapshots(
        snapshot_id_1,
        snapshot_id_2
    )

    schema_1 = get_snapshot_schema(snapshot_id_1)
    schema_2 = get_snapshot_schema(snapshot_id_2)

    columns_1 = set(schema_1.keys())
    columns_2 = set(schema_2.keys())

    added_columns = sorted(columns_2 - columns_1)
    removed_columns = sorted(columns_1 - columns_2)
    common_columns = sorted(columns_1 & columns_2)

    unchanged_columns = []
    changed_columns = []

    # Compare data types of common columns
    for column in common_columns:

        old_type = normalize_data_type(schema_1[column])
        new_type = normalize_data_type(schema_2[column])

        if old_type == new_type:

            unchanged_columns.append({
                "column_name": column,
                "data_type": new_type
            })

        else:

            changed_columns.append({
                "column_name": column,
                "previous_data_type": old_type,
                "latest_data_type": new_type
            })

    return {
        "source_table": snapshot_info["source_table"],

        "snapshot_id_1": snapshot_id_1,
        "snapshot_id_2": snapshot_id_2,

        "total_columns_snapshot_1": len(columns_1),
        "total_columns_snapshot_2": len(columns_2),

        "added_columns": added_columns,
        "removed_columns": removed_columns,
        "changed_columns": changed_columns,
        "unchanged_columns": unchanged_columns,

        "has_schema_changes": bool(
            added_columns
            or removed_columns
            or changed_columns
        )
    }


# ------------------------------------------------
# 4. RUN SCHEMA CHECK
# ------------------------------------------------

def run_schema_check(snapshot_id_1, snapshot_id_2):

    return compare_snapshot_schemas(
        snapshot_id_1,
        snapshot_id_2
    )
