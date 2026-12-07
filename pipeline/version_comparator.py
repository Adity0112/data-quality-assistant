
import pandas as pd

from pipeline.snapshot_manager import (
    get_snapshot_data,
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


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def prepare_dataframe(records):
    """
    Convert snapshot records into a DataFrame
    and remove snapshot metadata columns.
    """

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)

    df = df.drop(
        columns=[
            column
            for column in METADATA_COLUMNS
            if column in df.columns
        ],
        errors="ignore"
    )

    return df


def normalize_column_name(column_name):
    return str(column_name).strip().lower()


def normalize_value(value):
    """
    Normalize values for reliable comparison.
    """

    if pd.isna(value):
        return None

    if isinstance(value, str):
        return value.strip()

    if hasattr(value, "isoformat"):
        return value.isoformat()

    return str(value)


# ============================================================
# 3. COMPARE COLUMN STRUCTURE
# ============================================================

def compare_columns(previous_df, current_df):
    """
    Identify added, removed and unchanged columns.
    """

    previous_columns = list(previous_df.columns)
    current_columns = list(current_df.columns)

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

def compare_data_types(previous_df, current_df):
    """
    Detect data-type changes in common columns.
    """

    changes = []

    common_columns = (
        set(previous_df.columns) &
        set(current_df.columns)
    )

    for column in sorted(common_columns):

        previous_type = str(
            previous_df[column].dtype
        )

        current_type = str(
            current_df[column].dtype
        )

        if previous_type != current_type:

            changes.append({
                "column": column,
                "previous_type": previous_type,
                "current_type": current_type,
                "status": "TYPE_CHANGED"
            })

    return {
        "status": (
            "CHANGES_FOUND" if changes else "NO_CHANGES"
        ),
        "changes": changes
    }


# ============================================================
# 5. COMPARE ROW COUNTS
# ============================================================

def compare_row_counts(previous_df, current_df):

    previous_count = len(previous_df)
    current_count = len(current_df)

    difference = current_count - previous_count

    return {
        "previous_rows": previous_count,
        "current_rows": current_count,
        "difference": difference,
        "status": (
            "INCREASED" if difference > 0
            else "DECREASED" if difference < 0
            else "UNCHANGED"
        )
    }


# ============================================================
# 6. COMPARE NULL COUNTS
# ============================================================

def compare_null_counts(previous_df, current_df):

    previous_nulls = previous_df.isnull().sum()
    current_nulls = current_df.isnull().sum()

    common_columns = (
        set(previous_df.columns) &
        set(current_df.columns)
    )

    changes = []

    for column in sorted(common_columns):

        previous_count = int(
            previous_nulls[column]
        )

        current_count = int(
            current_nulls[column]
        )

        difference = current_count - previous_count

        if difference != 0:

            changes.append({
                "column": column,
                "previous_nulls": previous_count,
                "current_nulls": current_count,
                "difference": difference
            })

    return {
        "previous_total_nulls": int(
            previous_nulls.sum()
        ),
        "current_total_nulls": int(
            current_nulls.sum()
        ),
        "changed_columns": changes
    }


# ============================================================
# 7. COMPARE DUPLICATE COUNTS
# ============================================================

def compare_duplicates(previous_df, current_df):

    previous_duplicates = int(
        previous_df.duplicated().sum()
    )

    current_duplicates = int(
        current_df.duplicated().sum()
    )

    return {
        "previous_duplicates": previous_duplicates,
        "current_duplicates": current_duplicates,
        "difference": (
            current_duplicates - previous_duplicates
        )
    }


# ============================================================
# 8. DETECT CHANGED VALUES
# ============================================================

def detect_changed_values(
    previous_df,
    current_df,
    key_columns
):
    """
    Compare individual records using an approved key.

    Returns records whose non-key column values changed.
    """

    if isinstance(key_columns, str):
        key_columns = [key_columns]

    if not key_columns:
        return {
            "status": "REVIEW_REQUIRED",
            "message": "Business key confirmation is required.",
            "modified_records": None,
            "changes": []
        }

    missing_keys = [
        column
        for column in key_columns
        if column not in previous_df.columns
        or column not in current_df.columns
    ]

    if missing_keys:
        raise ValueError(
            f"Key columns not found: {missing_keys}"
        )

    # Validate composite keys as a combination.
    previous_keys = previous_df[key_columns]
    current_keys = current_df[key_columns]

    if (
        previous_keys.isna().any().any()
        or current_keys.isna().any().any()
    ):
        raise ValueError(
            "Business key contains null values."
        )

    if (
        previous_keys.duplicated().any()
        or current_keys.duplicated().any()
    ):
        raise ValueError(
            "Business key combination is not unique."
        )

    common_columns = [
        column
        for column in previous_df.columns
        if column in current_df.columns
        and column not in key_columns
    ]

    previous_indexed = previous_df.set_index(
        key_columns,
        drop=False
    )

    current_indexed = current_df.set_index(
        key_columns,
        drop=False
    )

    common_keys = previous_indexed.index.intersection(
        current_indexed.index
    )

    changes = []

    for key in common_keys:

        old_record = previous_indexed.loc[key]
        new_record = current_indexed.loc[key]

        changed_fields = {}

        for column in common_columns:

            old_value = normalize_value(
                old_record[column]
            )

            new_value = normalize_value(
                new_record[column]
            )

            if old_value != new_value:

                changed_fields[column] = {
                    "previous_value": old_value,
                    "current_value": new_value
                }

        if changed_fields:

            if len(key_columns) == 1:
                key_value = key[0] if isinstance(key, tuple) else key
            else:
                key_value = key

            changes.append({
                "key": key_value,
                "changed_fields": changed_fields
            })

    return {
        "status": "SUCCESS",
        "modified_records": len(changes),
        "changes": changes
    }


# ============================================================
# 9. MAIN DATAFRAME VERSION COMPARISON
# ============================================================

def compare_versions(
    previous_df,
    current_df,
    dataset_name="Unknown Dataset",
    key_columns=None
):
    """
    Compare two versions of a dataset.
    """

    if not isinstance(previous_df, pd.DataFrame):
        raise TypeError(
            "previous_df must be a pandas DataFrame"
        )

    if not isinstance(current_df, pd.DataFrame):
        raise TypeError(
            "current_df must be a pandas DataFrame"
        )

    if previous_df.empty and current_df.empty:
        return {
            "status": "EMPTY_DATASETS",
            "message": "Both dataset versions are empty."
        }

    column_comparison = compare_columns(
        previous_df,
        current_df
    )

    datatype_comparison = compare_data_types(
        previous_df,
        current_df
    )

    row_comparison = compare_row_counts(
        previous_df,
        current_df
    )

    null_comparison = compare_null_counts(
        previous_df,
        current_df
    )

    duplicate_comparison = compare_duplicates(
        previous_df,
        current_df
    )

    value_comparison = detect_changed_values(
        previous_df,
        current_df,
        key_columns
    )

    has_changes = any([
        column_comparison["added_columns"],
        column_comparison["removed_columns"],
        column_comparison["renamed_case_columns"],
        datatype_comparison["changes"],
        row_comparison["difference"] != 0,
        null_comparison["changed_columns"],
        duplicate_comparison["difference"] != 0,
        value_comparison.get("modified_records", 0) or 0
    ])

    return {
        "status": (
            "CHANGES_FOUND" if has_changes
            else "NO_CHANGES"
        ),
        "dataset_name": dataset_name,
        "column_comparison": column_comparison,
        "datatype_comparison": datatype_comparison,
        "row_comparison": row_comparison,
        "null_comparison": null_comparison,
        "duplicate_comparison": duplicate_comparison,
        "value_comparison": value_comparison
    }


# ============================================================
# 10. COMPARE TWO DATABRICKS SNAPSHOTS
# ============================================================

def compare_snapshot_versions(
    previous_snapshot_id,
    current_snapshot_id,
    key_columns=None
):
    """
    Retrieve and compare two Databricks snapshots.
    """

    previous_snapshot_id = validate_snapshot_id(
        previous_snapshot_id
    )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    snapshot_info = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    source_table = snapshot_info["source_table"]

    previous_records = get_snapshot_data(
        previous_snapshot_id
    )

    current_records = get_snapshot_data(
        current_snapshot_id
    )

    previous_df = prepare_dataframe(
        previous_records
    )

    current_df = prepare_dataframe(
        current_records
    )

    result = compare_versions(
        previous_df=previous_df,
        current_df=current_df,
        dataset_name=source_table,
        key_columns=key_columns
    )

    result["snapshot_information"] = {
        "previous_snapshot_id": previous_snapshot_id,
        "current_snapshot_id": current_snapshot_id,
        "source_table": source_table
    }

    return result
