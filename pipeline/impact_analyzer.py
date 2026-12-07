from pipeline.snapshot_manager import (
    get_snapshot_data,
    validate_same_table_snapshots
)
import hashlib
import json
from itertools import combinations

import pandas as pd


# --------------------------------------------------
# 1. NORMALIZE VALUES FOR COMPARISON
# --------------------------------------------------

def normalize_value(value):
    """Normalize values so equivalent values can be compared."""

    if pd.isna(value):
        return None

    if isinstance(value, str):
        return value.strip().lower()

    if hasattr(value, "isoformat"):
        return value.isoformat()

    return str(value)


# --------------------------------------------------
# 2. GENERATE ROW SIGNATURES
# --------------------------------------------------

def generate_row_signatures(df, columns):
    """Generate a stable hash for each row using selected columns."""

    signatures = []

    for _, row in df[columns].iterrows():

        values = {
            column: normalize_value(row[column])
            for column in columns
        }

        serialized = json.dumps(
            values,
            sort_keys=True,
            default=str
        )

        signature = hashlib.sha256(
            serialized.encode("utf-8")
        ).hexdigest()

        signatures.append(signature)

    return signatures


# --------------------------------------------------
# 3. DETECT POSSIBLE BUSINESS KEYS
# --------------------------------------------------

def detect_key_columns(previous_df, current_df):
    """
    Find common columns that contain unique, non-null values
    in both datasets.

    These are candidates, not guaranteed business keys.
    """

    common_columns = list(
        set(previous_df.columns) &
        set(current_df.columns)
    )

    candidates = []

    for column in common_columns:

        previous_values = previous_df[column].dropna()
        current_values = current_df[column].dropna()

        if previous_values.empty or current_values.empty:
            continue

        previous_unique = previous_values.is_unique
        current_unique = current_values.is_unique

        if previous_unique and current_unique:

            candidates.append(column)

    return candidates


# --------------------------------------------------
# 4. MATCH RECORDS
# --------------------------------------------------

def match_records(previous_df, current_df, key_columns=None):

    common_columns = [
        column for column in previous_df.columns
        if column in current_df.columns
    ]

    if not common_columns:
        return {
            "status": "UNCERTAIN",
            "message": "No common columns available.",
            "added_records": len(current_df),
            "removed_records": len(previous_df),
            "matched_records": 0,
            "modified_records": 0,
            "matching_strategy": "none"
        }

    # ------------------------------------------------
    # 1. ANALYST-PROVIDED KEY
    # ------------------------------------------------

    if key_columns:

        if isinstance(key_columns, str):
            key_columns = [key_columns]

        missing = [
            column for column in key_columns
            if column not in common_columns
        ]

        if missing:
            raise ValueError(
                f"Key columns not found: {missing}"
            )

        for column in key_columns:

            if (
                previous_df[column].isna().any()
                or current_df[column].isna().any()
                or not previous_df[column].is_unique
                or not current_df[column].is_unique
            ):
                raise ValueError(
                    f"Key column '{column}' is not unique "
                    "and non-null in both datasets."
                )

        strategy = "provided_key"

    # ------------------------------------------------
    # 2. NO ANALYST-PROVIDED KEY
    # ------------------------------------------------

    else:

        detected_keys = detect_key_columns(
            previous_df,
            current_df
        )

        return {
            "status": "REVIEW_REQUIRED",
            "message": (
                "Business key confirmation is required "
                "before record-level comparison."
            ),
            "candidate_key_columns": detected_keys,
            "matching_strategy": (
                "awaiting_analyst_confirmation"
            ),
            "matched_records": None,
            "added_records": None,
            "removed_records": None,
            "modified_records": None
        }

    # ------------------------------------------------
    # 3. GENERATE RECORD SIGNATURES
    # ------------------------------------------------

    previous_signatures = generate_row_signatures(
        previous_df,
        key_columns
    )

    current_signatures = generate_row_signatures(
        current_df,
        key_columns
    )

    previous_counts = pd.Series(
        previous_signatures
    ).value_counts()

    current_counts = pd.Series(
        current_signatures
    ).value_counts()

    common_signatures = (
        set(previous_counts.index) &
        set(current_counts.index)
    )

    matched = sum(
        int(min(previous_counts[s], current_counts[s]))
        for s in common_signatures
    )

    removed = len(previous_df) - matched
    added = len(current_df) - matched

    return {
        "status": "SUCCESS",
        "message": (
            "Records matched using the analyst-approved key."
        ),
        "matching_strategy": strategy,
        "key_columns": key_columns,
        "matched_records": int(matched),
        "added_records": int(added),
        "removed_records": int(removed),
        "modified_records": 0
    }

# --------------------------------------------------
# 5. DETECT CHANGED COLUMNS
# --------------------------------------------------

def detect_changed_columns(previous_df, current_df):

    common_columns = [
        column for column in previous_df.columns
        if column in current_df.columns
    ]

    changed_columns = []

    for column in common_columns:

        previous_values = set(
            previous_df[column]
            .dropna()
            .map(normalize_value)
        )

        current_values = set(
            current_df[column]
            .dropna()
            .map(normalize_value)
        )

        if previous_values != current_values:
            changed_columns.append(column)

    return changed_columns


# --------------------------------------------------
# 6. IDENTIFY AFFECTED REPORTS
# --------------------------------------------------

def identify_affected_reports(
    changed_columns,
    report_dependencies=None
):
    """
    report_dependencies example:

    {
        "Sales Report": ["sales", "region"],
        "Profit Report": ["profit", "cost"]
    }
    """

    if not report_dependencies:
        return {
            "status": "UNKNOWN",
            "affected_reports": [],
            "message": "No report dependency information provided."
        }

    affected_reports = []

    for report_name, dependent_columns in (
        report_dependencies.items()
    ):

        impacted_columns = list(
            set(changed_columns) &
            set(dependent_columns)
        )

        if impacted_columns:

            affected_reports.append({
                "report_name": report_name,
                "impacted_columns": impacted_columns
            })

    return {
        "status": "SUCCESS",
        "affected_reports": affected_reports
    }


# --------------------------------------------------
# 7. MAIN IMPACT ANALYZER
# --------------------------------------------------

def analyze_impact(
    previous_df,
    current_df,
    report_dependencies=None,
    key_columns=None,
    dataset_name="Unknown Dataset"
):

    if not isinstance(previous_df, pd.DataFrame):
        raise TypeError("previous_df must be a pandas DataFrame")

    if not isinstance(current_df, pd.DataFrame):
        raise TypeError("current_df must be a pandas DataFrame")

    record_comparison = match_records(
        previous_df,
        current_df,
        key_columns
    )

    changed_columns = detect_changed_columns(
        previous_df,
        current_df
    )

    affected_reports = identify_affected_reports(
        changed_columns,
        report_dependencies
    )

    return {
        "dataset_name": dataset_name,
        "record_comparison": record_comparison,
        "changed_columns": changed_columns,
        "affected_reports": affected_reports,
        "summary": {
            "previous_rows": len(previous_df),
            "current_rows": len(current_df),
            "added_records": record_comparison.get(
                "added_records", 0
            ),
            "removed_records": record_comparison.get(
                "removed_records", 0
            ),
            "changed_columns_count": len(changed_columns)
        }
    }

# ============================================================
# 8. ANALYZE IMPACT BETWEEN TWO DATABRICKS SNAPSHOTS
# ============================================================

def analyze_snapshot_impact(
    previous_snapshot_id,
    current_snapshot_id,
    report_dependencies=None,
    key_columns=None
):
    """
    Retrieve two snapshots from Databricks and analyze
    their record-level and report-level impact.
    """

    # 1. Validate both snapshots belong to the same table
    snapshot_info = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    source_table = snapshot_info["source_table"]

    # 2. Retrieve actual snapshot records
    previous_records = get_snapshot_data(
        previous_snapshot_id
    )

    current_records = get_snapshot_data(
        current_snapshot_id
    )

    # 3. Convert records into DataFrames
    previous_df = pd.DataFrame(previous_records)
    current_df = pd.DataFrame(current_records)

    # 4. Remove snapshot metadata columns
    metadata_columns = [
        "row_id",
        "snapshot_id",
        "snapshot_timestamp",
        "source_table"
    ]

    previous_df = previous_df.drop(
        columns=metadata_columns,
        errors="ignore"
    )

    current_df = current_df.drop(
        columns=metadata_columns,
        errors="ignore"
    )

    # 5. Run impact analysis
    result = analyze_impact(
        previous_df=previous_df,
        current_df=current_df,
        report_dependencies=report_dependencies,
        key_columns=key_columns,
        dataset_name=source_table
    )

    # 6. Include snapshot information
    result["snapshot_comparison"] = {
        "previous_snapshot_id": previous_snapshot_id,
        "current_snapshot_id": current_snapshot_id,
        "source_table": source_table
    }

    return result
