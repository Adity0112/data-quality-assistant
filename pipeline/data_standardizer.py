
import pandas as pd
import re
import hashlib
import json
from datetime import datetime


def normalize_column_name(column_name):
    """
    Normalize column names for technical comparison.

    Example:
    'Region Name' -> 'region_name'
    ' Sales Amount ' -> 'sales_amount'
    """

    name = str(column_name).strip().lower()

    # Replace spaces and special characters with underscores
    name = re.sub(r"[^a-zA-Z0-9]+", "_", name)

    # Remove leading and trailing underscores
    name = name.strip("_")

    return name


def get_column_metadata(df):
    """
    Collect metadata for every column.
    """

    columns_metadata = []

    for column in df.columns:

        series = df[column]

        column_info = {
            "original_name": str(column),
            "normalized_name": normalize_column_name(column),
            "data_type": str(series.dtype),
            "null_count": int(series.isna().sum()),
            "non_null_count": int(series.notna().sum()),
            "unique_count": int(series.nunique()),
            "sample_values": [
                str(value)
                for value in series.dropna().head(5).tolist()
            ]
        }

        columns_metadata.append(column_info)

    return columns_metadata


def generate_dataset_fingerprint(df):
    """
    Generate a fingerprint based on column names and data types.

    This helps identify structurally similar datasets.
    It is NOT a unique dataset identity.
    """

    schema = [
        {
            "column": str(column),
            "dtype": str(df[column].dtype)
        }
        for column in df.columns
    ]

    schema_string = json.dumps(
        schema,
        sort_keys=True
    )

    fingerprint = hashlib.sha256(
        schema_string.encode("utf-8")
    ).hexdigest()

    return fingerprint


def standardize_dataset(df, file_name="unknown"):

    """
    Prepare an incoming DataFrame for downstream
    data-quality processing.

    Original data and column names are preserved.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input must be a Pandas DataFrame")

    if df.empty:
        raise ValueError("Dataset is empty")

    if len(df.columns) == 0:
        raise ValueError("Dataset has no columns")

    # Check for duplicate original column names
    if df.columns.duplicated().any():
        duplicates = df.columns[df.columns.duplicated()].tolist()

        raise ValueError(
            f"Duplicate column names found: {duplicates}"
        )

    # Preserve original DataFrame
    standardized_df = df.copy(deep=True)

    # Generate normalized names separately
    normalized_names = [
        normalize_column_name(column)
        for column in standardized_df.columns
    ]

    # Detect collisions after normalization
    if len(normalized_names) != len(set(normalized_names)):
        raise ValueError(
            "Multiple columns produce the same normalized name. "
            "Manual review is required."
        )

    # Collect column metadata
    columns_metadata = get_column_metadata(
        standardized_df
    )

    # Generate schema fingerprint
    fingerprint = generate_dataset_fingerprint(
        standardized_df
    )

    # Dataset metadata
    metadata = {
        "file_name": file_name,
        "processed_at": datetime.now().isoformat(),
        "total_rows": int(len(standardized_df)),
        "total_columns": int(len(standardized_df.columns)),
        "original_columns": [
            str(column)
            for column in standardized_df.columns
        ],
        "normalized_columns": normalized_names,
        "columns_metadata": columns_metadata,
        "schema_fingerprint": fingerprint,
        "status": "SUCCESS"
    }

    return {
        "data": standardized_df,
        "metadata": metadata,
        "status": "SUCCESS"
    }
