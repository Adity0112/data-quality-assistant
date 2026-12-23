
import pandas as pd
import numpy as np
from datetime import datetime


def profile_numeric_column(series):
    """
    Generate statistics for numeric columns.
    """

    numeric_data = pd.to_numeric(
        series,
        errors="coerce"
    ).dropna()

    if numeric_data.empty:
        return {
            "min": None,
            "max": None,
            "mean": None,
            "median": None,
            "std": None,
            "outlier_count": 0
        }

    # Calculate IQR for potential outliers
    q1 = numeric_data.quantile(0.25)
    q3 = numeric_data.quantile(0.75)

    iqr = q3 - q1

    lower_bound = q1 - (1.5 * iqr)
    upper_bound = q3 + (1.5 * iqr)

    outliers = numeric_data[
        (numeric_data < lower_bound) |
        (numeric_data > upper_bound)
    ]

    return {
        "min": float(numeric_data.min()),
        "max": float(numeric_data.max()),
        "mean": float(numeric_data.mean()),
        "median": float(numeric_data.median()),
        "std": float(numeric_data.std())
        if len(numeric_data) > 1 else 0.0,
        "outlier_count": int(len(outliers))
    }


def profile_categorical_column(series):
    """
    Generate statistics for categorical columns.
    """

    value_counts = series.dropna().astype(str).value_counts()

    return {
        "unique_count": int(series.nunique()),
        "top_values": {
            str(key): int(value)
            for key, value in value_counts.head(10).items()
        }
    }


def profile_datetime_column(series):
    """
    Inspect values that can be parsed as dates.

    Does not modify the original column.
    """

    parsed_dates = pd.to_datetime(
        series,
        errors="coerce"
    )

    valid_dates = parsed_dates.dropna()

    if valid_dates.empty:
        return {
            "valid_date_count": 0,
            "invalid_date_count": int(series.notna().sum()),
            "min_date": None,
            "max_date": None
        }

    return {
        "valid_date_count": int(len(valid_dates)),
        "invalid_date_count": int(
            series.notna().sum() - len(valid_dates)
        ),
        "min_date": str(valid_dates.min()),
        "max_date": str(valid_dates.max())
    }


def profile_column(series):
    """
    Generate a complete profile for one column.
    """

    total_rows = len(series)

    null_count = int(series.isna().sum())

    non_null_count = total_rows - null_count

    null_percentage = (
        (null_count / total_rows) * 100
        if total_rows > 0 else 0
    )

    result = {
        "data_type": str(series.dtype),
        "total_count": int(total_rows),
        "null_count": null_count,
        "non_null_count": non_null_count,
        "null_percentage": round(null_percentage, 2),
        "unique_count": int(series.nunique()),
        "duplicate_value_count": int(
            non_null_count - series.nunique()
        )
    }

    # Numeric profiling
    if pd.api.types.is_numeric_dtype(series):
        result["profile_type"] = "numeric"
        result["statistics"] = profile_numeric_column(series)

    # Datetime profiling
    elif pd.api.types.is_datetime64_any_dtype(series):
        result["profile_type"] = "datetime"
        result["statistics"] = profile_datetime_column(series)

    # Categorical / string profiling
    else:
        result["profile_type"] = "categorical"
        result["statistics"] = profile_categorical_column(series)

        # Inspect possible date values without changing the data
        date_profile = profile_datetime_column(series)

        result["possible_date_pattern"] = date_profile

    return result


def profile_dataset(df, file_name="unknown"):
    """
    Generate a complete dataset profile.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input must be a Pandas DataFrame")

    if df.empty:
        raise ValueError("Dataset is empty")

    if len(df.columns) == 0:
        raise ValueError("Dataset has no columns")

    column_profiles = {}

    for column in df.columns:
        column_profiles[str(column)] = profile_column(
            df[column]
        )

    dataset_profile = {
        "file_name": file_name,
        "profiled_at": datetime.now().isoformat(),
        "total_rows": int(len(df)),
        "total_columns": int(len(df.columns)),
        "total_nulls": int(df.isna().sum().sum()),
        "duplicate_rows": int(df.duplicated().sum()),
        "columns": column_profiles,
        "status": "SUCCESS"
    }

    return dataset_profile
