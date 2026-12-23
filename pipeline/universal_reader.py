
import json
import pandas as pd

from pathlib import Path
from pipeline.format_detector import detect_format


def read_dataset(file_path, sheet_name=0):
    """
    Read supported file formats and return a Pandas DataFrame.

    Supported formats:
    CSV, Excel, JSON, Parquet, TSV, TXT and XML.
    """

    path = Path(file_path)

    # Check whether file exists
    if not path.exists():
        raise FileNotFoundError(
            f"File not found: {file_path}"
        )

    if not path.is_file():
        raise ValueError(
            f"Path is not a file: {file_path}"
        )

    # Detect file format
    file_info = detect_format(path.name)
    file_format = file_info["format"]

    try:

        # CSV
        if file_format == "csv":
            df = pd.read_csv(path)

        # Excel
        elif file_format == "excel":
            df = pd.read_excel(
                path,
                sheet_name=sheet_name
            )

        # JSON
        elif file_format == "json":
            try:
                df = pd.read_json(path)
            except ValueError:
                # Handle JSON records stored as lines
                df = pd.read_json(
                    path,
                    lines=True
                )

        # Parquet
        elif file_format == "parquet":
            df = pd.read_parquet(path)

        # TSV
        elif file_format == "tsv":
            df = pd.read_csv(
                path,
                sep="\t"
            )

        # TXT
        elif file_format == "text":
            df = pd.read_csv(
                path,
                sep=None,
                engine="python"
            )

        # XML
        elif file_format == "xml":
            df = pd.read_xml(path)

        else:
            raise ValueError(
                f"Unsupported format: {file_format}"
            )

        # Validate result
        if not isinstance(df, pd.DataFrame):
            raise ValueError(
                "File could not be converted into a DataFrame."
            )

        if len(df.columns) == 0:
            raise ValueError(
                "Dataset contains no columns."
            )

        # Return dataset and metadata
        return {
            "data": df,
            "file_name": path.name,
            "file_format": file_format,
            "total_rows": len(df),
            "total_columns": len(df.columns),
            "columns": df.columns.tolist(),
            "status": "SUCCESS"
        }

    except Exception as error:
        raise ValueError(
            f"Failed to read {path.name}: {error}"
        ) from error
