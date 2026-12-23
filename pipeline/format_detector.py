
from pathlib import Path


SUPPORTED_FORMATS = {
    ".csv": "csv",
    ".xlsx": "excel",
    ".xls": "excel",
    ".json": "json",
    ".parquet": "parquet",
    ".tsv": "tsv",
    ".txt": "text",
    ".xml": "xml",
}


def detect_format(file_name: str) -> dict:
    """
    Detect the format of an incoming dataset using its file extension.
    """

    if not file_name:
        raise ValueError("File name cannot be empty.")

    extension = Path(file_name).suffix.lower()

    if not extension:
        raise ValueError("File has no extension.")

    if extension not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported file format: {extension}"
        )

    return {
        "file_name": Path(file_name).name,
        "extension": extension,
        "format": SUPPORTED_FORMATS[extension],
        "status": "SUPPORTED"
    }


def get_supported_formats() -> list:
    """
    Return all supported file extensions.
    """

    return list(SUPPORTED_FORMATS.keys())
