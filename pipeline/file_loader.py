"""
Stream a local file into a Databricks Delta table.

Why: after a file is identified, the rest of NEXUS AI (snapshot,
schema mapping, quality, comparison, impact) works on Databricks
tables with SQL. This module moves the file there WITHOUT holding
the whole file in RAM:

  * pass 1 streams the file in chunks to infer one stable type per
    column;
  * pass 2 streams the file again and inserts each chunk with
    batched INSERT statements.

Only one chunk (FILE_LOAD_CHUNK_ROWS rows) is in memory at a time
for CSV / TSV / TXT / JSON-lines / Parquet. Excel, XML and
single-document JSON cannot be read incrementally by pandas, so
those are read once and then inserted in chunks (a limit of the
file formats, not of this loader).

The loader creates a NEW table and refuses to overwrite an existing
one. The caller must obtain analyst approval before calling it.
"""

import math
from pathlib import Path

import pandas as pd

from config.settings import FILE_LOAD_CHUNK_ROWS
from pipeline.format_detector import detect_format
from pipeline.ingestion import (
    execute_query,
    get_full_table_name,
    table_exists,
    validate_identifier
)

INSERT_BATCH_ROWS = 500

_TYPE_RANK = {
    "BOOLEAN": 0,
    "BIGINT": 1,
    "DOUBLE": 2,
    "TIMESTAMP": 3,
    "STRING": 4
}


# ------------------------------------------------------------
# chunk readers
# ------------------------------------------------------------

def iter_file_chunks(file_path, chunk_rows=None, sheet_name=0):
    """Yield DataFrames of at most chunk_rows rows."""

    chunk_rows = chunk_rows or FILE_LOAD_CHUNK_ROWS
    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")

    file_format = detect_format(path.name)["format"]

    if file_format in ("csv", "tsv", "text"):

        separator = "\t" if file_format == "tsv" else ","

        if file_format == "text":
            with open(path, "r", encoding="utf-8", errors="replace") as handle:
                separator = _sniff_separator(handle.readline())

        yield from pd.read_csv(
            path,
            sep=separator,
            chunksize=chunk_rows,
            engine="python" if len(separator) > 1 else "c"
        )
        return

    if file_format == "parquet":

        try:
            import pyarrow.parquet as pq
        except ImportError:
            frame = pd.read_parquet(path)
            yield from _split_frame(frame, chunk_rows)
            return

        for batch in pq.ParquetFile(path).iter_batches(
            batch_size=chunk_rows
        ):
            yield batch.to_pandas()

        return

    if file_format == "json":

        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            first_char = handle.read(1024).lstrip()[:1]

        if first_char == "[":
            # One JSON array: pandas cannot read it incrementally.
            frame = pd.read_json(path)
        else:
            # JSON Lines: one record per line, streamed in chunks.
            yield from pd.read_json(
                path, lines=True, chunksize=chunk_rows
            )
            return

    elif file_format == "excel":
        frame = pd.read_excel(path, sheet_name=sheet_name)

    elif file_format == "xml":
        frame = pd.read_xml(path)

    else:
        raise ValueError(f"Unsupported format: {file_format}")

    yield from _split_frame(frame, chunk_rows)


def _split_frame(frame, chunk_rows):

    for start in range(0, len(frame), chunk_rows):
        yield frame.iloc[start:start + chunk_rows]


def _sniff_separator(first_line):

    candidates = ["\t", "|", ";", ","]

    return max(candidates, key=lambda sep: first_line.count(sep))


# ------------------------------------------------------------
# type inference
# ------------------------------------------------------------

def _series_type(series):

    if pd.api.types.is_bool_dtype(series):
        return "BOOLEAN"

    if pd.api.types.is_integer_dtype(series):
        return "BIGINT"

    if pd.api.types.is_float_dtype(series):
        return "DOUBLE"

    if pd.api.types.is_datetime64_any_dtype(series):
        return "TIMESTAMP"

    return "STRING"


def _merge_types(left, right):

    if left is None:
        return right

    if left == right:
        return left

    if {left, right} == {"BIGINT", "DOUBLE"}:
        return "DOUBLE"

    return "STRING"


def infer_column_types(file_path, chunk_rows=None, sheet_name=0):
    """Pass 1: one stable type per column, streaming."""

    types = {}
    order = []

    for chunk in iter_file_chunks(file_path, chunk_rows, sheet_name):

        for column in chunk.columns:

            name = str(column)

            if name not in types:
                order.append(name)
                types[name] = None

            if chunk[column].isna().all():
                continue

            types[name] = _merge_types(
                types[name], _series_type(chunk[column])
            )

    return [(name, types[name] or "STRING") for name in order]


# ------------------------------------------------------------
# SQL building
# ------------------------------------------------------------

def quote_identifier(name):

    return "`" + str(name).replace("`", "``") + "`"


def sql_literal(value, sql_type):

    if value is None:
        return "NULL"

    try:
        if pd.isna(value):
            return "NULL"
    except (TypeError, ValueError):
        pass

    if sql_type == "BOOLEAN":
        return "TRUE" if bool(value) else "FALSE"

    if sql_type in ("BIGINT", "DOUBLE"):

        number = float(value) if sql_type == "DOUBLE" else int(value)

        if isinstance(number, float) and not math.isfinite(number):
            return "NULL"

        return repr(number)

    if sql_type == "TIMESTAMP":
        return f"CAST('{pd.Timestamp(value).isoformat()}' AS TIMESTAMP)"

    text = str(value).replace("\\", "\\\\").replace("'", "''")

    return f"'{text}'"


def build_create_table_sql(full_table_name, column_types):

    columns = ",\n    ".join(
        f"{quote_identifier(name)} {sql_type}"
        for name, sql_type in column_types
    )

    # Column mapping lets Delta keep original column names that
    # contain spaces or symbols, so the schema is not altered.
    return f"""
        CREATE TABLE {full_table_name} (
            {columns}
        )
        USING DELTA
        TBLPROPERTIES (
            'delta.columnMapping.mode' = 'name',
            'delta.minReaderVersion' = '2',
            'delta.minWriterVersion' = '5'
        )
    """


def build_insert_sql(full_table_name, column_types, rows):

    names = ", ".join(quote_identifier(n) for n, _ in column_types)

    values = ",\n".join(
        "(" + ", ".join(
            sql_literal(value, sql_type)
            for value, (_, sql_type) in zip(row, column_types)
        ) + ")"
        for row in rows
    )

    return f"INSERT INTO {full_table_name} ({names})\nVALUES\n{values}"


# ------------------------------------------------------------
# main entry point
# ------------------------------------------------------------

def stage_file_to_databricks(
    file_path,
    table_name,
    chunk_rows=None,
    sheet_name=0,
    executor=None,
    exists_check=None
):
    """
    Load a local file into a NEW Databricks table, chunk by chunk.

    Requires prior analyst approval (enforced by the caller).
    """

    validate_identifier(table_name)

    executor = executor or execute_query
    exists_check = exists_check or table_exists

    if exists_check(table_name):
        raise ValueError(
            f"Table '{table_name}' already exists. "
            "Choose a different staging table name."
        )

    chunk_rows = chunk_rows or FILE_LOAD_CHUNK_ROWS

    column_types = infer_column_types(file_path, chunk_rows, sheet_name)

    if not column_types:
        raise ValueError("File contains no columns.")

    full_name = get_full_table_name(table_name)

    executor(build_create_table_sql(full_name, column_types))

    total_rows = 0

    for chunk in iter_file_chunks(file_path, chunk_rows, sheet_name):

        chunk = chunk[[c for c in chunk.columns]]
        chunk.columns = [str(c) for c in chunk.columns]

        ordered = chunk.reindex(
            columns=[name for name, _ in column_types]
        )

        records = ordered.astype(object).where(ordered.notna(), None)

        rows = records.values.tolist()

        for start in range(0, len(rows), INSERT_BATCH_ROWS):

            executor(build_insert_sql(
                full_name,
                column_types,
                rows[start:start + INSERT_BATCH_ROWS]
            ))

        total_rows += len(rows)

    return {
        "status": "SUCCESS",
        "table_name": table_name,
        "full_table_name": full_name,
        "total_rows": total_rows,
        "columns": [
            {"column_name": n, "data_type": t.lower()}
            for n, t in column_types
        ]
    }
