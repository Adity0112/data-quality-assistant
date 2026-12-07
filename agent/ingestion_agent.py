
import pandas as pd

from pipeline.universal_reader import read_dataset

from pipeline.ingestion import (
    get_connection,
    get_full_table_name,
    get_table_schema
)

from agent.state import WorkflowState


# ============================================================
# 1. HELPER: GENERATE DATASET SCHEMA
# ============================================================

def generate_schema(df):
    """
    Generate column metadata from a Pandas DataFrame.
    """

    schema = []

    for column in df.columns:

        sample_values = (
            df[column]
            .dropna()
            .head(5)
            .tolist()
        )

        # Convert NumPy/Pandas values to Python values
        sample_values = [
            value.isoformat()
            if hasattr(value, "isoformat")
            else value.item()
            if hasattr(value, "item")
            else value
            for value in sample_values
        ]

        schema.append({
            "column_name": str(column),
            "data_type": str(df[column].dtype),
            "nullable": bool(df[column].isna().any()),
            "sample_values": sample_values
        })

    return schema


# ============================================================
# 2. READ FILE UPLOAD
# ============================================================

def ingest_file(file_path):
    """
    Read an uploaded file using the existing universal reader.
    """

    result = read_dataset(file_path)

    df = result["data"]

    return {
        "data": df,
        "source_type": "FILE_UPLOAD",
        "source_name": result["file_name"],
        "file_path": file_path,
        "total_rows": result["total_rows"],
        "total_columns": result["total_columns"],
        "schema": generate_schema(df),
        "file_format": result["file_format"],
        "status": "SUCCESS"
    }


# ============================================================
# 3. READ COMPLETE DATABRICKS TABLE
# ============================================================

def ingest_databricks_table(
    table_name,
    catalog=None,
    schema=None
):
    """
    Read the complete Databricks table into a Pandas DataFrame.

    Uses the existing Databricks connection and identifier
    validation from pipeline.ingestion.
    """

    full_table_name = get_full_table_name(
        table_name=table_name,
        catalog=catalog,
        schema=schema
    )

    connection = get_connection()

    try:

        cursor = connection.cursor()

        try:

            query = f"""
                SELECT *
                FROM {full_table_name}
            """

            cursor.execute(query)

            # Extract column names
            if cursor.description is None:
                raise ValueError(
                    "Databricks query did not return columns."
                )

            columns = [
                description[0]
                for description in cursor.description
            ]

            # Fetch complete table
            rows = cursor.fetchall()

            # Create DataFrame
            df = pd.DataFrame(
                rows,
                columns=columns
            )

        finally:
            cursor.close()

    finally:
        connection.close()

    if len(df.columns) == 0:
        raise ValueError(
            "Databricks table contains no columns."
        )

    table_schema = get_table_schema(
        table_name=table_name,
        catalog=catalog,
        schema=schema
    )

    # Preserve Databricks schema information
    schema_metadata = generate_schema(df)

    databricks_types = {
        item["column_name"]: item["data_type"]
        for item in table_schema
    }

    for column in schema_metadata:
        column_name = column["column_name"]

        if column_name in databricks_types:
            column["databricks_data_type"] = (
                databricks_types[column_name]
            )

    return {
        "data": df,
        "source_type": "DATABRICKS_TABLE",
        "source_name": full_table_name,
        "catalog": catalog,
        "schema_name": schema,
        "table_name": table_name,
        "total_rows": len(df),
        "total_columns": len(df.columns),
        "schema": schema_metadata,
        "status": "SUCCESS"
    }


# ============================================================
# 4. MAIN INGESTION AGENT
# ============================================================

def ingestion_agent(state: WorkflowState) -> dict:
    """
    Main ingestion agent.

    Supports:
        1. FILE_UPLOAD
        2. DATABRICKS_TABLE

    Returns updated LangGraph workflow state.
    """

    try:

        source_type = state.get("source_type")

        # ----------------------------------------------------
        # FILE UPLOAD
        # ----------------------------------------------------

        if source_type == "FILE_UPLOAD":

            file_path = (
                state.get("file_path")
                or state.get("source_name")
            )

            if not file_path:
                raise ValueError(
                    "File path was not provided."
                )

            result = ingest_file(file_path)

        # ----------------------------------------------------
        # DATABRICKS TABLE
        # ----------------------------------------------------

        elif source_type == "DATABRICKS_TABLE":

            table_name = state.get("table_name")

            if not table_name:
                raise ValueError(
                    "Databricks table name was not provided."
                )

            result = ingest_databricks_table(
                table_name=table_name,
                catalog=state.get("catalog"),
                schema=state.get("schema_name")
            )

        # ----------------------------------------------------
        # INVALID SOURCE
        # ----------------------------------------------------

        else:

            raise ValueError(
                "Invalid source_type. "
                "Expected FILE_UPLOAD or DATABRICKS_TABLE."
            )

        # ----------------------------------------------------
        # UPDATE WORKFLOW STATE
        # ----------------------------------------------------

        return {
            "source_type": result["source_type"],
            "source_name": result["source_name"],

            "file_path": result.get("file_path"),

            "catalog": result.get("catalog"),

            "schema_name": result.get("schema_name"),

            "table_name": result.get("table_name"),

            "incoming_data": result["data"],

            "incoming_schema": result["schema"],

            "total_rows": result["total_rows"],

            "total_columns": result["total_columns"],

            "ingestion_status": "SUCCESS",

            "current_agent": "INGESTION_AGENT",

            "next_agent": "DATASET_AGENT",

            "workflow_status": "IN_PROGRESS",

            "errors": state.get("errors", [])
        }

    except Exception as error:

        errors = list(state.get("errors", []))

        errors.append(
            f"Ingestion Agent Error: {str(error)}"
        )

        return {
            "ingestion_status": "FAILED",

            "current_agent": "INGESTION_AGENT",

            "next_agent": "",

            "workflow_status": "FAILED",

            "errors": errors
        }
