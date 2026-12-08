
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
# 3. READ DATABRICKS TABLE USING BATCH PROCESSING
# ============================================================

def ingest_databricks_table(
    table_name,
    catalog=None,
    schema=None,
    batch_size=5000,
    max_rows=None
):
    """
    Read a Databricks table in batches.

    Parameters:
        table_name: Databricks table name.
        catalog: Databricks catalog name.
        schema: Databricks schema name.
        batch_size: Number of rows fetched per batch.
        max_rows: Maximum rows to fetch.
                  None means fetch the complete table.

    Note:
        Batching reduces the size of each fetch operation.
        The final DataFrame still contains all fetched rows.
    """

    # --------------------------------------------------------
    # VALIDATE INPUT PARAMETERS
    # --------------------------------------------------------

    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise ValueError(
            "batch_size must be a positive integer."
        )

    if max_rows is not None:

        if (
            not isinstance(max_rows, int)
            or isinstance(max_rows, bool)
            or max_rows <= 0
        ):
            raise ValueError(
                "max_rows must be a positive integer or None."
            )

    # --------------------------------------------------------
    # GET FULL TABLE NAME
    # --------------------------------------------------------

    full_table_name = get_full_table_name(
        table_name=table_name,
        catalog=catalog,
        schema=schema
    )

    connection = get_connection()

    batches = []
    columns = []

    total_fetched = 0

    try:

        cursor = connection.cursor()

        try:

            # ------------------------------------------------
            # BUILD SQL QUERY
            # ------------------------------------------------

            query = f"""
                SELECT *
                FROM {full_table_name}
            """

            if max_rows is not None:

                query += f" LIMIT {max_rows}"

            cursor.execute(query)

            # ------------------------------------------------
            # EXTRACT COLUMN NAMES
            # ------------------------------------------------

            if cursor.description is None:

                raise ValueError(
                    "Databricks query did not return columns."
                )

            columns = [
                description[0]
                for description in cursor.description
            ]

            # ------------------------------------------------
            # FETCH DATA IN BATCHES
            # ------------------------------------------------

            while True:

                rows = cursor.fetchmany(batch_size)

                if not rows:
                    break

                batch_df = pd.DataFrame(
                    rows,
                    columns=columns
                )

                batches.append(batch_df)

                total_fetched += len(rows)

                print(
                    f"[INGESTION] "
                    f"Batch fetched: {len(rows)} rows | "
                    f"Total fetched: {total_fetched}"
                )

        finally:

            cursor.close()

    finally:

        connection.close()

    # --------------------------------------------------------
    # COMBINE BATCHES INTO DATAFRAME
    # --------------------------------------------------------

    if batches:

        df = pd.concat(
            batches,
            ignore_index=True
        )

    else:

        df = pd.DataFrame(
            columns=columns
        )

    if len(df.columns) == 0:

        raise ValueError(
            "Databricks table contains no columns."
        )

    # --------------------------------------------------------
    # GET ORIGINAL DATABRICKS SCHEMA
    # --------------------------------------------------------

    table_schema = get_table_schema(
        table_name=table_name,
        catalog=catalog,
        schema=schema
    )

    # --------------------------------------------------------
    # GENERATE DATAFRAME SCHEMA
    # --------------------------------------------------------

    schema_metadata = generate_schema(df)

    # Preserve original Databricks data types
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

    # --------------------------------------------------------
    # RETURN INGESTION RESULT
    # --------------------------------------------------------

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

        "batch_size": batch_size,

        "max_rows": max_rows,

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

    print("\n========================================")
    print("INGESTION AGENT STARTED")
    print("========================================")

    try:

        source_type = state.get("source_type")

        print(f"[INGESTION] Source type: {source_type}")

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

            print(
                f"[INGESTION] Reading file: {file_path}"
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

            print(
                f"[INGESTION] Reading Databricks table: "
                f"{table_name}"
            )

            result = ingest_databricks_table(
                table_name=table_name,
                catalog=state.get("catalog"),
                schema=state.get("schema_name"),
                batch_size=state.get(
                    "batch_size",
                    5000
                ),
                max_rows=state.get("max_rows")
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
        # DISPLAY INGESTION SUMMARY
        # ----------------------------------------------------

        print("\n[INGESTION] INGESTION SUMMARY")

        print(
            f"Source: {result['source_name']}"
        )

        print(
            f"Rows: {result['total_rows']}"
        )

        print(
            f"Columns: {result['total_columns']}"
        )

        print(
            f"Status: {result['status']}"
        )

        # ----------------------------------------------------
        # UPDATE WORKFLOW STATE
        # ----------------------------------------------------

        print(
            "\n[INGESTION] Passing control to DATASET_AGENT"
        )

        return {

            "source_type": result["source_type"],

            "source_name": result["source_name"],

            "file_path": result.get("file_path"),

            "file_format": result.get("file_format"),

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

        print(
            f"\n[INGESTION ERROR] {str(error)}"
        )

        return {

            "ingestion_status": "FAILED",

            "current_agent": "INGESTION_AGENT",

            "next_agent": "",

            "workflow_status": "FAILED",

            "errors": errors

        }
