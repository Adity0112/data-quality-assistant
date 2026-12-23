
import pandas as pd

from pipeline.universal_reader import read_dataset
from pipeline.ingestion import get_dataset_info
from pipeline.dataset_registry import get_dataset_by_source

from agent.state import WorkflowState


# ============================================================
# 1. GENERATE SCHEMA FROM FILE DATAFRAME
# ============================================================

def generate_schema(df):

    schema = []

    for column in df.columns:

        sample_values = (
            df[column]
            .dropna()
            .head(5)
            .tolist()
        )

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
# 2. MAKE VALUES SERIALIZABLE
# ============================================================

def make_serializable(value):

    if value is None:
        return None

    if isinstance(value, dict):
        return {
            str(key): make_serializable(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            make_serializable(item)
            for item in value
        ]

    if hasattr(value, "isoformat"):
        return value.isoformat()

    if hasattr(value, "item"):
        return make_serializable(value.item())

    if isinstance(value, (str, int, float, bool)):
        return value

    return str(value)


# ============================================================
# 3. INGEST LOCAL FILE
# ============================================================

def ingest_file(file_path):

    result = read_dataset(file_path)

    df = result["data"]

    return {
        "data": df,
        "data_ref": None,
        "preview_records": [],
        "source_type": "FILE_UPLOAD",
        "source_name": result["file_name"],
        "file_path": file_path,
        "total_rows": result["total_rows"],
        "total_columns": result["total_columns"],
        "schema": generate_schema(df),
        "file_format": result["file_format"],
        "profile_result": {},
        "dataset_id": None,
        "status": "SUCCESS"
    }


# ============================================================
# 4. INGEST DATABRICKS TABLE
# ============================================================

def ingest_databricks_table(
    table_name,
    catalog=None,
    schema=None,
    preview_limit=5
):

    if not table_name:
        raise ValueError(
            "Databricks table name was not provided."
        )

    if (
        not isinstance(preview_limit, int)
        or isinstance(preview_limit, bool)
        or not 1 <= preview_limit <= 100
    ):
        raise ValueError(
            "preview_limit must be between 1 and 100."
        )

    print(
        "[INGESTION] Retrieving Databricks metadata..."
    )

    profile = get_dataset_info(
        table_name=table_name,
        catalog=catalog,
        schema=schema
    )

    # --------------------------------------------------------
    # SOURCE IDENTITY
    # --------------------------------------------------------

    source_name = table_name

    full_table_name = profile["table_name"]

    # --------------------------------------------------------
    # LOOK UP EXISTING DATASET REGISTRATION
    # --------------------------------------------------------

    print(
        "[INGESTION] Looking up dataset registration..."
    )

    registered_dataset = get_dataset_by_source(
        source_type="DATABRICKS_TABLE",
        source_name=source_name
    )

    dataset_id = None

    if registered_dataset:

        dataset_id = registered_dataset["dataset_id"]

        print(
            f"[INGESTION] Existing dataset found: {dataset_id}"
        )

    else:

        print(
            "[INGESTION] Dataset is not registered yet."
        )

        print(
            "[INGESTION] Dataset Agent will handle registration."
        )

    # --------------------------------------------------------
    # TABLE METADATA
    # --------------------------------------------------------

    total_rows = profile["total_rows"]

    table_schema = profile["columns"]

    preview_records = [
        make_serializable(record)
        for record in profile.get("sample_records", [])
    ]

    # --------------------------------------------------------
    # BUILD SCHEMA METADATA
    # --------------------------------------------------------

    schema_metadata = []

    for column in table_schema:

        column_name = column["column_name"]

        sample_values = []

        for record in preview_records:

            value = record.get(column_name)

            if value is not None:
                sample_values.append(value)

            if len(sample_values) == 5:
                break

        schema_metadata.append({
            "column_name": column_name,
            "data_type": column["data_type"],
            "nullable": None,
            "sample_values": sample_values
        })

    # --------------------------------------------------------
    # RETURN TABLE REFERENCE
    # --------------------------------------------------------

    return {

        "data": None,

        "data_ref": full_table_name,

        "preview_records": preview_records,

        "source_type": "DATABRICKS_TABLE",

        "source_name": source_name,

        "dataset_id": dataset_id,

        "file_path": None,

        "catalog": catalog,

        "schema_name": schema,

        "table_name": source_name,

        "full_table_name": full_table_name,

        "total_rows": total_rows,

        "total_columns": profile["total_columns"],

        "schema": schema_metadata,

        "file_format": None,

        "profile_result": {
            "table_name": full_table_name,
            "total_rows": total_rows,
            "total_columns": profile["total_columns"],
            "columns": schema_metadata,
            "sample_records": preview_records
        },

        "status": "SUCCESS"
    }


# ============================================================
# 5. MAIN INGESTION AGENT
# ============================================================

def ingestion_agent(state: WorkflowState) -> dict:

    print("\n========================================")
    print("INGESTION AGENT STARTED")
    print("========================================")

    try:

        source_type = state.get("source_type")

        print(
            f"[INGESTION] Source type: {source_type}"
        )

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
                schema=state.get("schema_name"),
                preview_limit=5
            )

        else:

            raise ValueError(
                "Invalid source_type. "
                "Expected FILE_UPLOAD or DATABRICKS_TABLE."
            )

        # ----------------------------------------------------
        # DISPLAY SUMMARY
        # ----------------------------------------------------

        print("\n[INGESTION] INGESTION SUMMARY")

        print(
            f"Source identity: {result['source_name']}"
        )

        print(
            f"Dataset ID: {result.get('dataset_id')}"
        )

        print(
            f"Rows: {result['total_rows']}"
        )

        print(
            f"Columns: {result['total_columns']}"
        )

        print(
            f"Preview rows transferred: "
            f"{len(result['preview_records'])}"
        )

        if source_type == "DATABRICKS_TABLE":

            print(
                f"Physical table: {result['full_table_name']}"
            )

            print(
                "[INGESTION] Complete table remains in Databricks."
            )

        # ----------------------------------------------------
        # UPDATE LANGGRAPH STATE
        # ----------------------------------------------------

        state_update = {

            "source_type": result["source_type"],

            "source_name": result["source_name"],

            "file_path": result.get("file_path"),

            "file_format": result.get("file_format"),

            "catalog": result.get("catalog"),

            "schema_name": result.get("schema_name"),

            "table_name": result.get("table_name"),

            "incoming_data": result["data"],

            "data_ref": result["data_ref"],

            "preview_records": result["preview_records"],

            "incoming_schema": result["schema"],

            "total_rows": result["total_rows"],

            "total_columns": result["total_columns"],

            "profile_result": result["profile_result"],

            "ingestion_status": "SUCCESS",

            "current_agent": "INGESTION_AGENT",

            "next_agent": "DATASET_AGENT",

            "workflow_status": "IN_PROGRESS",

            "errors": state.get("errors", [])

        }

        # ----------------------------------------------------
        # IMPORTANT FIX:
        # ALWAYS OVERWRITE DATASET ID
        # ----------------------------------------------------

        # If the source is registered, preserve its existing ID.
        # If the source is not registered, explicitly clear the
        # previous dataset ID from the workflow state.

        state_update["dataset_id"] = result.get("dataset_id")

        print(
            "[INGESTION] Dataset ID written to workflow state: "
            f"{state_update['dataset_id']}"
        )

        return state_update

    except Exception as error:

        errors = list(state.get("errors", []))

        errors.append(
            f"Ingestion Agent Error: "
            f"{type(error).__name__}: {str(error)}"
        )

        print("\n[INGESTION ERROR]")
        print(f"Error type: {type(error).__name__}")
        print(f"Error message: {str(error)}")

        return {

            "ingestion_status": "FAILED",

            "current_agent": "INGESTION_AGENT",

            "next_agent": "",

            "workflow_status": "FAILED",

            "errors": errors

        }
