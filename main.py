
import inspect
import json
from pathlib import Path
from datetime import datetime

import pandas as pd


# ============================================================
# AGENT IMPORTS
# ============================================================

from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
from agent.comparison_agent import comparison_agent
from agent.impact_agent import impact_agent
from agent.report_agent import report_agent


# ============================================================
# PIPELINE IMPORTS
# ============================================================

from pipeline.ingestion import get_available_tables

from pipeline.snapshot_manager import (
    save_bronze_snapshot,
    get_bronze_history,
    get_snapshot_info,
    get_snapshot_data,
    approve_snapshot,
)

from pipeline.schema_check import get_snapshot_schema


# ============================================================
# CONFIGURATION
# ============================================================

CATALOG = "aditya"
SCHEMA = "newfile"

APPROVED_BY = "ANALYST"

REPORT_FOLDER = Path("reports")


# ============================================================
# DATASET-SPECIFIC APPROVED BUSINESS KEYS
# ============================================================

# These keys must be explicitly verified and approved.
#
# Do not add a dataset here until its key has been checked
# for uniqueness and null values in both snapshots.
#
# Gold Ticket Summary:
# Previous snapshot: f05c6442-bdc3-401e-8afa-8b666d84adcc
# Current snapshot : 89289b9e-4e5a-4ba3-8c03-2bcfa291d2c0

PREAPPROVED_BUSINESS_KEYS = {

    "c1373893-ee5e-4337-b8b7-7a1e649c1d37": [
        "queue",
        "priority",
        "language",
        "type"
    ]

}


# ============================================================
# PRINT SECTION
# ============================================================

def print_section(title):

    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


# ============================================================
# GET AVAILABLE DATABRICKS TABLES
# ============================================================

def discover_tables():

    print_section("DISCOVERING DATABRICKS TABLES")

    signature = inspect.signature(get_available_tables)

    kwargs = {}

    if "catalog" in signature.parameters:
        kwargs["catalog"] = CATALOG

    if "schema" in signature.parameters:
        kwargs["schema"] = SCHEMA

    if "schema_name" in signature.parameters:
        kwargs["schema_name"] = SCHEMA

    result = get_available_tables(**kwargs)

    if isinstance(result, dict):

        tables = (
            result.get("tables")
            or result.get("data")
            or result.get("result")
            or []
        )

    else:
        tables = result

    if not isinstance(tables, (list, tuple)):
        raise RuntimeError(
            f"Unexpected table discovery response: {result}"
        )

    table_names = []

    for table in tables:

        if isinstance(table, str):
            table_name = table

        elif isinstance(table, dict):
            table_name = (
                table.get("table_name")
                or table.get("name")
            )

        else:
            table_name = None

        if table_name:

            table_name = str(table_name).split(".")[-1]

            if table_name not in table_names:
                table_names.append(table_name)

    if not table_names:
        raise RuntimeError(
            f"No tables found in {CATALOG}.{SCHEMA}"
        )

    print(f"Found {len(table_names)} tables.")

    return table_names


# ============================================================
# ANALYST TABLE SELECTION
# ============================================================

def select_table(table_names):

    print_section("AVAILABLE DATASETS")

    print(f"Catalog: {CATALOG}")
    print(f"Schema: {SCHEMA}\n")

    for index, table_name in enumerate(table_names, start=1):
        print(f"{index}. {table_name}")

    print("\n0. Exit")

    while True:

        choice = input(
            "\nSelect a table number: "
        ).strip()

        if choice == "0":
            return None

        if choice.isdigit():

            index = int(choice)

            if 1 <= index <= len(table_names):

                selected = table_names[index - 1]

                print("\nSelected table:", selected)

                return selected

        print("Invalid selection. Please try again.")


# ============================================================
# FIND PREVIOUS APPROVED SNAPSHOT
# ============================================================

def find_previous_approved_snapshot(
    source_table,
    dataset_id=None
):

    history = get_bronze_history()

    if isinstance(history, dict):
        history = history.get("snapshots", [])

    if not isinstance(history, list):
        return None

    matching_snapshots = []

    for snapshot in history:

        if not isinstance(snapshot, dict):
            continue

        source_name = (
            snapshot.get("source_table")
            or snapshot.get("source_name")
            or ""
        )

        if (
            str(source_name).split(".")[-1].lower()
            != source_table.lower()
        ):
            continue

        snapshot_dataset_id = snapshot.get("dataset_id")

        if (
            dataset_id
            and snapshot_dataset_id
            and str(snapshot_dataset_id) != str(dataset_id)
        ):
            continue

        status = str(
            snapshot.get("approval_status", "")
        ).upper()

        snapshot_id = snapshot.get("snapshot_id")

        if status == "APPROVED" and snapshot_id:
            matching_snapshots.append(snapshot)

    matching_snapshots.sort(
        key=lambda item: str(
            item.get("snapshot_timestamp")
            or item.get("created_at")
            or ""
        ),
        reverse=True,
    )

    if matching_snapshots:
        return matching_snapshots[0]["snapshot_id"]

    return None


# ============================================================
# EXTRACT SNAPSHOT ID
# ============================================================

def extract_snapshot_id(result):

    if isinstance(result, str):
        return result if len(result) > 20 else None

    if isinstance(result, dict):

        if result.get("snapshot_id"):
            return result["snapshot_id"]

        for key in ("snapshot", "metadata", "data", "result"):

            nested = result.get(key)

            if isinstance(nested, dict):

                snapshot_id = extract_snapshot_id(nested)

                if snapshot_id:
                    return snapshot_id

    return None


# ============================================================
# SNAPSHOT CREATION
# ============================================================

def create_snapshot(selected_table, state):

    print_section("CREATING SNAPSHOT")

    signature = inspect.signature(save_bronze_snapshot)

    kwargs = {}

    optional_values = {
        "dataset_id": state.get("dataset_id"),
        "catalog": CATALOG,
        "schema": SCHEMA,
        "schema_name": SCHEMA,
    }

    for parameter_name, value in optional_values.items():

        if (
            parameter_name in signature.parameters
            and value is not None
        ):
            kwargs[parameter_name] = value

    snapshot_result = save_bronze_snapshot(
        selected_table,
        **kwargs
    )

    print("Snapshot response:", snapshot_result)

    snapshot_id = extract_snapshot_id(snapshot_result)

    if not snapshot_id:
        raise RuntimeError(
            "Could not retrieve the newly created snapshot ID."
        )

    print("Current snapshot:", snapshot_id)

    return snapshot_id


# ============================================================
# CONVERT SNAPSHOT DATA TO DATAFRAME
# ============================================================

def snapshot_to_dataframe(snapshot_data):

    if isinstance(snapshot_data, pd.DataFrame):
        return snapshot_data.copy()

    if snapshot_data is None:
        return pd.DataFrame()

    if isinstance(snapshot_data, list):
        return pd.DataFrame(snapshot_data)

    if isinstance(snapshot_data, dict):

        for key in ("records", "data", "rows"):

            nested = snapshot_data.get(key)

            if isinstance(nested, list):
                return pd.DataFrame(nested)

        return pd.DataFrame(snapshot_data)

    raise TypeError(
        "Unsupported snapshot data format: "
        f"{type(snapshot_data).__name__}"
    )


# ============================================================
# VALIDATE BUSINESS KEY
# ============================================================

def validate_business_key(
    key_columns,
    previous_snapshot_id,
    current_snapshot_id
):
    """
    Validate an approved composite business key against
    both snapshots.

    Checks:
    1. Key columns exist in both snapshots.
    2. Key values contain no nulls.
    3. Key combinations are unique in both snapshots.

    Returns:
        (True, message) when validation succeeds.
        (False, message) when validation fails.
    """

    if not key_columns:

        return False, "No business key was configured."

    if isinstance(key_columns, str):
        key_columns = [key_columns]

    if not isinstance(key_columns, list):

        return False, "Business key must be a list of columns."

    key_columns = [
        str(column).strip()
        for column in key_columns
        if str(column).strip()
    ]

    if not key_columns:

        return False, "Business key contains no valid columns."

    if len(key_columns) != len(set(key_columns)):

        return False, "Business key contains duplicate column names."

    print_section("VALIDATING APPROVED BUSINESS KEY")

    print("Business key:", key_columns)

    try:

        previous_data = get_snapshot_data(
            previous_snapshot_id
        )

        current_data = get_snapshot_data(
            current_snapshot_id
        )

        previous_df = snapshot_to_dataframe(
            previous_data
        )

        current_df = snapshot_to_dataframe(
            current_data
        )

        # Remove snapshot metadata columns if present.
        metadata_columns = {
            "row_id",
            "snapshot_id",
            "snapshot_timestamp",
            "source_table",
            "dataset_id"
        }

        previous_df = previous_df.drop(
            columns=[
                column
                for column in metadata_columns
                if column in previous_df.columns
            ],
            errors="ignore"
        )

        current_df = current_df.drop(
            columns=[
                column
                for column in metadata_columns
                if column in current_df.columns
            ],
            errors="ignore"
        )

        # Check key columns exist in both snapshots.
        missing_previous = [
            column
            for column in key_columns
            if column not in previous_df.columns
        ]

        missing_current = [
            column
            for column in key_columns
            if column not in current_df.columns
        ]

        if missing_previous or missing_current:

            return False, (
                "Business key columns are missing. "
                f"Previous: {missing_previous}; "
                f"Current: {missing_current}"
            )

        previous_keys = previous_df[key_columns]
        current_keys = current_df[key_columns]

        # Check nulls.
        previous_nulls = int(
            previous_keys.isna().sum().sum()
        )

        current_nulls = int(
            current_keys.isna().sum().sum()
        )

        if previous_nulls or current_nulls:

            return False, (
                "Business key contains null values. "
                f"Previous: {previous_nulls}; "
                f"Current: {current_nulls}"
            )

        # Check uniqueness of composite key.
        previous_duplicates = int(
            previous_keys.duplicated().sum()
        )

        current_duplicates = int(
            current_keys.duplicated().sum()
        )

        if previous_duplicates or current_duplicates:

            return False, (
                "Business key is not unique. "
                f"Previous duplicates: {previous_duplicates}; "
                f"Current duplicates: {current_duplicates}"
            )

        print("Previous snapshot rows:", len(previous_df))
        print("Current snapshot rows:", len(current_df))

        print(
            "Previous duplicate combinations:",
            previous_duplicates
        )

        print(
            "Current duplicate combinations:",
            current_duplicates
        )

        print(
            "Previous null key values:",
            previous_nulls
        )

        print(
            "Current null key values:",
            current_nulls
        )

        print("Business key validation: PASSED")

        return True, (
            "Business key is valid in both snapshots."
        )

    except Exception as error:

        return False, (
            f"Business key validation failed: {error}"
        )


# ============================================================
# LOAD DATASET-SPECIFIC APPROVED BUSINESS KEY
# ============================================================

def load_approved_business_key(state):

    """
    Load only the business key associated with this dataset ID.

    The key is not inherited by other datasets.
    """

    state["approved_business_key"] = []

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    current_snapshot_id = state.get(
        "current_snapshot_id"
    )

    dataset_id = state.get("dataset_id")

    # No record-level comparison is required for initial baseline.
    if not previous_snapshot_id:

        print(
            "\nNo previous approved snapshot. "
            "Business key validation skipped."
        )

        return

    if not dataset_id:

        print(
            "\nDataset ID missing. "
            "Business key cannot be loaded."
        )

        return

    key_columns = PREAPPROVED_BUSINESS_KEYS.get(
        str(dataset_id)
    )

    if not key_columns:

        print(
            "\nNo preapproved business key configured "
            "for this dataset."
        )

        print(
            "The Comparison Agent will request analyst review "
            "if record-level comparison requires a key."
        )

        return

    print_section("LOADING DATASET BUSINESS KEY")

    print("Dataset ID:", dataset_id)
    print("Configured key:", key_columns)

    is_valid, message = validate_business_key(
        key_columns=key_columns,
        previous_snapshot_id=previous_snapshot_id,
        current_snapshot_id=current_snapshot_id
    )

    if not is_valid:

        print("Business key was not accepted.")
        print("Reason:", message)

        state["approved_business_key"] = []

        return

    state["approved_business_key"] = key_columns

    print("Approved business key loaded successfully.")


# ============================================================
# SNAPSHOT APPROVAL
# ============================================================

def request_snapshot_approval(snapshot_id):

    print_section("SNAPSHOT APPROVAL")

    print("Snapshot ID:", snapshot_id)

    answer = input(
        "\nDo you approve this snapshot? (yes/no): "
    ).strip().lower()

    if answer not in ("yes", "y"):

        print("Snapshot approval declined.")

        return False

    signature = inspect.signature(approve_snapshot)
    parameters = list(signature.parameters.values())

    if not parameters:
        raise RuntimeError(
            "Cannot determine approve_snapshot() arguments."
        )

    first = parameters[0]

    approval_values = {
        "approval_status": "APPROVED",
        "status": "APPROVED",
        "approved_by": APPROVED_BY,
        "reviewed_by": APPROVED_BY,
    }

    kwargs = {}

    remaining = (
        parameters
        if first.kind == inspect.Parameter.KEYWORD_ONLY
        else parameters[1:]
    )

    for parameter in remaining:

        if parameter.name in approval_values:

            kwargs[parameter.name] = approval_values[
                parameter.name
            ]

        elif (
            parameter.default == inspect.Parameter.empty
            and parameter.kind not in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            )
        ):

            raise RuntimeError(
                "Unsupported required approval argument: "
                + parameter.name
            )

    if first.kind == inspect.Parameter.KEYWORD_ONLY:

        result = approve_snapshot(
            **{first.name: snapshot_id},
            **kwargs
        )

    else:

        result = approve_snapshot(
            snapshot_id,
            **kwargs
        )

    print("Approval response:", result)

    info = get_snapshot_info(snapshot_id)

    if not isinstance(info, dict):
        raise RuntimeError(
            "Could not verify snapshot approval."
        )

    status = str(
        info.get("approval_status", "")
    ).upper()

    if status != "APPROVED":

        raise RuntimeError(
            f"Snapshot is not approved. Current status: {status}"
        )

    print("Snapshot approved successfully.")

    return True


# ============================================================
# INITIAL WORKFLOW STATE
# ============================================================

def create_initial_state(selected_table):

    return {

        "source_type": "DATABRICKS_TABLE",
        "source_name": selected_table,
        "table_name": selected_table,

        "catalog": CATALOG,
        "schema_name": SCHEMA,

        # Dataset identification
        "dataset_id": None,
        "dataset_name": None,
        "dataset_description": None,
        "dataset_candidates": [],
        "selected_option": None,
        "is_new_dataset": False,

        # Ingestion
        "incoming_data": None,
        "incoming_schema": [],
        "total_rows": 0,
        "total_columns": 0,
        "ingestion_status": None,

        # Schema mapping
        "previous_approved_schema": None,
        "mapping_result": {},
        "mapping_approval_decisions": [],
        "mapping_review_items": [],

        # Snapshots
        "current_snapshot_id": None,
        "previous_approved_snapshot_id": None,
        "snapshot_status": None,

        # Quality
        "quality_results": {},
        "findings": [],
        "validation_status": None,

        # Comparison
        "approved_business_key": [],
        "comparison_results": {},
        "comparison_status": None,

        # Impact analysis
        "report_dependencies": {},
        "impact_results": {},
        "affected_reports": [],

        # Report
        "report_result": {},
        "report_status": None,
        "report_path": None,

        # Approval
        "approval_required": False,
        "approval_type": None,
        "approval_status": "NOT_REQUIRED",
        "approval_message": "",
        "approval_requests": [],

        # Issue insertion
        "issue_records": [],
        "issue_insertion_approved": False,
        "issue_insertion_status": "NOT_STARTED",
        "issue_insertion_result": None,

        # Workflow control
        "current_agent": None,
        "next_agent": "INGESTION_AGENT",
        "workflow_status": "STARTED",
        "errors": [],
    }


# ============================================================
# RUN AGENT
# ============================================================

def run_agent(agent_name, agent_function, state):

    print_section(f"RUNNING {agent_name}")

    state["current_agent"] = agent_name

    try:

        result = agent_function(state)

        if not isinstance(result, dict):
            raise TypeError(
                f"{agent_name} must return a dictionary."
            )

        state.update(result)

        print("Agent:", agent_name)
        print("Workflow status:", state.get("workflow_status"))
        print("Next agent:", state.get("next_agent"))

        if state.get("errors"):
            print("Errors:", state["errors"])

        status = str(
            state.get("workflow_status", "")
        ).upper()

        if status in ("WAITING_FOR_APPROVAL", "FAILED"):

            print("\nWorkflow paused.")
            print(state.get("approval_message", ""))

            return False

        return True

    except Exception as error:

        message = f"{agent_name} failed: {error}"

        print("\nERROR:", message)

        state.setdefault("errors", []).append(message)
        state["workflow_status"] = "FAILED"

        return False


# ============================================================
# DATASET IDENTIFICATION AND REGISTRATION APPROVAL
# ============================================================

def run_dataset_identification(state):

    print_section("RUNNING DATASET_AGENT")

    state["current_agent"] = "DATASET_AGENT"

    try:

        result = dataset_agent(state)

        if not isinstance(result, dict):
            raise TypeError(
                "DATASET_AGENT must return a dictionary."
            )

        state.update(result)

        status = str(
            state.get("workflow_status", "")
        ).upper()

        print("Dataset Agent status:", status)

        if status == "WAITING_FOR_APPROVAL":

            print_section("NEW DATASET REGISTRATION")

            print(
                "The incoming table was not matched "
                "to an existing registered dataset."
            )

            print("Source table:", state.get("source_name"))
            print("Catalog:", CATALOG)
            print("Schema:", SCHEMA)
            print("Rows:", state.get("total_rows"))
            print("Columns:", state.get("total_columns"))

            print(
                "\nThe system can register this table "
                "as an independent dataset."
            )

            answer = input(
                "\nRegister this as a NEW DATASET? (yes/no): "
            ).strip().lower()

            if answer not in ("yes", "y"):

                state["approval_type"] = "DATASET_IDENTIFICATION"
                state["approval_status"] = "REJECTED"
                state["workflow_status"] = "FAILED"
                state["approval_message"] = (
                    "Analyst declined new dataset registration."
                )

                print("Dataset registration declined.")

                return False

            state.update({

                "approval_type": "DATASET_IDENTIFICATION",
                "approval_status": "APPROVED",

                "selected_option": "REGISTER_NEW_DATASET",
                "is_new_dataset": True,

                "dataset_name": (
                    state.get("dataset_name")
                    or (
                        "Gold Ticket Summary"
                        if state.get("source_name") == "gold_ticket_summary"
                        else state.get("source_name")
                    )
                ),

                "dataset_description": (
                    state.get("dataset_description")
                    or (
                        "Independent gold-level aggregated "
                        "ticket summary dataset stored in Databricks."
                        if state.get("source_name") == "gold_ticket_summary"
                        else (
                            "Independent dataset registered from "
                            f"Databricks table {state.get('source_name')}."
                        )
                    )
                ),

                "approval_message": (
                    "Analyst approved registration as a new dataset."
                ),

                "workflow_status": "IN_PROGRESS",
            })

            print_section("REGISTERING NEW DATASET")

            print("Dataset name:", state.get("dataset_name"))
            print("Source name:", state.get("source_name"))
            print("Approval:", state.get("approval_status"))

            result = dataset_agent(state)

            if not isinstance(result, dict):
                raise TypeError(
                    "DATASET_AGENT must return a dictionary "
                    "after registration approval."
                )

            state.update(result)

        if not state.get("dataset_id"):

            raise RuntimeError(
                "Dataset Agent did not return dataset_id. "
                "Check dataset registration and approval handling."
            )

        final_status = str(
            state.get("workflow_status", "")
        ).upper()

        if final_status in (
            "WAITING_FOR_APPROVAL",
            "FAILED"
        ):

            print("Dataset identification did not complete.")
            print(state.get("approval_message", ""))

            return False

        print_section("DATASET IDENTIFIED SUCCESSFULLY")

        print("Dataset name:", state.get("dataset_name"))
        print("Dataset ID:", state.get("dataset_id"))
        print("Source:", state.get("source_name"))
        print("New dataset:", state.get("is_new_dataset"))

        return True

    except Exception as error:

        message = f"DATASET_AGENT failed: {error}"

        print("\nERROR:", message)

        state.setdefault("errors", []).append(message)
        state["workflow_status"] = "FAILED"

        return False


# ============================================================
# SAVE REPORT
# ============================================================

def save_report(state):

    REPORT_FOLDER.mkdir(
        parents=True,
        exist_ok=True
    )

    timestamp = datetime.now().strftime(
        "%Y%m%d_%H%M%S"
    )

    report_path = (
        REPORT_FOLDER
        / f"data_quality_report_{timestamp}.md"
    )

    result = state.get("report_result", {})

    if isinstance(result, dict):

        content = (
            result.get("markdown_report")
            or result.get("report")
            or result.get("content")
        )

    elif isinstance(result, str):
        content = result

    else:
        content = None

    if not content:

        content = (
            "# Data Quality Workflow Result\n\n"
            "```json\n"
            + json.dumps(state, indent=2, default=str)
            + "\n```"
        )

    report_path.write_text(
        str(content),
        encoding="utf-8"
    )

    print("\nReport saved:", report_path)

    return str(report_path)


# ============================================================
# MAIN WORKFLOW
# ============================================================

def main():

    print_section(
        "NEXUS AI - MULTI-AGENT DATA QUALITY ASSISTANT"
    )

    print("Databricks location:", f"{CATALOG}.{SCHEMA}")

    # --------------------------------------------------------
    # 1. Discover tables
    # --------------------------------------------------------

    tables = discover_tables()

    # --------------------------------------------------------
    # 2. Select incoming table
    # --------------------------------------------------------

    selected_table = select_table(tables)

    if selected_table is None:

        print("\nWorkflow cancelled.")

        return None

    # --------------------------------------------------------
    # 3. Initialize state
    # --------------------------------------------------------

    state = create_initial_state(selected_table)

    # --------------------------------------------------------
    # 4. Ingestion Agent
    # --------------------------------------------------------

    if not run_agent(
        "INGESTION_AGENT",
        ingestion_agent,
        state
    ):

        return state

    state["source_name"] = selected_table
    state["table_name"] = selected_table
    state["catalog"] = CATALOG
    state["schema_name"] = SCHEMA

    # --------------------------------------------------------
    # 5. Dataset Agent
    # --------------------------------------------------------

    if not run_dataset_identification(state):

        return state

    # --------------------------------------------------------
    # 6. Find previous approved snapshot
    # --------------------------------------------------------

    print_section("FINDING PREVIOUS APPROVED SNAPSHOT")

    previous_snapshot_id = (
        find_previous_approved_snapshot(
            selected_table,
            state.get("dataset_id")
        )
    )

    state["previous_approved_snapshot_id"] = (
        previous_snapshot_id
    )

    if previous_snapshot_id:

        print(
            "Previous approved snapshot:",
            previous_snapshot_id
        )

    else:

        print("No previous approved snapshot found.")

        print(
            "This dataset will be treated as an initial baseline."
        )

    # --------------------------------------------------------
    # 7. Create current snapshot
    # --------------------------------------------------------

    current_snapshot_id = create_snapshot(
        selected_table,
        state
    )

    state["current_snapshot_id"] = current_snapshot_id
    state["snapshot_status"] = "PENDING_APPROVAL"

    # --------------------------------------------------------
    # 8. Load previous approved schema
    # --------------------------------------------------------

    print_section("LOADING PREVIOUS APPROVED SCHEMA")

    if previous_snapshot_id:

        state["previous_approved_schema"] = (
            get_snapshot_schema(previous_snapshot_id)
        )

        print("Previous approved schema loaded.")

    else:

        state["previous_approved_schema"] = (
            get_snapshot_schema(current_snapshot_id)
        )

        print(
            "Initial baseline schema loaded from current snapshot."
        )

    # --------------------------------------------------------
    # 9. Schema Mapping Agent
    # --------------------------------------------------------

    if not run_agent(
        "SCHEMA_MAPPING_AGENT",
        schema_mapping_agent,
        state
    ):

        return state

    # --------------------------------------------------------
    # 10. Quality Agent
    # --------------------------------------------------------

    if not run_agent(
        "QUALITY_AGENT",
        quality_agent,
        state
    ):

        return state

    # --------------------------------------------------------
    # 11. Load and validate approved business key
    # --------------------------------------------------------

    load_approved_business_key(state)

    # --------------------------------------------------------
    # 12. Comparison Agent
    # --------------------------------------------------------

    if not run_agent(
        "COMPARISON_AGENT",
        comparison_agent,
        state
    ):

        return state

    # --------------------------------------------------------
    # 13. Impact Agent
    # --------------------------------------------------------

    if not run_agent(
        "IMPACT_AGENT",
        impact_agent,
        state
    ):

        return state

    # --------------------------------------------------------
    # 14. Report Agent
    # --------------------------------------------------------

    if not run_agent(
        "REPORT_AGENT",
        report_agent,
        state
    ):

        return state

    # --------------------------------------------------------
    # 15. Save report
    # --------------------------------------------------------

    report_path = save_report(state)

    state["report_path"] = report_path
    state["report_status"] = (
        state.get("report_status") or "GENERATED"
    )

    # --------------------------------------------------------
    # 16. Snapshot approval
    # --------------------------------------------------------

    if not request_snapshot_approval(current_snapshot_id):

        state["snapshot_status"] = "PENDING_APPROVAL"
        state["approval_type"] = "SNAPSHOT"
        state["approval_status"] = "REJECTED"
        state["workflow_status"] = "WAITING_FOR_APPROVAL"

        print(
            "\nThe report was generated, but the snapshot "
            "was not approved."
        )

        print("Report:", report_path)

        return state

    state["snapshot_status"] = "APPROVED"
    state["approval_type"] = "SNAPSHOT"
    state["approval_status"] = "APPROVED"

    # --------------------------------------------------------
    # 17. Final workflow status
    # --------------------------------------------------------

    state["workflow_status"] = "COMPLETED"

    print_section("WORKFLOW COMPLETED")

    print("Selected table:", selected_table)
    print("Catalog:", CATALOG)
    print("Schema:", SCHEMA)

    print("Dataset:", state.get("dataset_name"))
    print("Dataset ID:", state.get("dataset_id"))

    print(
        "Current snapshot:",
        state.get("current_snapshot_id")
    )

    print(
        "Previous approved snapshot:",
        state.get("previous_approved_snapshot_id")
    )

    print(
        "Validation status:",
        state.get("validation_status")
    )

    print(
        "Comparison status:",
        state.get("comparison_status")
    )

    print(
        "Approved business key:",
        state.get("approved_business_key")
    )

    print(
        "Affected reports:",
        len(state.get("affected_reports", []))
    )

    print("Snapshot status:", state.get("snapshot_status"))
    print("Report:", report_path)

    print(
        "\nIssue insertion was not performed. "
        "It requires separate explicit approval."
    )

    return state


# ============================================================
# APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        final_state = main()

        if final_state is not None:

            print_section("FINAL STATUS")

            print(
                final_state.get("workflow_status")
            )

    except Exception as error:

        print_section("WORKFLOW ERROR")

        print(error)
