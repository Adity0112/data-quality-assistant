
"""
NEXUS AI - Main Workflow

Databricks:
    Catalog: aditya
    Schema: newfile

Workflow:
    TABLE DISCOVERY
        -> ANALYST TABLE SELECTION
        -> INGESTION
        -> DATASET IDENTIFICATION
        -> DATASET REGISTRATION (if approved)
        -> APPROVED BASELINE SELECTION
        -> SNAPSHOT
        -> SCHEMA MAPPING
        -> QUALITY
        -> COMPARISON
        -> IMPACT
        -> REPORT
        -> TERMINAL LLM CHAT

Issue insertion is not performed automatically.
"""

from pprint import pprint
from datetime import datetime
import traceback


# ============================================================
# 1. AGENT IMPORTS
# ============================================================

from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
from agent.comparison_agent import comparison_agent
from agent.impact_agent import impact_agent
from agent.report_agent import report_agent


# ============================================================
# 2. PIPELINE IMPORTS
# ============================================================

from pipeline.ingestion import get_available_tables

from pipeline.snapshot_manager import (
    save_bronze_snapshot,
    get_bronze_history,
)

from pipeline.schema_check import get_snapshot_schema


# ============================================================
# 3. DATABRICKS CONFIGURATION
# ============================================================

CATALOG = "aditya"
SCHEMA = "newfile"

BATCH_SIZE = 5000
MAX_ROWS = None


# ============================================================
# 4. PRINT SECTION
# ============================================================

def print_section(title):

    print("\n")
    print("=" * 75)
    print(title)
    print("=" * 75)


# ============================================================
# 5. DISCOVER AND SELECT TABLE
# ============================================================

def select_databricks_table():

    print_section("DISCOVERING DATABRICKS TABLES")

    print(f"Catalog: {CATALOG}")
    print(f"Schema : {SCHEMA}")

    tables = get_available_tables(
        catalog=CATALOG,
        schema=SCHEMA
    )

    if not tables:

        raise RuntimeError(
            f"No tables found in {CATALOG}.{SCHEMA}."
        )

    print("\nAvailable tables:\n")

    for index, table in enumerate(tables, start=1):

        print(
            f"{index}. {table['table_name']}"
        )

    print("\nSelect the table you want NEXUS AI to process.")

    while True:

        choice = input(
            "\nEnter table number or table name: "
        ).strip()

        if not choice:

            print("Please enter a valid selection.")
            continue

        # Analyst selected a number.

        if choice.isdigit():

            selected_index = int(choice)

            if 1 <= selected_index <= len(tables):

                selected_table = tables[selected_index - 1]
                break

            print("Invalid table number. Try again.")
            continue

        # Analyst entered a table name.

        selected_table = next(
            (
                table for table in tables
                if table["table_name"].lower() == choice.lower()
            ),
            None
        )

        if selected_table:

            break

        print("Table not found. Please select from the list.")

    table_name = selected_table["table_name"]

    print_section("TABLE SELECTED")

    print("Catalog:", CATALOG)
    print("Schema:", SCHEMA)
    print("Table:", table_name)

    print(
        "Full table name:",
        f"{CATALOG}.{SCHEMA}.{table_name}"
    )

    return table_name


# ============================================================
# 6. MERGE AGENT RESULT
# ============================================================

def merge_agent_result(state, result, agent_name):

    if result is None:

        raise RuntimeError(
            f"{agent_name} returned None."
        )

    if not isinstance(result, dict):

        raise TypeError(
            f"{agent_name} must return a dictionary."
        )

    state.update(result)

    print(f"\n{agent_name} completed.")

    print(
        "Workflow status:",
        state.get("workflow_status")
    )

    print(
        "Next agent:",
        state.get("next_agent")
    )

    return state


# ============================================================
# 7. CHECK WORKFLOW PAUSE
# ============================================================

def should_pause(state):

    status = str(
        state.get("workflow_status", "")
    ).upper()

    approval_status = str(
        state.get("approval_status", "")
    ).upper()

    return (
        status in ["WAITING_FOR_APPROVAL", "FAILED"]
        or (
            state.get("approval_required") is True
            and approval_status == "PENDING"
        )
    )


# ============================================================
# 8. RUN AGENT
# ============================================================

def run_agent(agent_function, agent_name, state):

    print_section(f"RUNNING {agent_name}")

    try:

        result = agent_function(state)

        state = merge_agent_result(
            state,
            result,
            agent_name
        )

        if should_pause(state):

            print_section("WORKFLOW PAUSED")

            print(
                "Current agent:",
                state.get("current_agent")
            )

            print(
                "Approval type:",
                state.get("approval_type")
            )

            print(
                "Approval status:",
                state.get("approval_status")
            )

        return state

    except Exception as error:

        state["workflow_status"] = "FAILED"
        state["current_agent"] = agent_name
        state["next_agent"] = "SUPERVISOR"

        state.setdefault("errors", []).append({
            "agent": agent_name,
            "error": str(error),
            "timestamp": datetime.now().isoformat()
        })

        print(f"\nERROR IN {agent_name}:")
        print(error)

        traceback.print_exc()

        return state


# ============================================================
# 9. INITIAL WORKFLOW STATE
# ============================================================

def create_initial_state(source_table):

    full_table_name = (
        f"{CATALOG}.{SCHEMA}.{source_table}"
    )

    return {

        # Source
        "source_type": "DATABRICKS_TABLE",

        "source_name": source_table,
        "source_table": source_table,
        "table_name": source_table,

        "catalog": CATALOG,
        "schema_name": SCHEMA,

        "full_table_name": full_table_name,

        # Ingestion
        "batch_size": BATCH_SIZE,
        "max_rows": MAX_ROWS,
        "incoming_data": None,
        "standardized_data": None,
        "incoming_schema": [],

        # Dataset identification
        "dataset_id": None,
        "dataset_name": None,
        "dataset_description": None,
        "dataset_identification_status": None,
        "dataset_candidates": [],
        "is_new_dataset": False,

        # Approval selection
        "selected_option": None,
        "approval_requests": [],

        # Schema mapping
        "previous_approved_schema": [],
        "mapping_result": {},
        "mapping_decisions": [],
        "mapping_approval_required": False,
        "normalization_result": {},

        # Snapshots
        "current_snapshot_id": None,
        "previous_snapshot_id": None,
        "previous_approved_snapshot_id": None,

        # Quality
        "quality_results": {},

        # Comparison
        "comparison_result": {},
        "approved_business_key": None,

        # Impact
        "impact_result": {},
        "report_dependencies": {},

        # Report
        "report_result": {},
        "findings": [],

        # Approval
        "approval_required": False,
        "approval_status": "NOT_REQUIRED",
        "approval_type": None,
        "approval_decision": None,
        "approval_message": "",

        # Workflow
        "current_agent": "SUPERVISOR",
        "next_agent": "INGESTION_AGENT",
        "workflow_status": "STARTED",

        # Errors
        "errors": []
    }


# ============================================================
# 10. HANDLE DATASET IDENTIFICATION APPROVAL
# ============================================================

def handle_dataset_registration_approval(state):

    if (
        state.get("workflow_status") != "WAITING_FOR_APPROVAL"
        or state.get("approval_type") != "DATASET_IDENTIFICATION"
    ):

        return state

    source_table = state.get("table_name")

    full_table_name = (
        f"{CATALOG}.{SCHEMA}.{source_table}"
    )

    print_section("DATASET IDENTIFICATION APPROVAL")

    print("Source table:", full_table_name)

    print(
        "\nThis table has not been identified as an"
    )

    print(
        "existing registered dataset."
    )

    candidates = state.get("dataset_candidates", [])

    if candidates:

        print("\nExisting registered datasets:")

        for candidate in candidates:

            if hasattr(candidate, "dataset_name"):

                print(
                    f"- {candidate.dataset_name} "
                    f"({candidate.dataset_id})"
                )

            elif isinstance(candidate, dict):

                print(
                    f"- {candidate.get('dataset_name')} "
                    f"({candidate.get('dataset_id')})"
                )

    print("\nAvailable actions:")

    print("1. Register as a NEW independent dataset")
    print("2. Reject registration")

    choice = input(
        "\nEnter your choice (1/2): "
    ).strip()

    if choice != "1":

        state["approval_required"] = False
        state["approval_status"] = "REJECTED"
        state["approval_decision"] = "REJECTED"
        state["workflow_status"] = "FAILED"
        state["current_agent"] = "HUMAN_REVIEW"
        state["next_agent"] = ""

        print("\nDataset registration rejected.")

        return state

    default_name = source_table.replace(
        "_", " "
    ).title()

    dataset_name = input(
        f"\nEnter dataset name [{default_name}]: "
    ).strip()

    if not dataset_name:

        dataset_name = default_name

    description = input(
        "Enter dataset description (optional): "
    ).strip()

    if not description:

        description = (
            f"Independent dataset registered from "
            f"{full_table_name}"
        )

    # Explicit analyst approval.

    state["approval_required"] = False
    state["approval_status"] = "APPROVED"
    state["approval_decision"] = "APPROVED"
    state["approval_type"] = "DATASET_IDENTIFICATION"

    state["selected_option"] = "REGISTER_NEW_DATASET"
    state["is_new_dataset"] = True

    state["dataset_name"] = dataset_name
    state["dataset_description"] = description

    state["workflow_status"] = "IN_PROGRESS"
    state["current_agent"] = "HUMAN_REVIEW"
    state["next_agent"] = "DATASET_AGENT"

    print_section("DATASET REGISTRATION APPROVED")

    print("Dataset name:", dataset_name)
    print("Source:", full_table_name)

    return state


# ============================================================
# 11. GET LATEST APPROVED PREVIOUS SNAPSHOT
# ============================================================

def get_previous_snapshot(source_table, dataset_id):

    if not source_table or not dataset_id:

        raise ValueError(
            "Both source_table and dataset_id are required "
            "to retrieve snapshot history."
        )

    history = get_bronze_history(
        source_table=source_table,
        dataset_id=dataset_id
    )

    if not history:

        return None

    # Only snapshots already approved in Databricks
    # can be used as comparison baselines.

    approved_snapshots = [

        snapshot

        for snapshot in history

        if str(
            snapshot.get("approval_status", "")
        ).upper() == "APPROVED"

    ]

    if not approved_snapshots:

        return None

    # History is sorted newest first.
    # Select the latest approved snapshot.

    return approved_snapshots[0].get("snapshot_id")


# ============================================================
# 12. CREATE CURRENT SNAPSHOT
# ============================================================

def create_current_snapshot(state):

    print_section("CREATING BRONZE SNAPSHOT")

    source_table = state.get("table_name")
    dataset_id = state.get("dataset_id")

    if not source_table:

        raise RuntimeError(
            "Cannot create snapshot: source table is missing."
        )

    if not dataset_id:

        raise RuntimeError(
            "Cannot create snapshot: verified dataset_id is missing."
        )

    print("Source table:", source_table)
    print("Verified dataset ID:", dataset_id)

    result = save_bronze_snapshot(
        source_table=source_table,
        dataset_id=dataset_id
    )

    if isinstance(result, dict):

        snapshot_id = (
            result.get("snapshot_id")
            or result.get("SNAPSHOT_ID")
        )

        returned_dataset_id = result.get("dataset_id")

        if (
            returned_dataset_id
            and returned_dataset_id != dataset_id
        ):

            raise RuntimeError(
                "DATASET IDENTITY MISMATCH: "
                "Snapshot manager returned a different dataset ID."
            )

    else:

        snapshot_id = result

    if not snapshot_id:

        raise RuntimeError(
            "Snapshot creation did not return a snapshot ID."
        )

    state["current_snapshot_id"] = snapshot_id

    print(
        "Source table:",
        f"{CATALOG}.{SCHEMA}.{source_table}"
    )

    print("Dataset ID:", dataset_id)
    print("Current snapshot ID:", snapshot_id)

    return state


# ============================================================
# 13. LOAD PREVIOUS APPROVED SCHEMA
# ============================================================

def load_previous_schema(state):

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    if not previous_snapshot_id:

        state["previous_approved_schema"] = []

        return state

    schema = get_snapshot_schema(
        previous_snapshot_id
    )

    state["previous_approved_schema"] = schema or []

    print("\nPrevious approved schema loaded.")

    print("Columns:", len(schema or []))

    return state


# ============================================================
# 14. HANDLE PREVIOUS SNAPSHOT APPROVAL
# ============================================================

def handle_previous_snapshot_approval(state):

    source_table = state.get("table_name")
    dataset_id = state.get("dataset_id")

    previous_snapshot_id = get_previous_snapshot(
        source_table=source_table,
        dataset_id=dataset_id
    )

    state["previous_snapshot_id"] = previous_snapshot_id

    print(
        "\nLatest approved snapshot:",
        previous_snapshot_id
    )

    # No previously approved snapshot exists.

    if not previous_snapshot_id:

        print("\nNo approved baseline snapshot found.")

        state["previous_approved_snapshot_id"] = None

        state["approval_required"] = True
        state["approval_status"] = "PENDING"
        state["approval_type"] = "FIRST_SNAPSHOT_BASELINE"
        state["workflow_status"] = "WAITING_FOR_APPROVAL"
        state["current_agent"] = "HUMAN_REVIEW"
        state["next_agent"] = ""

        print(
            "\nWorkflow paused. Analyst approval is required "
            "before continuing without a previous baseline."
        )

        return state

    # Already-approved snapshot is selected automatically.

    state["previous_approved_snapshot_id"] = previous_snapshot_id

    state["approval_required"] = False
    state["approval_status"] = "APPROVED"
    state["approval_type"] = None
    state["approval_decision"] = "APPROVED"

    print("\nApproved baseline selected automatically.")

    print(
        "Baseline snapshot ID:",
        previous_snapshot_id
    )

    return state


# ============================================================
# 15. DISPLAY FINAL RESULT
# ============================================================

def display_final_result(state):

    print_section("NEXUS AI WORKFLOW SUMMARY")

    print("\nSource table:")
    print(state.get("full_table_name"))

    print("\nDataset ID:")
    print(state.get("dataset_id"))

    print("\nDataset name:")
    print(state.get("dataset_name"))

    print("\nCurrent snapshot ID:")
    print(state.get("current_snapshot_id"))

    print("\nPrevious snapshot ID:")
    print(state.get("previous_snapshot_id"))

    print("\nPrevious approved snapshot ID:")
    print(state.get("previous_approved_snapshot_id"))

    print("\nWorkflow status:")
    print(state.get("workflow_status"))

    print("\nCurrent agent:")
    print(state.get("current_agent"))

    print("\nNext agent:")
    print(state.get("next_agent"))

    print("\nApproval required:")
    print(state.get("approval_required"))

    print("\nApproval type:")
    print(state.get("approval_type"))

    print("\nApproval status:")
    print(state.get("approval_status"))

    print("\nQuality results:")
    pprint(state.get("quality_results", {}))

    print("\nComparison result:")
    pprint(state.get("comparison_result", {}))

    print("\nImpact result:")
    pprint(state.get("impact_result", {}))

    print("\nReport result:")
    pprint(state.get("report_result", {}))

    print("\nFindings:")
    pprint(state.get("findings", []))

    print("\nErrors:")
    pprint(state.get("errors", []))

    print_section("WORKFLOW EXECUTION FINISHED")


# ============================================================
# 16. MAIN WORKFLOW
# ============================================================

def main():

    print_section("NEXUS AI - DATA QUALITY ASSISTANT")

    print("Databricks Catalog:", CATALOG)
    print("Databricks Schema :", SCHEMA)

    state = None

    try:

        # STEP 1: DISCOVER TABLES AND ASK ANALYST

        source_table = select_databricks_table()

        full_table_name = (
            f"{CATALOG}.{SCHEMA}.{source_table}"
        )

        # STEP 2: CREATE INITIAL STATE

        state = create_initial_state(source_table)

        print("\nSelected source:", full_table_name)

        # STEP 3: INGESTION AGENT

        state = run_agent(
            ingestion_agent,
            "INGESTION_AGENT",
            state
        )

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 4: DATASET IDENTIFICATION AGENT

        state = run_agent(
            dataset_agent,
            "DATASET_AGENT",
            state
        )

        # STEP 5: DATASET REGISTRATION APPROVAL

        if (
            state.get("workflow_status") == "WAITING_FOR_APPROVAL"
            and state.get("approval_type") == "DATASET_IDENTIFICATION"
        ):

            state = handle_dataset_registration_approval(state)

            if state.get("approval_status") != "APPROVED":

                display_final_result(state)

                return state

            # Register the approved new dataset.

            state = run_agent(
                dataset_agent,
                "DATASET_AGENT",
                state
            )

        if should_pause(state):

            display_final_result(state)

            return state

        if not state.get("dataset_id"):

            raise RuntimeError(
                "Dataset identification completed without a dataset ID."
            )

        print_section(
            "DATASET REGISTRATION / IDENTIFICATION RESULT"
        )

        print("Dataset ID:", state.get("dataset_id"))
        print("Dataset name:", state.get("dataset_name"))

        print(
            "Identification status:",
            state.get("dataset_identification_status")
        )

        # STEP 6: SELECT PREVIOUS APPROVED SNAPSHOT

        state = handle_previous_snapshot_approval(state)

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 7: CREATE CURRENT SNAPSHOT

        state = create_current_snapshot(state)

        # STEP 8: SCHEMA MAPPING AGENT

        state = load_previous_schema(state)

        state = run_agent(
            schema_mapping_agent,
            "SCHEMA_MAPPING_AGENT",
            state
        )

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 9: QUALITY AGENT

        state = run_agent(
            quality_agent,
            "QUALITY_AGENT",
            state
        )

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 10: COMPARISON AGENT

        state = run_agent(
            comparison_agent,
            "COMPARISON_AGENT",
            state
        )

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 11: IMPACT AGENT

        state = run_agent(
            impact_agent,
            "IMPACT_AGENT",
            state
        )

        if should_pause(state):

            display_final_result(state)

            return state

        # STEP 12: REPORT AGENT

        state = run_agent(
            report_agent,
            "REPORT_AGENT",
            state
        )

        display_final_result(state)

        return state

    except Exception as error:

        if state is None:

            state = create_initial_state("")

        state["workflow_status"] = "FAILED"

        state.setdefault("errors", []).append({
            "agent": state.get("current_agent"),
            "error": str(error),
            "timestamp": datetime.now().isoformat()
        })

        print_section("MAIN WORKFLOW ERROR")

        print(error)

        traceback.print_exc()

        display_final_result(state)

        return state


# ============================================================
# 17. APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    final_state = main()

    if isinstance(final_state, dict):

        print_section("STARTING NEXUS AI ANALYST CHAT")

        try:

            from agent.chat_agent import run_terminal_chat

            run_terminal_chat(final_state)

        except Exception as error:

            print(
                "\nCould not start NEXUS AI analyst chat."
            )

            print("Error:", error)

            traceback.print_exc()
