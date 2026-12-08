
"""
NEXUS AI - Main Workflow

Databricks location:
    Catalog: aditya
    Schema:  newfile

Workflow:
    INGESTION
        -> DATASET IDENTIFICATION
        -> SNAPSHOT
        -> SCHEMA MAPPING
        -> QUALITY
        -> COMPARISON
        -> IMPACT
        -> REPORT

Important:
    - SOURCE_TABLE is configurable.
    - Catalog and schema remain fixed.
    - Workflow pauses when analyst approval is required.
    - Issue insertion is not performed automatically.
"""

from pprint import pprint
from datetime import datetime
import inspect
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

from pipeline.snapshot_manager import (
    save_bronze_snapshot,
    get_bronze_history,
    get_snapshot_info,
)

from pipeline.schema_check import get_snapshot_schema


# ============================================================
# 3. DATABRICKS SOURCE CONFIGURATION
# ============================================================

CATALOG = "aditya"
SCHEMA = "newfile"

# Change only this value when processing another table.
SOURCE_TABLE = "gold_ticket_summary"

# Fully qualified Databricks table name.
FULL_SOURCE_TABLE = f"{CATALOG}.{SCHEMA}.{SOURCE_TABLE}"

BATCH_SIZE = 5000
MAX_ROWS = None


# ============================================================
# 4. HELPER: PRINT SECTION
# ============================================================

def print_section(title):

    print("\n")
    print("=" * 75)
    print(title)
    print("=" * 75)


# ============================================================
# 5. HELPER: MERGE AGENT RESULT
# ============================================================

def merge_agent_result(state, result, agent_name):

    if result is None:
        raise RuntimeError(
            f"{agent_name} returned None."
        )

    if not isinstance(result, dict):
        raise TypeError(
            f"{agent_name} must return a dictionary. "
            f"Received: {type(result)}"
        )

    state.update(result)

    print(f"\n{agent_name} completed.")
    print("Workflow status:", state.get("workflow_status"))
    print("Next agent:", state.get("next_agent"))

    return state


# ============================================================
# 6. HELPER: CHECK WHETHER WORKFLOW MUST PAUSE
# ============================================================

def should_pause(state):

    status = str(
        state.get("workflow_status", "")
    ).upper()

    approval_status = str(
        state.get("approval_status", "")
    ).upper()

    return (
        status in {"WAITING_FOR_APPROVAL", "FAILED"}
        or (
            state.get("approval_required") is True
            and approval_status == "PENDING"
        )
    )


# ============================================================
# 7. HELPER: RUN ONE AGENT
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
            print("Current agent:", state.get("current_agent"))
            print("Approval type:", state.get("approval_type"))
            print("Approval status:", state.get("approval_status"))
            return state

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

        print(f"\nERROR in {agent_name}:")
        print(error)
        traceback.print_exc()

        return state


# ============================================================
# 8. INITIAL WORKFLOW STATE
# ============================================================

def create_initial_state():

    return {

        # Source details
        "source_type": "DATABRICKS_TABLE",
        "source_name": FULL_SOURCE_TABLE,
        "source_table": FULL_SOURCE_TABLE,
        "table_name": SOURCE_TABLE,
        "catalog": CATALOG,
        "schema_name": SCHEMA,

        # Ingestion
        "batch_size": BATCH_SIZE,
        "max_rows": MAX_ROWS,
        "incoming_data": None,
        "standardized_data": None,
        "incoming_schema": [],

        # Dataset identification
        "dataset_id": None,
        "dataset_name": None,
        "dataset_identification_status": None,
        "dataset_candidates": [],
        "is_new_dataset": False,

        # Schema mapping
        "previous_approved_schema": [],
        "mapping_result": {},
        "mapping_decisions": [],
        "mapping_approval_required": False,
        "normalization_result": {},

        # Snapshot information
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

        # Workflow
        "current_agent": "SUPERVISOR",
        "next_agent": "INGESTION_AGENT",
        "workflow_status": "STARTED",

        # Error tracking
        "errors": []
    }


# ============================================================
# 9. GET PREVIOUS SNAPSHOT
# ============================================================

def get_previous_snapshot(source_table):

    try:

        history = get_bronze_history(source_table)

        if not history:
            return None

        # Snapshot history is expected newest first.
        # The latest existing snapshot is a candidate baseline.
        # It is NOT automatically treated as approved.

        if isinstance(history, dict):
            history = history.get("snapshots", [])

        if len(history) == 0:
            return None

        first_snapshot = history[0]

        if isinstance(first_snapshot, dict):
            return (
                first_snapshot.get("snapshot_id")
                or first_snapshot.get("SNAPSHOT_ID")
            )

        return None

    except Exception as error:

        print("Could not retrieve previous snapshot:", error)
        return None


# ============================================================
# 10. CREATE CURRENT SNAPSHOT
# ============================================================

def create_current_snapshot(state):

    print_section("CREATING BRONZE SNAPSHOT")

    result = save_bronze_snapshot(
        FULL_SOURCE_TABLE
    )

    if isinstance(result, dict):

        snapshot_id = (
            result.get("snapshot_id")
            or result.get("SNAPSHOT_ID")
        )

    else:
        snapshot_id = result

    if not snapshot_id:
        raise RuntimeError(
            "Snapshot creation did not return a snapshot ID."
        )

    state["current_snapshot_id"] = snapshot_id

    print("Source table:", FULL_SOURCE_TABLE)
    print("Current snapshot ID:", snapshot_id)

    return state


# ============================================================
# 11. LOAD PREVIOUS APPROVED SCHEMA
# ============================================================

def load_previous_schema(state):

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    if not previous_snapshot_id:
        state["previous_approved_schema"] = []
        return state

    try:

        schema = get_snapshot_schema(
            previous_snapshot_id
        )

        state["previous_approved_schema"] = schema or []

        print("\nPrevious approved schema loaded.")
        print("Number of schema columns:", len(schema or []))

    except Exception as error:

        print("Could not load previous approved schema:", error)
        state["previous_approved_schema"] = []

    return state


# ============================================================
# 12. DISPLAY WORKFLOW SUMMARY
# ============================================================

def display_final_result(state):

    print_section("NEXUS AI WORKFLOW SUMMARY")

    print("\nSource table:")
    print(FULL_SOURCE_TABLE)

    print("\nDataset ID:")
    print(state.get("dataset_id"))

    print("\nDataset name:")
    print(state.get("dataset_name"))

    print("\nCurrent snapshot ID:")
    print(state.get("current_snapshot_id"))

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

    print("\nFindings:")
    pprint(state.get("findings", []))

    print("\nErrors:")
    pprint(state.get("errors", []))

    print_section("WORKFLOW EXECUTION FINISHED")


# ============================================================
# 13. MAIN WORKFLOW
# ============================================================

def main():

    print_section("NEXUS AI - DATA QUALITY ASSISTANT")

    print("Databricks Catalog :", CATALOG)
    print("Databricks Schema  :", SCHEMA)
    print("Source Table       :", SOURCE_TABLE)
    print("Full Table Name    :", FULL_SOURCE_TABLE)

    state = create_initial_state()

    try:

        # ----------------------------------------------------
        # STEP 1: INGESTION AGENT
        # ----------------------------------------------------

        state = run_agent(
            ingestion_agent,
            "INGESTION_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 2: DATASET IDENTIFICATION AGENT
        # ----------------------------------------------------

        state = run_agent(
            dataset_agent,
            "DATASET_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 3: FIND PREVIOUS SNAPSHOT CANDIDATE
        # ----------------------------------------------------

        print_section("CHECKING SNAPSHOT HISTORY")

        previous_snapshot_id = get_previous_snapshot(
            FULL_SOURCE_TABLE
        )

        state["previous_snapshot_id"] = previous_snapshot_id

        print("Previous snapshot candidate:", previous_snapshot_id)

        # Do not silently assume the candidate is approved.
        # The existing history table does not necessarily
        # contain approval metadata.

        if previous_snapshot_id:

            print(
                "\nA previous snapshot exists, but its approval "
                "must be confirmed before comparison."
            )

            approval = input(
                "Is this previous snapshot an approved baseline? (yes/no): "
            ).strip().lower()

            if approval == "yes":

                state["previous_approved_snapshot_id"] = (
                    previous_snapshot_id
                )

                state["approval_status"] = "APPROVED"

            else:

                state["previous_approved_snapshot_id"] = None

                state["approval_required"] = True
                state["approval_status"] = "PENDING"
                state["approval_type"] = "FIRST_SNAPSHOT_BASELINE"
                state["workflow_status"] = "WAITING_FOR_APPROVAL"
                state["current_agent"] = "HUMAN_REVIEW"
                state["next_agent"] = ""

                print(
                    "\nNo approved baseline selected. "
                    "Workflow paused."
                )

                display_final_result(state)
                return state

        # ----------------------------------------------------
        # STEP 4: CREATE CURRENT SNAPSHOT
        # ----------------------------------------------------

        state = create_current_snapshot(state)

        # ----------------------------------------------------
        # STEP 5: SCHEMA MAPPING AGENT
        # ----------------------------------------------------

        state = load_previous_schema(state)

        state = run_agent(
            schema_mapping_agent,
            "SCHEMA_MAPPING_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 6: QUALITY AGENT
        # ----------------------------------------------------

        state = run_agent(
            quality_agent,
            "QUALITY_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 7: COMPARISON AGENT
        # ----------------------------------------------------

        state = run_agent(
            comparison_agent,
            "COMPARISON_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 8: IMPACT AGENT
        # ----------------------------------------------------

        state = run_agent(
            impact_agent,
            "IMPACT_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 9: REPORT AGENT
        # ----------------------------------------------------

        state = run_agent(
            report_agent,
            "REPORT_AGENT",
            state
        )

        display_final_result(state)

        return state

    except Exception as error:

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
# 14. APPLICATION ENTRY POINT
# ============================================================

if __name__ == "__main__":

    final_state = main()
