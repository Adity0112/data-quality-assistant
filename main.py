
"""
NEXUS AI - Main Workflow

Databricks:
    Catalog: dragonball
    Schema: vegeta

Workflow:
    SOURCE SELECTION
    -> INGESTION
    -> DATASET IDENTIFICATION
    -> ANALYST APPROVAL
    -> LOCAL FILE STAGING (if applicable)
    -> PREVIOUS APPROVED BASELINE SELECTION
    -> FIRST BASELINE APPROVAL (only if no baseline exists)
    -> SNAPSHOT CREATION
    -> SCHEMA MAPPING
    -> QUALITY
    -> BUSINESS KEY DISCOVERY AND VALIDATION
    -> HUMAN BUSINESS KEY APPROVAL (if required)
    -> BUSINESS KEY REVALIDATION
    -> COMPARISON
    -> IMPACT
    -> REPORT
    -> ISSUE INSERTION
    -> OPTIONAL BASELINE PROMOTION
    -> TERMINAL CHAT
"""

from pathlib import Path
from datetime import datetime
from pprint import pprint
import re
import traceback


# ============================================================
# 1. AGENT IMPORTS
# ============================================================

from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
from agent.business_key_agent import business_key_agent
from agent.comparison_agent import comparison_agent
from agent.impact_agent import impact_agent
from agent.report_agent import report_agent
from agent.issue_agent import issue_agent

from agent.human_review_agent import (
    human_review_agent,
    get_analyst_name,
    get_approval_decision,
)


# ============================================================
# 2. PIPELINE IMPORTS
# ============================================================

from pipeline.ingestion import get_available_tables

from pipeline.file_loader import (
    stage_file_to_databricks
)

from pipeline.format_detector import (
    detect_format,
    get_supported_formats,
)

from pipeline.snapshot_manager import (
    save_bronze_snapshot,
    get_bronze_history,
    approve_snapshot,
)

from pipeline.schema_check import get_snapshot_schema

from config.settings import (
    catalog_name as CATALOG,
    schema_name as SCHEMA,
)


# ============================================================
# 3. CONFIGURATION
# ============================================================

RERUN_AFTER_APPROVAL = {
    "COLUMN_MAPPING": True,
    "SCHEMA_MAPPING": True,
    "BUSINESS_KEY": True,
    "ISSUE_INSERTION": True,
    "INITIAL_SCHEMA_APPROVAL": False,
}

MAX_APPROVAL_ROUNDS = 5


# ============================================================
# 4. GENERAL HELPERS
# ============================================================

def print_section(title):

    print("\n")
    print("=" * 75)
    print(title)
    print("=" * 75)


def should_pause(state):

    status = str(
        state.get("workflow_status", "")
    ).upper()

    approval_status = str(
        state.get("approval_status", "")
    ).upper()

    return (
        status in ("WAITING_FOR_APPROVAL", "FAILED")
        or (
            state.get("approval_required") is True
            and approval_status == "PENDING"
        )
    )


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
    print("Workflow status:", state.get("workflow_status"))
    print("Next agent:", state.get("next_agent"))

    return state


# ============================================================
# 5. SOURCE SELECTION
# ============================================================

def select_databricks_table():

    print_section("DISCOVERING DATABRICKS TABLES")

    print("Catalog:", CATALOG)
    print("Schema :", SCHEMA)

    tables = get_available_tables(
        catalog=CATALOG,
        schema=SCHEMA
    )

    if not tables:
        raise RuntimeError(
            f"No tables found in {CATALOG}.{SCHEMA}."
        )

    print("\nAvailable tables:")

    for index, table in enumerate(tables, start=1):
        print(f"{index}. {table['table_name']}")

    while True:

        choice = input(
            "\nEnter table number or table name: "
        ).strip()

        if not choice:
            print("Please enter a selection.")
            continue

        if choice.isdigit():

            index = int(choice)

            if 1 <= index <= len(tables):
                selected = tables[index - 1]
                break

            print("Invalid table number.")
            continue

        selected = next(
            (
                table for table in tables
                if table["table_name"].lower() == choice.lower()
            ),
            None
        )

        if selected:
            break

        print("Table not found.")

    table_name = selected["table_name"]

    print_section("TABLE SELECTED")
    print(f"{CATALOG}.{SCHEMA}.{table_name}")

    return table_name


def select_source():

    print_section("SELECT SOURCE")

    print("1. Databricks table")
    print(
        "2. Local file "
        f"({', '.join(get_supported_formats())})"
    )

    while True:

        choice = input("\nEnter 1 or 2: ").strip()

        if choice == "1":

            return (
                "DATABRICKS_TABLE",
                select_databricks_table(),
                None
            )

        if choice == "2":

            file_path = input(
                "Enter full file path: "
            ).strip().strip('"').strip("'")

            try:
                detect_format(file_path)
            except ValueError as error:
                print(error)
                continue

            if not Path(file_path).is_file():
                print("File not found.")
                continue

            return "FILE_UPLOAD", None, file_path

        print("Please enter 1 or 2.")


# ============================================================
# 6. INITIAL WORKFLOW STATE
# ============================================================

def create_initial_state(
    source_table,
    source_type="DATABRICKS_TABLE",
    file_path=None
):

    is_file = source_type == "FILE_UPLOAD"

    full_table_name = (
        None if is_file
        else f"{CATALOG}.{SCHEMA}.{source_table}"
    )

    return {

        # Source
        "source_type": source_type,
        "source_name": (
            Path(file_path).name if is_file
            else source_table
        ),
        "source_table": None if is_file else source_table,
        "table_name": None if is_file else source_table,
        "file_path": file_path if is_file else None,

        "catalog": CATALOG,
        "schema_name": SCHEMA,
        "full_table_name": full_table_name,

        # Ingestion
        "incoming_data": None,
        "standardized_data": None,
        "incoming_schema": [],
        "preview_records": [],

        # Dataset identification
        "dataset_id": None,
        "dataset_name": None,
        "dataset_description": None,
        "dataset_identification_status": None,
        "dataset_candidates": [],
        "is_new_dataset": False,

        # Dataset approval
        "selected_option": None,
        "approval_requests": [],

        # Schema mapping
        "previous_approved_schema": [],
        "mapping_result": {},
        "mapping_decisions": [],
        "mapping_approval_required": False,
        "normalization_result": {},

        # Snapshots and approved baseline
        "current_snapshot_id": None,
        "previous_snapshot_id": None,
        "previous_approved_snapshot_id": None,

        "has_approved_baseline": False,
        "baseline_snapshot": None,
        "baseline_schema": [],

        # Quality
        "quality_results": {},

        # Business key
        "approved_business_key": None,
        "business_key_columns": [],
        "business_key_candidates": [],
        "business_key_candidate_combinations": [],
        "business_key_candidate_validation_results": [],
        "valid_business_key_candidates": [],
        "business_key_status": None,
        "business_key_validation_results": {},

        # Comparison
        "comparison_result": {},

        # Impact and reporting
        "impact_result": {},
        "report_dependencies": {},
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
# 7. AGENT EXECUTION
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


def run_with_approvals(
    agent_function,
    agent_name,
    state,
    max_rounds=MAX_APPROVAL_ROUNDS
):
    """
    Run an agent and handle its supported approval requests.

    After approval, rerun the same agent only when its approval
    type requires additional processing.
    """

    state = run_agent(
        agent_function,
        agent_name,
        state
    )

    for _ in range(max_rounds):

        if state.get("workflow_status") != "WAITING_FOR_APPROVAL":
            return state

        approval_type = state.get("approval_type")

        if approval_type not in RERUN_AFTER_APPROVAL:
            return state

        print_section(f"ANALYST APPROVAL: {approval_type}")

        review_result = human_review_agent(state)

        if not isinstance(review_result, dict):
            raise RuntimeError(
                "Human review agent returned an invalid result."
            )

        state.update(review_result)

        approval_status = str(
            state.get("approval_status", "")
        ).upper()

        workflow_status = str(
            state.get("workflow_status", "")
        ).upper()

        if approval_status != "APPROVED":
            return state

        if workflow_status != "IN_PROGRESS":
            return state

        if not RERUN_AFTER_APPROVAL[approval_type]:
            return state

        state = run_agent(
            agent_function,
            agent_name,
            state
        )

    if state.get("workflow_status") == "WAITING_FOR_APPROVAL":

        state["approval_required"] = True
        state["approval_status"] = "PENDING"
        state["workflow_status"] = "WAITING_FOR_APPROVAL"

        state["approval_message"] = (
            "Maximum approval rounds reached. "
            "Manual review is required."
        )

    return state


# ============================================================
# 8. DATASET IDENTIFICATION APPROVAL
# ============================================================

def handle_dataset_registration_approval(state):
    """
    Analyst chooses whether to assign an existing dataset,
    register a new dataset, or reject the source.
    """

    if (
        state.get("workflow_status") != "WAITING_FOR_APPROVAL"
        or state.get("approval_type") != "DATASET_IDENTIFICATION"
    ):
        return state

    if state.get("source_type") == "FILE_UPLOAD":
        source_label = state.get("source_name")
    else:
        source_label = (
            f"{CATALOG}.{SCHEMA}.{state.get('table_name')}"
        )

    print_section("DATASET IDENTIFICATION APPROVAL")
    print("Source:", source_label)

    candidates = state.get("schema_candidates") or []
    threshold = state.get("similarity_threshold", 0.20)

    if state.get("candidate_search_error"):
        print(
            "\nSchema comparison unavailable:",
            state["candidate_search_error"]
        )

    if candidates:

        print(
            f"\nCandidates with similarity >= {threshold:.0%}:"
        )

        for index, candidate in enumerate(candidates, start=1):

            print(
                f"\n{index}. {candidate['dataset_name']} "
                f"[{candidate['score']:.0%}]"
            )

            print("   Dataset ID:", candidate["dataset_id"])
            print(
                "   Matching columns:",
                candidate.get("matched_columns")
            )

            print(
                "   New columns:",
                candidate.get("incoming_only_columns")
            )

            print(
                "   Missing columns:",
                candidate.get("approved_only_columns")
            )

    else:

        print(
            f"\nNo candidate has similarity >= {threshold:.0%}."
        )

    print("\nAvailable actions:")

    if candidates:
        print(
            f"1-{len(candidates)}. Assign to an existing dataset"
        )

    print("N. Register a new dataset")
    print("R. Reject")

    selected = None

    while True:

        choice = input("\nEnter your choice: ").strip().upper()

        if choice in ("N", "R"):
            break

        if choice.isdigit() and 1 <= int(choice) <= len(candidates):
            selected = candidates[int(choice) - 1]
            break

        print("Invalid choice.")

    if choice == "R":

        state.update({
            "approval_required": False,
            "approval_status": "REJECTED",
            "approval_decision": "REJECTED",
            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW",
            "next_agent": ""
        })

        print("Dataset identification rejected.")

        return state

    analyst_name = get_analyst_name()

    if selected is not None:

        print(
            f"\nAssign source to {selected['dataset_name']}?"
        )

        if not get_approval_decision():

            state.update({
                "approval_required": False,
                "approval_status": "REJECTED",
                "approval_decision": "REJECTED",
                "workflow_status": "FAILED",
                "next_agent": ""
            })

            return state

        state["selected_option"] = "ASSIGN_TO_EXISTING_DATASET"
        state["assigned_dataset_id"] = selected["dataset_id"]
        state["selected_similarity"] = selected["score"]
        state["is_new_dataset"] = False

    else:

        base_name = (
            Path(state.get("source_name", "")).stem
            if state.get("source_type") == "FILE_UPLOAD"
            else state.get("table_name", "")
        )

        default_name = base_name.replace("_", " ").title()

        dataset_name = input(
            f"\nEnter dataset name [{default_name}]: "
        ).strip() or default_name

        description = input(
            "Enter dataset description (optional): "
        ).strip()

        if not description:
            description = (
                f"Independent dataset registered from {source_label}"
            )

        print(f"\nRegister new dataset '{dataset_name}'?")

        if not get_approval_decision():

            state.update({
                "approval_required": False,
                "approval_status": "REJECTED",
                "approval_decision": "REJECTED",
                "workflow_status": "FAILED",
                "next_agent": ""
            })

            return state

        state["selected_option"] = "REGISTER_NEW_DATASET"
        state["is_new_dataset"] = True
        state["dataset_name"] = dataset_name
        state["dataset_description"] = description

    state.update({
        "approved_by": analyst_name,
        "approval_required": False,
        "approval_status": "APPROVED",
        "approval_decision": "APPROVED",
        "approval_type": "DATASET_IDENTIFICATION",
        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW",
        "next_agent": "DATASET_AGENT"
    })

    print_section("DATASET DECISION APPROVED")
    print("Approved by:", analyst_name)
    print("Decision:", state["selected_option"])

    return state


# ============================================================
# 9. LOCAL FILE STAGING
# ============================================================

def stage_local_file(state):
    """
    Load an analyst-approved local file into a new Databricks table.
    """

    file_path = state.get("file_path")

    if not file_path:
        raise ValueError("Local file path is missing.")

    stem = re.sub(
        r"[^A-Za-z0-9_]+",
        "_",
        Path(file_path).stem
    ).strip("_").lower() or "file"

    default_table = (
        f"staged_{stem}_{datetime.now():%Y%m%d%H%M%S}"
    )

    print_section("LOAD FILE INTO DATABRICKS")

    print("File:", file_path)

    table_name = input(
        f"Staging table name [{default_table}]: "
    ).strip() or default_table

    print(
        f"\nThis will create {CATALOG}.{SCHEMA}.{table_name}"
    )

    if not get_approval_decision():

        state["workflow_status"] = "FAILED"
        state["approval_status"] = "REJECTED"
        state["next_agent"] = ""

        state.setdefault("errors", []).append(
            "Analyst declined loading the file into Databricks."
        )

        return state

    result = stage_file_to_databricks(
        file_path=file_path,
        table_name=table_name
    )

    print(
        f"Loaded {result['total_rows']} rows into "
        f"{result['full_table_name']}"
    )

    state.update({
        "original_file_path": file_path,
        "staged_table_name": table_name,
        "source_type": "DATABRICKS_TABLE",
        "source_name": table_name,
        "source_table": table_name,
        "table_name": table_name,
        "full_table_name": f"{CATALOG}.{SCHEMA}.{table_name}",
        "file_path": None,
        "incoming_data": None,
        "standardized_data": None
    })

    return state


# ============================================================
# 10. SNAPSHOT HISTORY AND APPROVED BASELINE
# ============================================================

def extract_baseline_from_state(state):
    """
    Read the approved baseline already identified by Dataset Agent.
    """

    baseline_snapshot = state.get("baseline_snapshot") or {}

    baseline_schema = (
        state.get("baseline_schema")
        or state.get("previous_approved_schema")
        or []
    )

    baseline_id = (
        baseline_snapshot.get("snapshot_id")
        or baseline_snapshot.get("SNAPSHOT_ID")
        or state.get("previous_approved_snapshot_id")
        or state.get("previous_snapshot_id")
    )

    baseline_status = str(
        baseline_snapshot.get("approval_status")
        or baseline_snapshot.get("APPROVAL_STATUS")
        or "APPROVED"
    ).upper()

    has_baseline = (
        state.get("has_approved_baseline") is True
        or bool(baseline_id and baseline_schema)
    )

    if (
        has_baseline
        and baseline_id
        and baseline_status == "APPROVED"
    ):
        return {
            "snapshot_id": baseline_id,
            "snapshot": baseline_snapshot,
            "schema": baseline_schema
        }

    return None


def get_previous_snapshot(source_table, dataset_id):
    """
    Fallback baseline lookup by dataset ID.
    """

    if not dataset_id:
        raise ValueError("dataset_id is required.")

    history = get_bronze_history(
        dataset_id=dataset_id
    )

    if not history:
        return None

    approved_snapshots = [
        snapshot for snapshot in history
        if str(
            snapshot.get("approval_status", "")
        ).upper() == "APPROVED"
    ]

    if not approved_snapshots:
        return None

    return approved_snapshots[0].get("snapshot_id")


def handle_previous_snapshot_approval(state):

    dataset_id = state.get("dataset_id")
    source_table = state.get("table_name")

    if not dataset_id:
        raise ValueError(
            "Cannot select baseline without dataset_id."
        )

    # PRIORITY 1: Dataset Agent baseline

    baseline = extract_baseline_from_state(state)

    if baseline:

        previous_snapshot_id = baseline["snapshot_id"]

        state.update({
            "has_approved_baseline": True,
            "baseline_snapshot": baseline["snapshot"],
            "baseline_schema": baseline["schema"],
            "previous_snapshot_id": previous_snapshot_id,
            "previous_approved_snapshot_id": previous_snapshot_id,
            "previous_approved_schema": baseline["schema"],
            "approval_required": False,
            "approval_status": "APPROVED",
            "approval_type": None,
            "approval_decision": "APPROVED",
            "workflow_status": "IN_PROGRESS"
        })

        print_section("PREVIOUS APPROVED BASELINE")

        print("Baseline source: Dataset Agent")
        print("Dataset ID:", dataset_id)
        print("Latest approved snapshot:", previous_snapshot_id)
        print("Baseline schema columns:", len(baseline["schema"]))

        print("\nApproved baseline selected successfully.")

        return state

    # PRIORITY 2: Snapshot history fallback

    print(
        "\nDataset Agent baseline was not available "
        "in the workflow state."
    )

    print("Checking snapshot history by dataset ID...")

    previous_snapshot_id = get_previous_snapshot(
        source_table=source_table,
        dataset_id=dataset_id
    )

    if previous_snapshot_id:

        state.update({
            "has_approved_baseline": True,
            "previous_snapshot_id": previous_snapshot_id,
            "previous_approved_snapshot_id": previous_snapshot_id,
            "approval_required": False,
            "approval_status": "APPROVED",
            "approval_type": None,
            "approval_decision": "APPROVED",
            "workflow_status": "IN_PROGRESS"
        })

        print_section("PREVIOUS APPROVED BASELINE")

        print("Baseline source: Snapshot history")
        print("Latest approved snapshot:", previous_snapshot_id)

        print("\nApproved baseline selected successfully.")

        return state

    # PRIORITY 3: No approved baseline

    state.update({
        "has_approved_baseline": False,
        "baseline_snapshot": None,
        "baseline_schema": [],
        "previous_snapshot_id": None,
        "previous_approved_snapshot_id": None,
        "previous_approved_schema": [],
        "approval_required": True,
        "approval_status": "PENDING",
        "approval_type": "FIRST_SNAPSHOT_BASELINE",
        "workflow_status": "WAITING_FOR_APPROVAL",
        "current_agent": "HUMAN_REVIEW",
        "next_agent": ""
    })

    print_section("PREVIOUS APPROVED BASELINE")

    print("Latest approved snapshot: None")
    print("\nNo approved baseline exists for this dataset.")

    print(
        "\nAnalyst approval is required before continuing "
        "without a previous baseline."
    )

    return state


# ============================================================
# 11. FIRST BASELINE APPROVAL
# ============================================================

def resolve_first_baseline_approval(state):
    """
    Approval to continue when no previous approved snapshot exists.
    This does not approve the new snapshot itself.
    """

    existing_baseline = extract_baseline_from_state(state)

    if existing_baseline:

        print(
            "\nAn approved baseline already exists. "
            "First-baseline approval is not required."
        )

        state.update({
            "has_approved_baseline": True,
            "baseline_snapshot": existing_baseline["snapshot"],
            "baseline_schema": existing_baseline["schema"],
            "previous_snapshot_id": existing_baseline["snapshot_id"],
            "previous_approved_snapshot_id": existing_baseline["snapshot_id"],
            "previous_approved_schema": existing_baseline["schema"],
            "approval_required": False,
            "approval_status": "APPROVED",
            "approval_type": None,
            "workflow_status": "IN_PROGRESS"
        })

        return state

    if (
        state.get("approval_type") != "FIRST_SNAPSHOT_BASELINE"
        or state.get("workflow_status") != "WAITING_FOR_APPROVAL"
    ):
        return state

    print_section("ANALYST APPROVAL: FIRST SNAPSHOT BASELINE")

    review_result = human_review_agent(state)

    if not isinstance(review_result, dict):
        raise RuntimeError(
            "Human review agent returned an invalid result."
        )

    state.update(review_result)

    approval_status = str(
        state.get("approval_status", "")
    ).upper()

    workflow_status = str(
        state.get("workflow_status", "")
    ).upper()

    if (
        approval_status != "APPROVED"
        or workflow_status != "IN_PROGRESS"
    ):

        print(
            "\nFirst-baseline approval was not granted. "
            "Snapshot creation will not continue."
        )

        return state

    state["first_baseline_approved"] = True

    print("\nAnalyst approved continuing without a previous baseline.")

    print(
        "The current snapshot will still require its own approval "
        "before becoming the next baseline."
    )

    return state


# ============================================================
# 12. SNAPSHOT CREATION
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
            "Cannot create snapshot: dataset ID is missing."
        )

    print("Source table:", source_table)
    print("Dataset ID:", dataset_id)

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
                "Dataset ID mismatch. Snapshot manager returned "
                "a different dataset ID."
            )

    else:
        snapshot_id = result

    if not snapshot_id:
        raise RuntimeError(
            "Snapshot creation did not return a snapshot ID."
        )

    state["current_snapshot_id"] = snapshot_id

    print("Snapshot ID:", snapshot_id)
    print("Snapshot approval status: PENDING_APPROVAL")

    return state


# ============================================================
# 13. LOAD PREVIOUS APPROVED SCHEMA
# ============================================================

def load_previous_schema(state):

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    if not previous_snapshot_id:

        state.update({
            "previous_approved_schema": [],
            "baseline_schema": [],
            "has_approved_baseline": False
        })

        print(
            "\nNo previous approved schema. "
            "This is the first snapshot."
        )

        return state

    schema = (
        state.get("baseline_schema")
        or state.get("previous_approved_schema")
        or []
    )

    if not schema:

        schema = get_snapshot_schema(
            previous_snapshot_id
        ) or []

    if not schema:
        raise RuntimeError(
            "An approved baseline snapshot was found, "
            "but its schema could not be loaded. "
            "Stopping to avoid treating this as a first snapshot."
        )

    state.update({
        "has_approved_baseline": True,
        "baseline_schema": schema,
        "previous_approved_schema": schema,
        "previous_approved_snapshot_id": previous_snapshot_id,
        "previous_snapshot_id": previous_snapshot_id
    })

    print("\nPrevious approved schema loaded.")
    print("Baseline snapshot:", previous_snapshot_id)
    print("Columns:", len(schema))

    return state


# ============================================================
# 14. BUSINESS KEY DISCOVERY AND VALIDATION
# ============================================================

def run_business_key_workflow(state):
    """
    Runs Business Key Agent before Comparison Agent.

    First snapshot:
        Skip business key discovery because there is no previous
        snapshot to compare.

    Existing baseline:
        Discover candidates, validate them, request analyst
        approval when necessary, and revalidate after approval.
    """

    previous_snapshot_id = (
        state.get("previous_approved_snapshot_id")
        or state.get("previous_snapshot_id")
    )

    current_snapshot_id = state.get("current_snapshot_id")

    # --------------------------------------------------------
    # FIRST SNAPSHOT
    # --------------------------------------------------------

    if not previous_snapshot_id:

        print_section("BUSINESS KEY DISCOVERY SKIPPED")

        print(
            "No previous approved snapshot exists."
        )

        print(
            "Record-level version comparison is not applicable "
            "for this initial baseline."
        )

        state.update({
            "business_key_status": "SKIPPED_INITIAL_BASELINE",
            "approved_business_key": None,
            "business_key_columns": [],
            "business_key_validation_results": {},
        })

        return state

    if not current_snapshot_id:
        raise RuntimeError(
            "Cannot discover business key without a current snapshot."
        )

    # --------------------------------------------------------
    # EXISTING BASELINE
    # --------------------------------------------------------

    print_section("BUSINESS KEY DISCOVERY AND VALIDATION")

    print("Dataset ID:", state.get("dataset_id"))
    print("Previous snapshot:", previous_snapshot_id)
    print("Current snapshot:", current_snapshot_id)

    state = run_with_approvals(
        business_key_agent,
        "BUSINESS_KEY_AGENT",
        state
    )

    if should_pause(state):
        return state

    if state.get("workflow_status") == "FAILED":
        return state

    # --------------------------------------------------------
    # REQUIRE VALIDATED KEY
    # --------------------------------------------------------

    business_key_status = str(
        state.get("business_key_status", "")
    ).upper()

    if business_key_status != "VALIDATED":

        raise RuntimeError(
            "Comparison blocked: Business Key Agent did not "
            "confirm a validated business key. "
            f"Current status: {business_key_status or 'MISSING'}"
        )

    approved_key = (
        state.get("approved_business_key")
        or state.get("business_key_columns")
    )

    if isinstance(approved_key, str):
        approved_key = [approved_key]

    if not isinstance(approved_key, (list, tuple)):
        raise RuntimeError(
            "Business Key Agent returned an invalid approved key."
        )

    approved_key = [
        str(column).strip()
        for column in approved_key
        if column is not None and str(column).strip()
    ]

    if not approved_key:
        raise RuntimeError(
            "Business Key Agent did not provide approved key columns."
        )

    state["approved_business_key"] = approved_key
    state["business_key_columns"] = approved_key

    print("\nBusiness key successfully validated.")
    print("Approved business key:", approved_key)

    return state


# ============================================================
# 15. OPTIONAL SNAPSHOT BASELINE PROMOTION
# ============================================================

def promote_current_snapshot(state):
    """
    Promote the current snapshot only after the pipeline has
    completed successfully and the analyst explicitly approves.
    """

    snapshot_id = state.get("current_snapshot_id")

    workflow_status = str(
        state.get("workflow_status", "")
    ).upper()

    if not snapshot_id:
        print("\nNo snapshot available for promotion.")
        return state

    if workflow_status in (
        "FAILED",
        "WAITING_FOR_APPROVAL",
        "STARTED"
    ):
        print(
            "\nSnapshot promotion skipped because the workflow "
            "has not completed successfully."
        )
        return state

    print_section("APPROVE SNAPSHOT AS NEW BASELINE")

    print("Snapshot ID:", snapshot_id)

    print(
        "\nApproving this snapshot makes it the baseline "
        "for the next run."
    )

    if not get_approval_decision():

        print("\nSnapshot remains PENDING_APPROVAL.")

        state["baseline_promotion_status"] = "NOT_APPROVED"

        return state

    analyst_name = get_analyst_name()

    approve_snapshot(snapshot_id)

    state["current_snapshot_approved_by"] = analyst_name
    state["baseline_promotion_status"] = "APPROVED"

    print("\nSnapshot approved as the new baseline.")
    print("Approved by:", analyst_name)

    return state


# ============================================================
# 16. DISPLAY FINAL RESULT
# ============================================================

def display_final_result(state):

    print_section("NEXUS AI WORKFLOW SUMMARY")

    fields = [
        ("Source table", "full_table_name"),
        ("Dataset ID", "dataset_id"),
        ("Dataset name", "dataset_name"),
        ("Current snapshot ID", "current_snapshot_id"),
        ("Previous snapshot ID", "previous_snapshot_id"),
        (
            "Previous approved snapshot ID",
            "previous_approved_snapshot_id"
        ),
        ("Has approved baseline", "has_approved_baseline"),
        ("Business key status", "business_key_status"),
        ("Approved business key", "approved_business_key"),
        ("Workflow status", "workflow_status"),
        ("Current agent", "current_agent"),
        ("Next agent", "next_agent"),
        ("Approval required", "approval_required"),
        ("Approval type", "approval_type"),
        ("Approval status", "approval_status"),
        ("Baseline promotion status", "baseline_promotion_status"),
    ]

    for label, key in fields:
        print(f"\n{label}:")
        print(state.get(key))

    print("\nQuality results:")
    pprint(state.get("quality_results", {}))

    print("\nBusiness key validation results:")
    pprint(state.get("business_key_validation_results", {}))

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
# 17. MAIN WORKFLOW
# ============================================================

def main():

    print_section("NEXUS AI - DATA QUALITY ASSISTANT")

    print("Databricks Catalog:", CATALOG)
    print("Databricks Schema :", SCHEMA)

    state = None

    try:

        # ----------------------------------------------------
        # STEP 1: SOURCE SELECTION
        # ----------------------------------------------------

        source_type, source_table, file_path = select_source()

        # ----------------------------------------------------
        # STEP 2: INITIAL STATE
        # ----------------------------------------------------

        state = create_initial_state(
            source_table,
            source_type=source_type,
            file_path=file_path
        )

        # ----------------------------------------------------
        # STEP 3: INGESTION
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
        # STEP 4: DATASET IDENTIFICATION
        # ----------------------------------------------------

        state = run_agent(
            dataset_agent,
            "DATASET_AGENT",
            state
        )

        # ----------------------------------------------------
        # STEP 5: DATASET IDENTIFICATION APPROVAL
        # ----------------------------------------------------

        if (
            state.get("workflow_status") == "WAITING_FOR_APPROVAL"
            and state.get("approval_type") == "DATASET_IDENTIFICATION"
        ):

            state = handle_dataset_registration_approval(state)

            if (
                state.get("approval_status") != "APPROVED"
                or state.get("workflow_status") != "IN_PROGRESS"
            ):
                display_final_result(state)
                return state

            if state.get("source_type") == "FILE_UPLOAD":

                state = stage_local_file(state)

                if state.get("workflow_status") == "FAILED":
                    display_final_result(state)
                    return state

                state = run_agent(
                    ingestion_agent,
                    "INGESTION_AGENT",
                    state
                )

                if should_pause(state):
                    display_final_result(state)
                    return state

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

        print_section("DATASET IDENTIFICATION RESULT")

        print("Dataset ID:", state.get("dataset_id"))
        print("Dataset name:", state.get("dataset_name"))
        print(
            "Identification status:",
            state.get("dataset_identification_status")
        )

        # ----------------------------------------------------
        # STEP 6: PREVIOUS APPROVED BASELINE
        # ----------------------------------------------------

        state = handle_previous_snapshot_approval(state)

        # ----------------------------------------------------
        # STEP 7: FIRST BASELINE HUMAN APPROVAL
        # ----------------------------------------------------

        if (
            state.get("approval_type") == "FIRST_SNAPSHOT_BASELINE"
            and state.get("workflow_status") == "WAITING_FOR_APPROVAL"
        ):

            state = resolve_first_baseline_approval(state)

        if should_pause(state):
            display_final_result(state)
            return state

        if (
            str(state.get("approval_status", "")).upper() == "REJECTED"
            or state.get("workflow_status") == "FAILED"
        ):
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 8: CREATE CURRENT SNAPSHOT
        # ----------------------------------------------------

        if not state.get("dataset_id"):
            raise RuntimeError(
                "Cannot create snapshot without a verified dataset ID."
            )

        state = create_current_snapshot(state)

        # ----------------------------------------------------
        # STEP 9: LOAD PREVIOUS APPROVED SCHEMA
        # ----------------------------------------------------

        state = load_previous_schema(state)

        # ----------------------------------------------------
        # STEP 10: SCHEMA MAPPING
        # ----------------------------------------------------

        state = run_with_approvals(
            schema_mapping_agent,
            "SCHEMA_MAPPING_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 11: QUALITY
        # ----------------------------------------------------

        state = run_agent(
            quality_agent,
            "QUALITY_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 12: BUSINESS KEY DISCOVERY AND VALIDATION
        # ----------------------------------------------------

        state = run_business_key_workflow(state)

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 13: COMPARISON
        # ----------------------------------------------------

        if (
            state.get("business_key_status")
            == "SKIPPED_INITIAL_BASELINE"
        ):

            print_section("COMPARISON SKIPPED")

            print(
                "This is the initial baseline. "
                "There is no previous snapshot for version comparison."
            )

            state["comparison_result"] = {
                "status": "SKIPPED_INITIAL_BASELINE",
                "message": (
                    "Record-level comparison is not applicable "
                    "without a previous approved snapshot."
                )
            }

            state["comparison_status"] = (
                "SKIPPED_INITIAL_BASELINE"
            )

        else:

            if (
                state.get("business_key_status")
                != "VALIDATED"
            ):
                raise RuntimeError(
                    "Comparison blocked because no validated "
                    "business key is available."
                )

            state = run_with_approvals(
                comparison_agent,
                "COMPARISON_AGENT",
                state
            )

            if should_pause(state):
                display_final_result(state)
                return state

            if state.get("workflow_status") == "FAILED":
                display_final_result(state)
                return state

        # ----------------------------------------------------
        # STEP 14: IMPACT ANALYSIS
        # ----------------------------------------------------

        state = run_agent(
            impact_agent,
            "IMPACT_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 15: REPORT
        # ----------------------------------------------------

        state = run_agent(
            report_agent,
            "REPORT_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 16: ISSUE MANAGEMENT
        # ----------------------------------------------------

        state = run_with_approvals(
            issue_agent,
            "ISSUE_AGENT",
            state
        )

        if should_pause(state):
            display_final_result(state)
            return state

        if state.get("workflow_status") == "FAILED":
            display_final_result(state)
            return state

        # ----------------------------------------------------
        # STEP 17: OPTIONAL BASELINE PROMOTION
        # ----------------------------------------------------

        state = promote_current_snapshot(state)

        # ----------------------------------------------------
        # STEP 18: FINAL RESULT
        # ----------------------------------------------------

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
# 18. APPLICATION ENTRY POINT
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
