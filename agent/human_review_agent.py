
from typing import Any


# ============================================================
# 1. TERMINAL INPUT HELPERS
# ============================================================

def get_analyst_name() -> str:

    while True:

        name = input("\nEnter analyst name: ").strip()

        if name:
            return name

        print("Analyst name cannot be empty.")


def get_approval_decision() -> bool:

    while True:

        decision = input(
            "\nApprove this request? (yes/no): "
        ).strip().lower()

        if decision in ("yes", "y"):
            return True

        if decision in ("no", "n"):
            return False

        print("Please enter yes or no.")


# ============================================================
# 2. DISPLAY APPROVAL REQUEST
# ============================================================

def display_approval_request(state: dict[str, Any]) -> None:

    approval_type = state.get("approval_type")
    request = state.get("approval_request") or {}

    print("\n" + "=" * 65)
    print("                 NEXUS AI - HUMAN REVIEW")
    print("=" * 65)

    print("\nApproval type:", approval_type)

    print(
        "Message:",
        state.get("approval_message")
        or request.get("message")
        or "No message provided."
    )

    if approval_type == "BUSINESS_KEY":

        candidates = (
            request.get("candidate_columns")
            or state.get("business_key_candidates", [])
        )

        recommendation = (
            request.get("recommended_key")
            or state.get("business_key_recommendation", {}).get(
                "recommended_key", []
            )
        )

        print("\nCandidate columns:")

        for column in candidates:
            print(" -", column)

        print("\nRecommended business key:", recommendation)

        print(
            "\nA business key must uniquely identify each record "
            "and must not contain null values."
        )

    elif approval_type == "ISSUE_INSERTION":

        issue_records = state.get("issue_records") or []

        print("\nProposed issue records:", len(issue_records))

        for index, issue in enumerate(issue_records, start=1):

            print("\nIssue", index)
            print("-" * 40)

            print("Type:", issue.get("issue_type"))
            print("Severity:", issue.get("severity"))
            print("Description:", issue.get("description"))
            print("Recommendation:", issue.get("recommendation"))
            print("Impacted columns:", issue.get("impacted_columns"))
            print("Affected reports:", issue.get("affected_reports"))

        print(
            "\nNo records will be inserted unless you approve."
        )

    elif approval_type == "SCHEMA_MAPPING":

        mapping_items = (
            state.get("mapping_review_items")
            or request.get("options", [])
        )

        print("\nSchema mapping decisions:")

        for index, item in enumerate(mapping_items, start=1):
            print(f"{index}. {item}")

    elif approval_type == "FIRST_SNAPSHOT_BASELINE":

        print("\nThis dataset has no previous approved snapshot.")

        print(
            "NEXUS AI cannot compare this version against an "
            "earlier approved version."
        )

        print(
            "If you approve, the workflow will continue with "
            "schema and data-quality validation."
        )

        print(
            "The current snapshot will not automatically become "
            "an approved baseline."
        )

    elif approval_type in (
        "COLUMN_MAPPING",
        "SCHEMA_MAPPING",
        "INITIAL_SCHEMA_APPROVAL"
    ):

        pass

    else:

        print(
            "\nThis approval type is not currently supported:",
            approval_type
        )


# ============================================================
# 3. BUSINESS KEY APPROVAL
# ============================================================

def handle_business_key_approval(state: dict[str, Any]) -> dict:

    request = state.get("approval_request") or {}

    candidates = (
        request.get("candidate_columns")
        or state.get("business_key_candidates", [])
    )

    recommendation = (
        request.get("recommended_key")
        or state.get("business_key_recommendation", {}).get(
            "recommended_key", []
        )
    )

    if not candidates:

        raise ValueError(
            "No candidate columns are available for business-key review."
        )

    print("\nAvailable business-key columns:")

    for index, column in enumerate(candidates, start=1):
        print(f"{index}. {column}")

    if recommendation:
        print("\nLLM/Python recommendation:", recommendation)

    print(
        "\nEnter comma-separated column numbers for the business key."
    )

    while True:

        selection = input(
            "Your selected key (example: 1 or 1,2): "
        ).strip()

        try:

            indexes = [
                int(value.strip())
                for value in selection.split(",")
            ]

            if not indexes:
                raise ValueError

            if len(indexes) != len(set(indexes)):
                print("Duplicate selections are not allowed.")
                continue

            if any(
                index < 1 or index > len(candidates)
                for index in indexes
            ):
                print("Invalid column number.")
                continue

            approved_key = [
                candidates[index - 1]
                for index in indexes
            ]

            break

        except ValueError:

            print("Enter valid column numbers, separated by commas.")

    print("\nYour selected business key:", approved_key)

    analyst_name = get_analyst_name()
    approved = get_approval_decision()

    if not approved:

        return {
            "approval_required": False,
            "approval_type": "BUSINESS_KEY",
            "approval_status": "REJECTED",

            "business_key_approval_decision": {
                "approved": False,
                "approved_key": [],
                "selected_option": approved_key,
                "approved_by": analyst_name
            },

            "approved_business_key": [],
            "approved_by": analyst_name,

            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    return {
        "approval_required": False,
        "approval_type": "BUSINESS_KEY",
        "approval_status": "APPROVED",

        "business_key_approval_decision": {
            "approved": True,
            "approved_key": approved_key,
            "selected_option": approved_key,
            "approved_by": analyst_name
        },

        "approved_business_key": approved_key,
        "approved_by": analyst_name,

        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",
        "next_agent": "COMPARISON_AGENT"
    }


# ============================================================
# 4. FIRST SNAPSHOT BASELINE APPROVAL
# ============================================================

def handle_first_snapshot_baseline_approval(
    state: dict[str, Any]
) -> dict:

    print(
        "\nThere is no previous approved snapshot for this dataset."
    )

    print(
        "Without a previous snapshot, version comparison "
        "cannot be performed."
    )

    analyst_name = get_analyst_name()
    approved = get_approval_decision()

    if not approved:

        return {
            "approval_required": False,
            "approval_type": "FIRST_SNAPSHOT_BASELINE",
            "approval_status": "REJECTED",

            "baseline_approval_status": "REJECTED",
            "baseline_approved": False,
            "approved_by": analyst_name,

            "approval_message": (
                "Analyst rejected continuing without a previous "
                "approved snapshot."
            ),

            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    return {
        "approval_required": False,
        "approval_type": "FIRST_SNAPSHOT_BASELINE",
        "approval_status": "APPROVED",

        "baseline_approval_status": "APPROVED",
        "baseline_approved": True,

        "previous_snapshot_id": None,
        "previous_approved_snapshot_id": None,

        "approved_by": analyst_name,

        "approval_message": (
            "Analyst approved continuing without a previous "
            "approved snapshot. Version comparison will be skipped."
        ),

        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",
        "next_agent": "SCHEMA_MAPPING_AGENT"
    }


# ============================================================
# 5. ISSUE INSERTION APPROVAL
# ============================================================

def handle_issue_insertion_approval(state: dict[str, Any]) -> dict:

    issue_records = state.get("issue_records") or []
    fingerprint = state.get("issue_records_fingerprint")

    if not issue_records:
        raise ValueError("There are no issue records to review.")

    if not fingerprint:
        raise ValueError(
            "Issue record fingerprint is missing. "
            "Cannot safely approve insertion."
        )

    from agent.issue_agent import (
        generate_issue_records_fingerprint
    )

    current_fingerprint = (
        generate_issue_records_fingerprint(issue_records)
    )

    if current_fingerprint != fingerprint:
        raise ValueError(
            "Issue records have changed. Approval is blocked."
        )

    analyst_name = get_analyst_name()
    approved = get_approval_decision()

    if not approved:

        return {
            "issue_insertion_approved": False,
            "issue_insertion_status": "REJECTED",

            "approval_required": False,
            "approval_type": "ISSUE_INSERTION",
            "approval_status": "REJECTED",

            "approved_by": analyst_name,

            "approval_message": (
                "Analyst rejected issue insertion. "
                "No issue records were inserted."
            ),

            "workflow_status": "COMPLETED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    return {
        "issue_insertion_approved": True,
        "issue_insertion_status": "APPROVED",

        "approval_required": False,
        "approval_type": "ISSUE_INSERTION",
        "approval_status": "APPROVED",

        "approved_by": analyst_name,

        "approval_message": (
            "Analyst approved issue insertion."
        ),

        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",
        "next_agent": "ISSUE_AGENT"
    }


# ============================================================
# 5B. INITIAL SCHEMA / BASELINE SNAPSHOT APPROVAL
# ============================================================

def handle_initial_schema_approval(state: dict[str, Any]) -> dict:
    """
    The analyst approves (or rejects) the first schema of a dataset.

    Approval marks the current snapshot APPROVED in Databricks, which
    makes it the baseline for future runs and for schema-based
    dataset identification.
    """

    schema = state.get("standardized_schema") or []
    snapshot_id = state.get("current_snapshot_id")

    print("\nInitial schema proposed as the approved baseline:")

    for column in schema:
        print(
            f"  - {column.get('column_name')} "
            f"({column.get('data_type')})"
        )

    print("\nSnapshot to approve:", snapshot_id)

    analyst_name = get_analyst_name()
    approved = get_approval_decision()

    from pipeline.snapshot_manager import update_snapshot_approval

    if not approved:

        if snapshot_id:
            update_snapshot_approval(snapshot_id, "REJECTED")

        return {
            "approval_required": False,
            "approval_type": "INITIAL_SCHEMA_APPROVAL",
            "approval_status": "REJECTED",
            "approved_by": analyst_name,
            "approval_message": (
                "Analyst rejected the initial schema and snapshot."
            ),
            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    if not snapshot_id:
        raise ValueError(
            "No current snapshot exists to approve as the baseline."
        )

    update_snapshot_approval(snapshot_id, "APPROVED")

    return {
        "approval_required": False,
        "approval_type": "INITIAL_SCHEMA_APPROVAL",
        "approval_status": "APPROVED",
        "approved_by": analyst_name,
        "approval_message": (
            "Analyst approved the initial schema. "
            "The snapshot is now the approved baseline."
        ),
        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",
        "next_agent": "QUALITY_AGENT"
    }


# ============================================================
# 6. SCHEMA MAPPING APPROVAL
# ============================================================

def handle_schema_mapping_approval(state: dict[str, Any]) -> dict:
    """
    Review each ambiguous column mapping individually.

    Produces decisions in the format expected by the Schema Mapping
    Agent: incoming_column, previous_column, decision, analyst.
    """

    review_items = state.get("mapping_review_items") or []

    if not review_items:
        raise ValueError(
            "No schema mapping review items are available."
        )

    analyst_name = get_analyst_name()

    decisions = []

    print("\nSchema mapping review (one decision per column):")

    for index, item in enumerate(review_items, start=1):

        incoming = item.get("incoming_column")
        previous = item.get("suggested_previous_column")

        print(f"\n{index}. incoming column : {incoming}")
        print(f"   suggested match : {previous}")
        print(f"   confidence      : {item.get('confidence')}")
        print(f"   name similarity : {item.get('name_similarity')}")
        print(f"   type compatible : {item.get('type_compatibility')}")

        approved = get_approval_decision()

        decisions.append({
            "incoming_column": incoming,
            "previous_column": previous,
            "decision": "APPROVED" if approved else "REJECTED",
            "analyst": analyst_name,
            "confidence": item.get("confidence"),
            "reason": (
                None if approved
                else "Rejected by analyst during mapping review"
            )
        })

    return {
        "mapping_approval_required": False,
        "mapping_approval_status": "APPROVED",
        "mapping_approval_decisions": decisions,

        "approval_required": False,
        "approval_type": "COLUMN_MAPPING",
        "approval_status": "APPROVED",
        "approved_by": analyst_name,

        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",
        "next_agent": "SCHEMA_MAPPING_AGENT"
    }


# ============================================================
# 7. HUMAN REVIEW AGENT
# ============================================================

def human_review_agent(state: dict[str, Any]) -> dict:

    try:

        if state.get("workflow_status") != "WAITING_FOR_APPROVAL":

            raise ValueError(
                "Workflow is not waiting for analyst approval."
            )

        approval_type = state.get("approval_type")

        display_approval_request(state)

        if approval_type == "BUSINESS_KEY":
            return handle_business_key_approval(state)

        if approval_type == "FIRST_SNAPSHOT_BASELINE":
            return handle_first_snapshot_baseline_approval(state)

        if approval_type == "ISSUE_INSERTION":
            return handle_issue_insertion_approval(state)

        if approval_type in ("SCHEMA_MAPPING", "COLUMN_MAPPING"):
            return handle_schema_mapping_approval(state)

        if approval_type == "INITIAL_SCHEMA_APPROVAL":
            return handle_initial_schema_approval(state)

        raise ValueError(
            f"Unsupported approval type: {approval_type}"
        )

    except Exception as error:

        existing_errors = state.get("errors") or []

        return {
            "approval_status": "PENDING",
            "approval_required": True,

            "approval_message": str(error),

            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": "",

            "workflow_status": "WAITING_FOR_APPROVAL",

            "errors": existing_errors + [
                f"Human Review Error: {str(error)}"
            ]
        }
