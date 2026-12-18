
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
# 2. BUSINESS KEY HELPERS
# ============================================================

def get_candidate_column_name(candidate: Any) -> str:
    if isinstance(candidate, dict):
        column_name = candidate.get("column_name", "")

        if isinstance(column_name, str):
            return column_name.strip()

        return ""

    if isinstance(candidate, str):
        return candidate.strip()

    return ""


def normalize_business_key(key: Any) -> list[str]:
    if not key:
        return []

    if isinstance(key, str):
        key = [key]

    if not isinstance(key, (list, tuple)):
        return []

    result = []

    for item in key:
        column_name = get_candidate_column_name(item)

        if column_name and column_name not in result:
            result.append(column_name)

    return result


def extract_candidate_key(candidate: Any) -> list[str]:
    """
    Extract a complete candidate combination.

    Supported formats:
        ["Tyre_ID"]

        {
            "key_columns": ["Tyre_ID", "Plant_Location"]
        }

        {
            "business_key": ["Tyre_ID"]
        }
    """

    if isinstance(candidate, (list, tuple, str)):
        return normalize_business_key(candidate)

    if not isinstance(candidate, dict):
        return []

    for field in (
        "key_columns",
        "business_key",
        "columns",
        "approved_key"
    ):
        value = candidate.get(field)

        if value:
            result = normalize_business_key(value)

            if result:
                return result

    # Support a single-column candidate dictionary.
    column_name = get_candidate_column_name(candidate)

    if column_name:
        return [column_name]

    return []


def get_valid_business_key_candidates(
    state: dict[str, Any]
) -> list[dict[str, Any]]:
    """
    Read only candidates that the Business Key Validator
    has already confirmed as valid.

    Do not use candidate_columns here because those are
    individual columns, not necessarily validated keys.
    """

    request = state.get("approval_request") or {}

    candidates = (
        request.get("valid_candidates")
        or state.get("valid_business_key_candidates")
        or []
    )

    if not isinstance(candidates, list):
        return []

    result = []
    seen = set()

    for candidate in candidates:
        key_columns = extract_candidate_key(candidate)

        if not key_columns:
            continue

        signature = tuple(
            column.lower() for column in key_columns
        )

        if signature in seen:
            continue

        seen.add(signature)

        result.append({
            "key_columns": key_columns,
            "candidate_type": (
                candidate.get("candidate_type", "UNKNOWN")
                if isinstance(candidate, dict)
                else "UNKNOWN"
            ),
            "priority": (
                candidate.get("priority")
                if isinstance(candidate, dict)
                else None
            ),
            "reason": (
                candidate.get("reason", "")
                if isinstance(candidate, dict)
                else ""
            )
        })

    return result


def get_business_key_recommendation(
    state: dict[str, Any]
) -> list[str]:

    request = state.get("approval_request") or {}

    recommendation = (
        request.get("recommended_business_key")
        or request.get("recommended_key")
    )

    if not recommendation:
        recommendation_data = (
            state.get("business_key_recommendation") or {}
        )

        if isinstance(recommendation_data, dict):
            recommendation = (
                recommendation_data.get("recommended_key")
                or recommendation_data.get("key_columns")
            )

    return normalize_business_key(recommendation)


# ============================================================
# 3. DISPLAY APPROVAL REQUEST
# ============================================================

def display_approval_request(
    state: dict[str, Any]
) -> None:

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

        valid_candidates = get_valid_business_key_candidates(
            state
        )

        print("\nValidated business-key combinations:")

        if not valid_candidates:
            print("No valid combinations are available.")

        for index, candidate in enumerate(
            valid_candidates,
            start=1
        ):
            print(
                f"\n{index}. {candidate['key_columns']}"
            )

            print(
                "   Type:",
                candidate["candidate_type"]
            )

            if candidate["priority"] is not None:
                print(
                    "   Priority:",
                    candidate["priority"]
                )

            if candidate["reason"]:
                print(
                    "   Reason:",
                    candidate["reason"]
                )

        recommendation = get_business_key_recommendation(
            state
        )

        print(
            "\nRecommended business key:",
            recommendation or "No recommendation"
        )

        print(
            "\nOnly combinations that passed NULL and "
            "uniqueness validation in both snapshots "
            "are eligible for approval."
        )

    elif approval_type == "ISSUE_INSERTION":

        issue_records = state.get("issue_records") or []

        print("\nProposed issue records:", len(issue_records))

        for index, issue in enumerate(
            issue_records,
            start=1
        ):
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

        for index, item in enumerate(
            mapping_items,
            start=1
        ):
            print(f"{index}. {item}")

    elif approval_type == "FIRST_SNAPSHOT_BASELINE":

        print("\nThis dataset has no previous approved snapshot.")

        print(
            "NEXUS AI cannot compare this version against "
            "an earlier approved version."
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
        "INITIAL_SCHEMA_APPROVAL"
    ):
        pass

    else:
        print(
            "\nThis approval type is not currently supported:",
            approval_type
        )


# ============================================================
# 4. BUSINESS KEY APPROVAL
# ============================================================

def handle_business_key_approval(
    state: dict[str, Any]
) -> dict:

    valid_candidates = get_valid_business_key_candidates(
        state
    )

    recommendation = get_business_key_recommendation(
        state
    )

    # --------------------------------------------------------
    # NO VALID CANDIDATES
    # --------------------------------------------------------

    if not valid_candidates:

        print(
            "\nNo business-key combination passed validation "
            "in both snapshots."
        )

        print(
            "The workflow cannot safely continue to comparison."
        )

        return {
            "approval_required": False,
            "approval_type": "BUSINESS_KEY",
            "approval_status": "NO_VALID_CANDIDATES",
            "business_key_approval_decision": {
                "approved": False,
                "approved_key": [],
                "approved_by": None
            },
            "approved_business_key": [],
            "business_key_columns": [],
            "business_key_approved": False,
            "business_key_status": "FAILED",
            "business_key_rejection_reason": (
                "No candidate passed uniqueness and NULL "
                "validation in both snapshots."
            ),
            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    # --------------------------------------------------------
    # DISPLAY VALIDATED OPTIONS
    # --------------------------------------------------------

    print("\nSelect one validated business-key combination:")

    for index, candidate in enumerate(
        valid_candidates,
        start=1
    ):
        key = candidate["key_columns"]

        recommended = (
            "  <-- RECOMMENDED"
            if key == recommendation
            else ""
        )

        print(
            f"{index}. {key}{recommended}"
        )

    # --------------------------------------------------------
    # ANALYST SELECTION
    # --------------------------------------------------------

    while True:

        selection = input(
            "\nEnter candidate number: "
        ).strip()

        try:
            selected_index = int(selection)

            if (
                selected_index < 1
                or selected_index > len(valid_candidates)
            ):
                print("Invalid candidate number.")
                continue

            approved_key = valid_candidates[
                selected_index - 1
            ]["key_columns"]

            break

        except ValueError:
            print("Please enter a valid number.")

    print(
        "\nSelected business key:",
        approved_key
    )

    analyst_name = get_analyst_name()

    approved = get_approval_decision()

    # --------------------------------------------------------
    # REJECT
    # --------------------------------------------------------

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
            "business_key_columns": [],
            "business_key_approved": False,
            "business_key_status": "REJECTED",
            "approved_by": analyst_name,
            "workflow_status": "FAILED",
            "current_agent": "HUMAN_REVIEW_AGENT",
            "next_agent": ""
        }

    # --------------------------------------------------------
    # APPROVE
    # --------------------------------------------------------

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
        "business_key_columns": approved_key,
        "business_key_approved": True,

        # The Business Key Agent must revalidate this selection.
        "business_key_status": "PENDING_REVALIDATION",

        "approved_by": analyst_name,

        "workflow_status": "IN_PROGRESS",
        "current_agent": "HUMAN_REVIEW_AGENT",

        # IMPORTANT:
        # Route back to the Business Key Agent.
        # It must revalidate before Comparison Agent runs.
        "next_agent": "BUSINESS_KEY_AGENT"
    }


# ============================================================
# 5. FIRST SNAPSHOT BASELINE APPROVAL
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
# 6. ISSUE INSERTION APPROVAL
# ============================================================

def handle_issue_insertion_approval(
    state: dict[str, Any]
) -> dict:

    issue_records = state.get("issue_records") or []
    fingerprint = state.get("issue_records_fingerprint")

    if not issue_records:
        raise ValueError(
            "There are no issue records to review."
        )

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
# 7. INITIAL SCHEMA / BASELINE SNAPSHOT APPROVAL
# ============================================================

def handle_initial_schema_approval(
    state: dict[str, Any]
) -> dict:

    schema = state.get("standardized_schema") or []
    snapshot_id = state.get("current_snapshot_id")

    print(
        "\nInitial schema proposed as the approved baseline:"
    )

    for column in schema:
        print(
            f"  - {column.get('column_name')} "
            f"({column.get('data_type')})"
        )

    print("\nSnapshot to approve:", snapshot_id)

    analyst_name = get_analyst_name()
    approved = get_approval_decision()

    from pipeline.snapshot_manager import (
        update_snapshot_approval
    )

    if not approved:

        if snapshot_id:
            update_snapshot_approval(
                snapshot_id,
                "REJECTED"
            )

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

    update_snapshot_approval(
        snapshot_id,
        "APPROVED"
    )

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
# 8. SCHEMA MAPPING APPROVAL
# ============================================================

def handle_schema_mapping_approval(
    state: dict[str, Any]
) -> dict:

    review_items = state.get("mapping_review_items") or []

    if not review_items:
        raise ValueError(
            "No schema mapping review items are available."
        )

    analyst_name = get_analyst_name()
    decisions = []

    print(
        "\nSchema mapping review (one decision per column):"
    )

    for index, item in enumerate(
        review_items,
        start=1
    ):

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
        "mapping_approval_status": (
            "APPROVED"
            if all(
                item["decision"] == "APPROVED"
                for item in decisions
            )
            else "PARTIALLY_REJECTED"
        ),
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
# 9. HUMAN REVIEW AGENT
# ============================================================

def human_review_agent(
    state: dict[str, Any]
) -> dict:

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

        if approval_type in (
            "SCHEMA_MAPPING",
            "COLUMN_MAPPING"
        ):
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
