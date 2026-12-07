
from pipeline.version_comparator import compare_snapshot_versions

from pipeline.snapshot_manager import (
    validate_snapshot_id,
    get_snapshot_info
)


# ==================================================
# 1. VALIDATE SNAPSHOT INPUTS
# ==================================================

def validate_comparison_inputs(state):
    """
    Ensure both snapshot IDs are provided and valid.
    """

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    current_snapshot_id = state.get(
        "current_snapshot_id"
    )

    if not previous_snapshot_id:
        raise ValueError(
            "Previous approved snapshot ID is required."
        )

    if not current_snapshot_id:
        raise ValueError(
            "Current snapshot ID is required."
        )

    previous_snapshot_id = validate_snapshot_id(
        previous_snapshot_id
    )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    if previous_snapshot_id == current_snapshot_id:
        raise ValueError(
            "Cannot compare a snapshot with itself."
        )

    return previous_snapshot_id, current_snapshot_id


# ==================================================
# 2. VALIDATE SNAPSHOT DATASET
# ==================================================

def validate_snapshot_dataset(
    previous_snapshot_id,
    current_snapshot_id,
    expected_source_table=None
):
    """
    Confirm both snapshots belong to the expected source table.

    Note:
    Current snapshot metadata supports source_table,
    not logical dataset_id or approval status.
    """

    previous_info = get_snapshot_info(
        previous_snapshot_id
    )

    current_info = get_snapshot_info(
        current_snapshot_id
    )

    if (
        previous_info["source_table"]
        != current_info["source_table"]
    ):
        raise ValueError(
            "Snapshots belong to different source tables."
        )

    if (
        expected_source_table
        and previous_info["source_table"] != expected_source_table
    ):
        raise ValueError(
            "Snapshot source table does not match the expected table."
        )

    return {
        "source_table": previous_info["source_table"],
        "previous_snapshot": previous_info,
        "current_snapshot": current_info
    }


# ==================================================
# 3. MAIN COMPARISON AGENT
# ==================================================

def comparison_agent(state):
    """
    Comparison Agent.

    Workflow:
        1. Read current snapshot ID.
        2. Read previous approved snapshot ID.
        3. Validate snapshot IDs.
        4. Confirm both snapshots belong to the same source.
        5. Compare schema, datatypes, rows, nulls,
           duplicates and changed records.
        6. Save comparison results in shared state.

    The agent does not choose a baseline automatically.
    """

    try:

        # STEP 1: Read and validate snapshot IDs.
        previous_snapshot_id, current_snapshot_id = (
            validate_comparison_inputs(state)
        )

        dataset_id = state.get("dataset_id")

        if not dataset_id:
            raise ValueError(
                "Dataset ID is required for comparison."
            )

        # STEP 2: Validate snapshot source.
        expected_source_table = state.get(
            "table_name"
        )

        snapshot_information = validate_snapshot_dataset(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            expected_source_table=expected_source_table
        )

        # STEP 3: Get analyst-approved business key.
        key_columns = state.get(
            "approved_business_key"
        )

        # STEP 4: Compare snapshots using existing pipeline.
        comparison_result = compare_snapshot_versions(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            key_columns=key_columns
        )

        # STEP 5: Determine whether business-key review is needed.
        value_comparison = comparison_result.get(
            "value_comparison",
            {}
        )

        if value_comparison.get("status") == "REVIEW_REQUIRED":

            return {
                "comparison_results": comparison_result,
                "comparison_status": "REVIEW_REQUIRED",
                "approval_required": True,
                "approval_type": "BUSINESS_KEY",
                "approval_status": "PENDING",
                "approval_message": (
                    "Snapshot comparison completed, but record-level "
                    "comparison requires an analyst-approved business key."
                ),
                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "COMPARISON_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # STEP 6: Successful comparison.
        comparison_status = comparison_result.get(
            "status",
            "UNKNOWN"
        )

        findings = []

        if comparison_result.get("column_comparison", {}).get(
            "added_columns"
        ):
            findings.append({
                "check_name": "COLUMN_ADDITION",
                "status": "WARNING",
                "message": "New columns were detected.",
                "details": comparison_result[
                    "column_comparison"
                ]["added_columns"]
            })

        if comparison_result.get("column_comparison", {}).get(
            "removed_columns"
        ):
            findings.append({
                "check_name": "COLUMN_REMOVAL",
                "status": "FAILED",
                "message": "Previously existing columns are missing.",
                "details": comparison_result[
                    "column_comparison"
                ]["removed_columns"]
            })

        if comparison_result.get("datatype_comparison", {}).get(
            "changes"
        ):
            findings.append({
                "check_name": "DATA_TYPE_CHANGE",
                "status": "WARNING",
                "message": "Data-type changes were detected.",
                "details": comparison_result[
                    "datatype_comparison"
                ]["changes"]
            })

        if comparison_result.get("null_comparison", {}).get(
            "changed_columns"
        ):
            findings.append({
                "check_name": "NULL_COUNT_CHANGE",
                "status": "WARNING",
                "message": "Null-count changes were detected.",
                "details": comparison_result[
                    "null_comparison"
                ]["changed_columns"]
            })

        return {
            "comparison_results": comparison_result,
            "comparison_status": comparison_status,
            "findings": findings,
            "snapshot_status": "COMPARED",
            "approval_required": False,
            "approval_type": None,
            "approval_status": "NOT_REQUIRED",
            "approval_message": "",
            "workflow_status": "IN_PROGRESS",
            "current_agent": "COMPARISON_AGENT",
            "next_agent": "IMPACT_AGENT"
        }

    except Exception as error:

        return {
            "comparison_status": "FAILED",
            "comparison_results": {},
            "workflow_status": "FAILED",
            "current_agent": "COMPARISON_AGENT",
            "errors": [
                f"Comparison Agent Error: {str(error)}"
            ]
        }
