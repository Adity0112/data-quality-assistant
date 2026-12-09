
from pipeline.version_comparator import compare_snapshot_versions

from pipeline.snapshot_manager import (
    validate_snapshot_id,
    get_snapshot_info,
    validate_same_table_snapshots
)


# ==================================================
# 1. VALIDATE SNAPSHOT INPUTS
# ==================================================

def validate_comparison_inputs(state):
    """
    Validate snapshot IDs.

    A previous snapshot is optional for the first version
    of a newly registered dataset.
    """

    current_snapshot_id = state.get(
        "current_snapshot_id"
    )

    previous_snapshot_id = state.get(
        "previous_approved_snapshot_id"
    )

    if not current_snapshot_id:
        raise ValueError(
            "Current snapshot ID is required."
        )

    current_snapshot_id = validate_snapshot_id(
        current_snapshot_id
    )

    if previous_snapshot_id:

        previous_snapshot_id = validate_snapshot_id(
            previous_snapshot_id
        )

        if previous_snapshot_id == current_snapshot_id:
            raise ValueError(
                "Cannot compare a snapshot with itself."
            )

    return previous_snapshot_id, current_snapshot_id


# ==================================================
# 2. VALIDATE DATASET AND APPROVAL STATUS
# ==================================================

def validate_snapshot_dataset(
    previous_snapshot_id,
    current_snapshot_id,
    expected_dataset_id=None,
    expected_source_table=None
):
    """
    Confirm both snapshots belong to the same logical dataset.

    Previous snapshot must be APPROVED.
    Current snapshot may be PENDING_APPROVAL.
    """

    current_info = get_snapshot_info(
        current_snapshot_id
    )

    # Validate current snapshot dataset identity.
    if (
        expected_dataset_id
        and current_info["dataset_id"] != expected_dataset_id
    ):
        raise ValueError(
            "Current snapshot does not belong to the "
            "expected registered dataset."
        )

    if (
        expected_source_table
        and current_info["source_table"] != expected_source_table
    ):
        raise ValueError(
            "Current snapshot source table does not match "
            "the expected source table."
        )

    if str(current_info.get("approval_status", "")).upper() == "REJECTED":
        raise ValueError(
            "Current snapshot has been rejected and cannot "
            "be compared."
        )

    # First snapshot: no previous baseline.
    if not previous_snapshot_id:

        return {
            "dataset_id": current_info["dataset_id"],
            "source_table": current_info["source_table"],
            "previous_snapshot": None,
            "current_snapshot": current_info
        }

    previous_info = get_snapshot_info(
        previous_snapshot_id
    )

    snapshot_information = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    # Validate dataset identity.
    if (
        expected_dataset_id
        and snapshot_information["dataset_id"] != expected_dataset_id
    ):
        raise ValueError(
            "Snapshot dataset ID does not match the "
            "registered dataset ID."
        )

    # Validate previous snapshot source table too.
    if (
        expected_source_table
        and previous_info["source_table"] != expected_source_table
    ):
        raise ValueError(
            "Previous snapshot source table does not match "
            "the expected source table."
        )

    if (
        previous_info["source_table"]
        != current_info["source_table"]
    ):
        raise ValueError(
            "Previous and current snapshots belong to "
            "different source tables."
        )

    # Previous snapshot must be approved.
    if str(previous_info.get("approval_status", "")).upper() != "APPROVED":

        raise ValueError(
            "Previous snapshot is not approved. "
            "Only an APPROVED snapshot can be used "
            "as the comparison baseline."
        )

    return {
        "dataset_id": snapshot_information["dataset_id"],
        "source_table": snapshot_information["source_table"],
        "previous_snapshot": previous_info,
        "current_snapshot": current_info
    }


# ==================================================
# 3. CREATE COMPARISON FINDING
# ==================================================

def create_comparison_finding(
    check_name,
    status,
    message,
    details=None
):
    """
    Create a consistent comparison finding.
    """

    return {
        "check_name": check_name,
        "status": status,
        "message": message,
        "details": details or {}
    }


# ==================================================
# 4. BUILD FINDINGS FROM COMPARISON RESULTS
# ==================================================

def build_comparison_findings(comparison_result):
    """
    Convert comparison results into structured findings.
    """

    findings = []

    column_comparison = comparison_result.get(
        "column_comparison",
        {}
    )

    datatype_comparison = comparison_result.get(
        "datatype_comparison",
        {}
    )

    row_comparison = comparison_result.get(
        "row_comparison",
        {}
    )

    null_comparison = comparison_result.get(
        "null_comparison",
        {}
    )

    duplicate_comparison = comparison_result.get(
        "duplicate_comparison",
        {}
    )

    value_comparison = comparison_result.get(
        "value_comparison",
        {}
    )

    # ------------------------------------------
    # ADDED COLUMNS
    # ------------------------------------------

    added_columns = column_comparison.get(
        "added_columns",
        []
    )

    if added_columns:

        findings.append(
            create_comparison_finding(
                check_name="COLUMN_ADDITION",
                status="WARNING",
                message="New columns were detected.",
                details={
                    "added_columns": added_columns
                }
            )
        )

    # ------------------------------------------
    # REMOVED COLUMNS
    # ------------------------------------------

    removed_columns = column_comparison.get(
        "removed_columns",
        []
    )

    if removed_columns:

        findings.append(
            create_comparison_finding(
                check_name="COLUMN_REMOVAL",
                status="WARNING",
                message=(
                    "Previously existing columns are missing "
                    "from the current snapshot."
                ),
                details={
                    "removed_columns": removed_columns
                }
            )
        )

    # ------------------------------------------
    # COLUMN NAME CASE CHANGES
    # ------------------------------------------

    renamed_case_columns = column_comparison.get(
        "renamed_case_columns",
        []
    )

    if renamed_case_columns:

        findings.append(
            create_comparison_finding(
                check_name="COLUMN_NAME_CHANGE",
                status="WARNING",
                message="Column naming changes were detected.",
                details={
                    "renamed_case_columns": renamed_case_columns
                }
            )
        )

    # ------------------------------------------
    # DATA TYPE CHANGES
    # ------------------------------------------

    datatype_changes = datatype_comparison.get(
        "changes",
        []
    )

    if datatype_changes:

        findings.append(
            create_comparison_finding(
                check_name="DATA_TYPE_CHANGE",
                status="WARNING",
                message="Data type changes were detected.",
                details={
                    "changes": datatype_changes
                }
            )
        )

    # ------------------------------------------
    # ROW COUNT CHANGES
    # ------------------------------------------

    row_difference = row_comparison.get(
        "difference",
        0
    )

    if row_difference != 0:

        findings.append(
            create_comparison_finding(
                check_name="ROW_COUNT_CHANGE",
                status="WARNING",
                message="The number of rows has changed.",
                details=row_comparison
            )
        )

    # ------------------------------------------
    # NULL COUNT CHANGES
    # ------------------------------------------

    null_changes = null_comparison.get(
        "changed_columns",
        []
    )

    if null_changes:

        findings.append(
            create_comparison_finding(
                check_name="NULL_COUNT_CHANGE",
                status="WARNING",
                message="Null-count changes were detected.",
                details={
                    "previous_total_nulls": (
                        null_comparison.get(
                            "previous_total_nulls",
                            0
                        )
                    ),
                    "current_total_nulls": (
                        null_comparison.get(
                            "current_total_nulls",
                            0
                        )
                    ),
                    "changed_columns": null_changes
                }
            )
        )

    # ------------------------------------------
    # DUPLICATE COUNT CHANGES
    # ------------------------------------------

    duplicate_difference = duplicate_comparison.get(
        "difference",
        0
    )

    if duplicate_difference != 0:

        findings.append(
            create_comparison_finding(
                check_name="DUPLICATE_COUNT_CHANGE",
                status="WARNING",
                message="Duplicate record counts have changed.",
                details=duplicate_comparison
            )
        )

    # ------------------------------------------
    # INSERTED RECORDS
    # ------------------------------------------

    inserted_records = value_comparison.get(
        "inserted_records"
    )

    if inserted_records is not None and inserted_records > 0:

        findings.append(
            create_comparison_finding(
                check_name="INSERTED_RECORDS",
                status="WARNING",
                message=(
                    f"{inserted_records} new records were detected."
                ),
                details={
                    "inserted_records": inserted_records
                }
            )
        )

    # ------------------------------------------
    # DELETED RECORDS
    # ------------------------------------------

    deleted_records = value_comparison.get(
        "deleted_records"
    )

    if deleted_records is not None and deleted_records > 0:

        findings.append(
            create_comparison_finding(
                check_name="DELETED_RECORDS",
                status="WARNING",
                message=(
                    f"{deleted_records} records were removed."
                ),
                details={
                    "deleted_records": deleted_records
                }
            )
        )

    # ------------------------------------------
    # MODIFIED RECORDS
    # ------------------------------------------

    modified_records = value_comparison.get(
        "modified_records"
    )

    if modified_records is not None and modified_records > 0:

        findings.append(
            create_comparison_finding(
                check_name="MODIFIED_RECORDS",
                status="WARNING",
                message=(
                    f"{modified_records} records contain "
                    "changed field values."
                ),
                details=value_comparison
            )
        )

    return findings


# ==================================================
# 5. BUILD BUSINESS KEY APPROVAL REQUEST
# ==================================================

def build_business_key_approval_request(value_comparison):
    """
    Prepare structured information for the future LLM.

    The LLM will recommend a possible business key.
    The analyst must approve it before record comparison.
    """

    reason_code = value_comparison.get(
        "reason_code",
        "BUSINESS_KEY_MISSING"
    )

    return {
        "approval_type": "BUSINESS_KEY",
        "reason_code": reason_code,
        "message": value_comparison.get(
            "message",
            "Business key review is required."
        ),
        "candidate_columns": value_comparison.get(
            "candidate_columns",
            []
        ),
        "key_columns": value_comparison.get(
            "key_columns",
            []
        ),
        "llm_recommendation_required": True,
        "analyst_approval_required": True,
        "approved": False
    }


# ==================================================
# 6. MAIN COMPARISON AGENT
# ==================================================

def comparison_agent(state):
    """
    Comparison Agent responsibilities:

    1. Validate current and previous snapshots.
    2. Verify logical dataset identity.
    3. Compare schema, datatypes, row counts,
       null counts and duplicate counts.
    4. Compare inserted, deleted and modified records
       when an approved business key is available.
    5. Request LLM recommendation and analyst approval
       when the business key is missing or invalid.
    6. Pass completed comparison findings to impact analysis.

    This agent does not modify snapshot data.
    """

    try:

        # ------------------------------------------
        # STEP 1: VALIDATE SNAPSHOT INPUTS
        # ------------------------------------------

        previous_snapshot_id, current_snapshot_id = (
            validate_comparison_inputs(state)
        )

        dataset_id = state.get(
            "dataset_id"
        )

        if not dataset_id:
            raise ValueError(
                "Dataset ID is required for comparison."
            )

        expected_source_table = state.get(
            "table_name"
        )

        if not expected_source_table:
            expected_source_table = state.get(
                "source_name"
            )

        # ------------------------------------------
        # STEP 2: VALIDATE SNAPSHOT INFORMATION
        # ------------------------------------------

        snapshot_information = validate_snapshot_dataset(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            expected_dataset_id=dataset_id,
            expected_source_table=expected_source_table
        )

        # ------------------------------------------
        # STEP 3: HANDLE FIRST SNAPSHOT
        # ------------------------------------------

        if not previous_snapshot_id:

            first_snapshot_result = {
                "status": "FIRST_SNAPSHOT",
                "message": (
                    "This is the first snapshot of the dataset. "
                    "There is no previous approved snapshot "
                    "available for comparison."
                ),
                "dataset_id": dataset_id,
                "current_snapshot_id": current_snapshot_id,
                "source_table": snapshot_information[
                    "source_table"
                ]
            }

            first_finding = create_comparison_finding(
                check_name="INITIAL_SNAPSHOT",
                status="WARNING",
                message=(
                    "Initial dataset version recorded. "
                    "Future versions will be compared against "
                    "an approved baseline."
                ),
                details=first_snapshot_result
            )

            existing_findings = state.get(
                "findings",
                []
            ) or []

            return {
                "comparison_results": first_snapshot_result,
                "comparison_status": "FIRST_SNAPSHOT",
                "comparison_findings": [first_finding],
                "findings": existing_findings + [first_finding],
                "snapshot_status": "COMPARED",
                "approval_required": False,
                "approval_type": None,
                "approval_status": "NOT_REQUIRED",
                "workflow_status": "IN_PROGRESS",
                "current_agent": "COMPARISON_AGENT",
                "next_agent": "IMPACT_AGENT",
                "errors": []
            }

        # ------------------------------------------
        # STEP 4: GET APPROVED BUSINESS KEY
        # ------------------------------------------

        key_columns = state.get(
            "approved_business_key"
        )

        # ------------------------------------------
        # STEP 5: COMPARE SNAPSHOTS
        # ------------------------------------------

        comparison_result = compare_snapshot_versions(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            key_columns=key_columns
        )

        # ------------------------------------------
        # STEP 6: BUILD COMPARISON FINDINGS
        # ------------------------------------------

        comparison_findings = build_comparison_findings(
            comparison_result
        )

        # ------------------------------------------
        # STEP 7: CHECK BUSINESS KEY STATUS
        # ------------------------------------------

        value_comparison = comparison_result.get(
            "value_comparison",
            {}
        )

        if value_comparison.get("status") == "REVIEW_REQUIRED":

            approval_request = build_business_key_approval_request(
                value_comparison
            )

            review_finding = create_comparison_finding(
                check_name="BUSINESS_KEY_REVIEW",
                status="REVIEW_REQUIRED",
                message=approval_request["message"],
                details=approval_request
            )

            comparison_findings.append(review_finding)

            existing_findings = state.get(
                "findings",
                []
            ) or []

            return {
                "comparison_results": comparison_result,
                "comparison_status": "REVIEW_REQUIRED",
                "comparison_findings": comparison_findings,
                "findings": existing_findings + comparison_findings,

                "approval_required": True,
                "approval_type": "BUSINESS_KEY",
                "approval_status": "PENDING",
                "approval_request": approval_request,

                "approval_message": (
                    "The business key is missing or invalid. "
                    "The LLM must recommend a suitable key, "
                    "and the analyst must approve it before "
                    "record-level comparison can continue."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "COMPARISON_AGENT",
                "next_agent": "HUMAN_REVIEW",
                "errors": []
            }

        # ------------------------------------------
        # STEP 8: HANDLE EMPTY DATASETS
        # ------------------------------------------

        if comparison_result.get("status") == "EMPTY_DATASETS":

            comparison_findings.append(
                create_comparison_finding(
                    check_name="EMPTY_DATASETS",
                    status="WARNING",
                    message=(
                        "Both snapshot versions are empty. "
                        "Record-level comparison was not possible."
                    ),
                    details=comparison_result
                )
            )

        # ------------------------------------------
        # STEP 9: FINAL COMPARISON STATUS
        # ------------------------------------------

        comparison_status = comparison_result.get(
            "status",
            "UNKNOWN"
        )

        existing_findings = state.get(
            "findings",
            []
        ) or []

        all_findings = (
            existing_findings + comparison_findings
        )

        # ------------------------------------------
        # STEP 10: RETURN RESULTS
        # ------------------------------------------

        return {
            "comparison_results": comparison_result,
            "comparison_status": comparison_status,
            "comparison_findings": comparison_findings,
            "findings": all_findings,

            "snapshot_status": "COMPARED",
            "approval_required": False,
            "approval_type": None,
            "approval_status": "NOT_REQUIRED",

            "workflow_status": "IN_PROGRESS",
            "current_agent": "COMPARISON_AGENT",
            "next_agent": "IMPACT_AGENT",
            "errors": []
        }

    except Exception as error:

        return {
            "comparison_status": "FAILED",
            "comparison_results": {},
            "comparison_findings": [],
            "workflow_status": "FAILED",
            "current_agent": "COMPARISON_AGENT",
            "next_agent": None,
            "errors": [
                f"Comparison Agent Error: {str(error)}"
            ]
        }
