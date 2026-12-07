
from pipeline.null_duplicate_check import (
    check_null_values,
    check_duplicates
)

from pipeline.datatypecheck import (
    run_datatype_check
)

from pipeline.schema_check import (
    run_schema_check
)

from agent.state import (
    WorkflowState,
    AgentFinding
)


# ==================================================
# 1. HELPER: CREATE FINDINGS
# ==================================================

def create_finding(
    check_name,
    status,
    message,
    details=None
):
    """
    Create a consistent finding for the workflow.
    """

    return AgentFinding(
        check_name=check_name,
        status=status,
        message=message,
        details=details or {}
    )


# ==================================================
# 2. NULL VALUE CHECK
# ==================================================

def run_null_check(snapshot_id):

    result = check_null_values(snapshot_id)

    has_nulls = result.get(
        "has_null_values",
        False
    )

    null_results = result.get(
        "null_results",
        []
    )

    if has_nulls:

        finding = create_finding(
            check_name="NULL_VALUE_CHECK",
            status="WARNING",
            message="Null values were found in the dataset.",
            details=result
        )

    else:

        finding = create_finding(
            check_name="NULL_VALUE_CHECK",
            status="PASSED",
            message="No null values were found.",
            details=result
        )

    return result, finding


# ==================================================
# 3. DUPLICATE CHECK
# ==================================================

def run_duplicate_check(snapshot_id):

    result = check_duplicates(snapshot_id)

    has_duplicates = result.get(
        "has_duplicates",
        False
    )

    duplicate_count = result.get(
        "duplicate_count",
        0
    )

    if has_duplicates:

        finding = create_finding(
            check_name="DUPLICATE_CHECK",
            status="FAILED",
            message=(
                f"{duplicate_count} duplicate records "
                "were found in the dataset."
            ),
            details=result
        )

    else:

        finding = create_finding(
            check_name="DUPLICATE_CHECK",
            status="PASSED",
            message="No duplicate records were found.",
            details=result
        )

    return result, finding


# ==================================================
# 4. DATA TYPE COMPARISON
# ==================================================

def run_datatype_validation(
    previous_snapshot_id,
    current_snapshot_id
):

    result = run_datatype_check(
        previous_snapshot_id,
        current_snapshot_id
    )

    has_issues = result.get(
        "has_datatype_issues",
        False
    )

    datatype_changes = result.get(
        "datatype_changes",
        []
    )

    if has_issues:

        finding = create_finding(
            check_name="DATATYPE_CHECK",
            status="FAILED",
            message="Data type changes or issues were detected.",
            details=result
        )

    else:

        finding = create_finding(
            check_name="DATATYPE_CHECK",
            status="PASSED",
            message="No data type issues were detected.",
            details=result
        )

    return result, finding


# ==================================================
# 5. SCHEMA COMPARISON
# ==================================================

def run_schema_validation(
    previous_snapshot_id,
    current_snapshot_id
):

    result = run_schema_check(
        previous_snapshot_id,
        current_snapshot_id
    )

    has_changes = result.get(
        "has_changes",
        False
    )

    if has_changes:

        finding = create_finding(
            check_name="SCHEMA_CHECK",
            status="WARNING",
            message="Schema changes were detected between snapshots.",
            details=result
        )

    else:

        finding = create_finding(
            check_name="SCHEMA_CHECK",
            status="PASSED",
            message="No schema changes were detected.",
            details=result
        )

    return result, finding


# ==================================================
# 6. MAIN QUALITY AGENT
# ==================================================

def quality_agent(state: WorkflowState):
    """
    Quality Agent.

    Responsibilities:

        1. Check null values.
        2. Check duplicate records.
        3. Compare data types.
        4. Compare schemas.
        5. Collect validation findings.
        6. Return a combined quality result.

    All validation logic is reused from pipeline modules.
    """

    try:

        current_snapshot_id = state.get(
            "current_snapshot_id"
        )

        previous_snapshot_id = state.get(
            "previous_approved_snapshot_id"
        )

        # ------------------------------------------
        # STEP 1: Validate required snapshot
        # ------------------------------------------

        if not current_snapshot_id:

            raise ValueError(
                "Current snapshot ID is required "
                "before quality checks can run."
            )

        # ------------------------------------------
        # STEP 2: Do not proceed during pending review
        # ------------------------------------------

        if state.get("mapping_approval_required"):

            return {
                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "QUALITY_AGENT",
                "next_agent": "HUMAN_REVIEW",
                "errors": []
            }

        if state.get("approval_status") == "PENDING":

            return {
                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "QUALITY_AGENT",
                "next_agent": "HUMAN_REVIEW",
                "errors": []
            }

        findings = []

        quality_results = {}

        # ------------------------------------------
        # STEP 3: NULL VALUE CHECK
        # ------------------------------------------

        null_result, null_finding = run_null_check(
            current_snapshot_id
        )

        quality_results["null_check"] = null_result

        findings.append(null_finding)

        # ------------------------------------------
        # STEP 4: DUPLICATE CHECK
        # ------------------------------------------

        duplicate_result, duplicate_finding = (
            run_duplicate_check(current_snapshot_id)
        )

        quality_results["duplicate_check"] = duplicate_result

        findings.append(duplicate_finding)

        # ------------------------------------------
        # STEP 5: SCHEMA AND DATA TYPE COMPARISON
        # ------------------------------------------

        if (
            previous_snapshot_id
            and previous_snapshot_id != current_snapshot_id
        ):

            schema_result, schema_finding = (
                run_schema_validation(
                    previous_snapshot_id,
                    current_snapshot_id
                )
            )

            quality_results["schema_check"] = schema_result

            findings.append(schema_finding)

            datatype_result, datatype_finding = (
                run_datatype_validation(
                    previous_snapshot_id,
                    current_snapshot_id
                )
            )

            quality_results["datatype_check"] = datatype_result

            findings.append(datatype_finding)

        else:

            quality_results["schema_check"] = {
                "status": "SKIPPED",
                "message": (
                    "No previous approved snapshot is available "
                    "for comparison."
                )
            }

            quality_results["datatype_check"] = {
                "status": "SKIPPED",
                "message": (
                    "Data type comparison requires a previous "
                    "approved snapshot."
                )
            }

        # ------------------------------------------
        # STEP 6: INCLUDE SCHEMA MAPPING VALIDATION
        # ------------------------------------------

        mapping_validation = state.get(
            "normalization_result"
        )

        if mapping_validation:

            quality_results["mapping_validation"] = (
                mapping_validation
            )

            mapping_status = mapping_validation.get(
                "status",
                "UNKNOWN"
            )

            if mapping_status in [
                "ISSUES_FOUND",
                "FAILED"
            ]:

                findings.append(
                    create_finding(
                        check_name="SCHEMA_MAPPING_VALIDATION",
                        status="WARNING",
                        message=(
                            "Schema mapping validation "
                            "reported changes or issues."
                        ),
                        details=mapping_validation
                    )
                )

        # ------------------------------------------
        # STEP 7: DETERMINE OVERALL QUALITY STATUS
        # ------------------------------------------

        failed_checks = [
            finding
            for finding in findings
            if finding.status == "FAILED"
        ]

        warning_checks = [
            finding
            for finding in findings
            if finding.status in [
                "WARNING",
                "REVIEW_REQUIRED"
            ]
        ]

        if failed_checks:

            validation_status = "ISSUES_FOUND"

        elif warning_checks:

            validation_status = "ISSUES_FOUND"

        else:

            validation_status = "PASSED"

        # ------------------------------------------
        # STEP 8: FINAL RESULTS
        # ------------------------------------------

        quality_results["overall_status"] = validation_status

        quality_results["total_checks"] = len(findings)

        quality_results["passed_checks"] = sum(
            finding.status == "PASSED"
            for finding in findings
        )

        quality_results["failed_checks"] = len(
            failed_checks
        )

        quality_results["warning_checks"] = len(
            warning_checks
        )

        return {
            "quality_results": quality_results,
            "findings": findings,
            "validation_status": validation_status,
            "workflow_status": "IN_PROGRESS",
            "current_agent": "QUALITY_AGENT",
            "next_agent": "COMPARISON_AGENT"
        }

    except Exception as error:

        return {
            "validation_status": "FAILED",
            "workflow_status": "FAILED",
            "current_agent": "QUALITY_AGENT",
            "errors": [
                str(error)
            ]
        }
