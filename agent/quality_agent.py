
from pipeline.null_duplicate_check import (
    check_null_values,
    check_duplicates
)

from pipeline.datatypecheck import (
    run_datatype_check,
    validate_dataset_values
)

from pipeline.schema_check import (
    run_schema_check
)

from agent.state import (
    WorkflowState,
    AgentFinding
)

import pandas as pd


# ==================================================
# 1. HELPER: CREATE FINDINGS
# ==================================================

def create_finding(
    check_name,
    status,
    message,
    details=None
):
    return AgentFinding(
        check_name=check_name,
        status=status,
        message=message,
        details=details or {}
    )


# ==================================================
# 2. HELPER: NORMALIZE APPROVED SCHEMA
# ==================================================

def normalize_approved_schema(approved_schema):
    """
    Convert approved schema into the list format
    required by validate_dataset_values().

    Supported formats:

    1. Dictionary:
       {"queue": "string", "priority": "string"}

    2. List of dictionaries:
       [{"column_name": "queue", "data_type": "string"}]

    3. Dictionary containing a columns list.
    """

    if approved_schema is None:
        return []

    # Already a list
    if isinstance(approved_schema, list):

        normalized_schema = []

        for item in approved_schema:

            if isinstance(item, str):

                normalized_schema.append({
                    "column_name": item,
                    "data_type": "unknown"
                })

            elif isinstance(item, dict):

                name = item.get(
                    "original_name",
                    item.get(
                        "column_name",
                        item.get("name")
                    )
                )

                if name is None:
                    raise ValueError(
                        "Approved schema column name is missing"
                    )

                data_type = item.get(
                    "data_type",
                    item.get("dtype", "unknown")
                )

                normalized_schema.append({
                    "column_name": str(name),
                    "data_type": str(data_type)
                })

            else:
                raise TypeError(
                    "Approved schema list must contain "
                    "strings or dictionaries"
                )

        return normalized_schema

    # Dictionary format
    if isinstance(approved_schema, dict):

        # Nested columns format
        if isinstance(approved_schema.get("columns"), list):
            return normalize_approved_schema(
                approved_schema["columns"]
            )

        normalized_schema = []

        for column_name, column_info in approved_schema.items():

            if isinstance(column_info, dict):

                data_type = column_info.get(
                    "data_type",
                    column_info.get("dtype", "unknown")
                )

                name = column_info.get(
                    "column_name",
                    column_info.get(
                        "original_name",
                        column_name
                    )
                )

            else:

                name = column_name
                data_type = column_info

            normalized_schema.append({
                "column_name": str(name),
                "data_type": str(data_type)
            })

        return normalized_schema

    raise TypeError(
        "Unsupported approved schema format: "
        f"{type(approved_schema).__name__}"
    )


# ==================================================
# 3. NULL VALUE CHECK
# ==================================================

def run_null_check(snapshot_id):

    result = check_null_values(snapshot_id)

    has_nulls = result.get("has_null_values", False)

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
# 4. DUPLICATE CHECK
# ==================================================

def run_duplicate_check(snapshot_id):

    result = check_duplicates(snapshot_id)

    has_duplicates = result.get("has_duplicates", False)
    duplicate_count = result.get("duplicate_count", 0)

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

    has_changes = result.get("has_schema_changes", False)

    if has_changes:
        finding = create_finding(
            check_name="SCHEMA_CHECK",
            status="WARNING",
            message=(
                "Schema changes were detected. "
                "The changes are recorded for review."
            ),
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
# 6. DATA TYPE COMPARISON
# ==================================================

def run_datatype_validation(
    previous_snapshot_id,
    current_snapshot_id
):

    result = run_datatype_check(
        previous_snapshot_id,
        current_snapshot_id
    )

    has_changes = result.get("has_datatype_changes", False)

    if has_changes:
        finding = create_finding(
            check_name="DATATYPE_COMPARISON",
            status="WARNING",
            message=(
                "Data type or column changes were detected "
                "between the snapshots."
            ),
            details=result
        )
    else:
        finding = create_finding(
            check_name="DATATYPE_COMPARISON",
            status="PASSED",
            message="No data type changes were detected.",
            details=result
        )

    return result, finding


# ==================================================
# 7. DATA VALUE VALIDATION
# ==================================================

def run_value_validation(
    incoming_data,
    approved_schema,
    mapping_result
):
    """
    Validate incoming values against the previous
    approved schema.

    This function does not modify or convert the data.
    """

    if not isinstance(incoming_data, pd.DataFrame):
        raise TypeError(
            "Incoming data must be a Pandas DataFrame."
        )

    normalized_schema = normalize_approved_schema(
        approved_schema
    )

    result = validate_dataset_values(
        df=incoming_data,
        approved_schema=normalized_schema,
        mapping_result=mapping_result
    )

    status = result.get("status", "UNKNOWN")

    if status == "REVIEW_REQUIRED":
        finding_status = "REVIEW_REQUIRED"
        message = (
            "Some values require analyst review, "
            "including potentially ambiguous date values."
        )

    elif status == "ISSUES_FOUND":
        finding_status = "FAILED"
        message = (
            "Values were found that do not match "
            "the previous approved data types."
        )

    elif status == "PASSED":
        finding_status = "PASSED"
        message = (
            "Incoming values match the previous "
            "approved data types."
        )

    else:
        finding_status = "WARNING"
        message = (
            "Data value validation returned an unknown status."
        )

    finding = create_finding(
        check_name="DATA_VALUE_VALIDATION",
        status=finding_status,
        message=message,
        details=result
    )

    return result, finding


# ==================================================
# 8. MAIN QUALITY AGENT
# ==================================================

def quality_agent(state: WorkflowState):
    """
    Quality Agent responsibilities:

    1. Check null values.
    2. Check duplicate records.
    3. Compare snapshot schemas.
    4. Compare data types.
    5. Validate values against the previous approved schema.
    6. Collect findings.
    7. Return combined quality results.

    Schema changes are reported, not automatically rejected.
    """

    try:

        current_snapshot_id = state.get(
            "current_snapshot_id"
        )

        previous_snapshot_id = state.get(
            "previous_approved_snapshot_id"
        )

        # ------------------------------------------
        # STEP 1: APPROVAL CHECKS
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

        # ------------------------------------------
        # STEP 2: SNAPSHOT VALIDATION
        # ------------------------------------------

        if not current_snapshot_id:
            raise ValueError(
                "Current snapshot ID is required "
                "before quality checks can run."
            )

        findings = []
        quality_results = {}

        # ------------------------------------------
        # STEP 3: NULL CHECK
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
        # STEP 5: COMPARE WITH PREVIOUS SNAPSHOT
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
                    "for schema comparison."
                )
            }

            quality_results["datatype_check"] = {
                "status": "SKIPPED",
                "message": (
                    "No previous approved snapshot is available "
                    "for data type comparison."
                )
            }

        # ------------------------------------------
        # STEP 6: NORMALIZE PREVIOUS APPROVED SCHEMA
        # ------------------------------------------

        raw_approved_schema = state.get(
            "previous_approved_schema"
        )

        approved_schema = normalize_approved_schema(
            raw_approved_schema
        )

        mapping_result = state.get(
            "mapping_result"
        )

        # ------------------------------------------
        # STEP 7: VALIDATE VALUES AGAINST OLD SCHEMA
        # ------------------------------------------

        if (
            previous_snapshot_id
            and approved_schema
            and isinstance(mapping_result, dict)
            and isinstance(mapping_result.get("mappings"), list)
        ):

            incoming_data = state.get("incoming_data")

            if incoming_data is None:
                incoming_data = state.get("standardized_data")

            if isinstance(incoming_data, pd.DataFrame):

                value_result, value_finding = (
                    run_value_validation(
                        incoming_data,
                        approved_schema,
                        mapping_result
                    )
                )

                quality_results["value_validation"] = value_result
                findings.append(value_finding)

            else:

                quality_results["value_validation"] = {
                    "status": "SKIPPED",
                    "message": (
                        "Incoming DataFrame is unavailable "
                        "for value validation."
                    )
                }

        else:

            quality_results["value_validation"] = {
                "status": "SKIPPED",
                "message": (
                    "Previous approved schema or confirmed "
                    "column mappings are unavailable."
                )
            }

        # ------------------------------------------
        # STEP 8: INCLUDE SCHEMA MAPPING SUMMARY
        # ------------------------------------------

        normalization_result = state.get(
            "normalization_result"
        )

        if normalization_result:

            quality_results["mapping_validation"] = (
                normalization_result
            )

        # ------------------------------------------
        # STEP 9: CALCULATE OVERALL STATUS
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

        if failed_checks or warning_checks:
            validation_status = "ISSUES_FOUND"
        else:
            validation_status = "PASSED"

        # ------------------------------------------
        # STEP 10: SUMMARY
        # ------------------------------------------

        passed_count = sum(
            finding.status == "PASSED"
            for finding in findings
        )

        quality_results["overall_status"] = validation_status
        quality_results["total_checks"] = len(findings)
        quality_results["passed_checks"] = passed_count
        quality_results["failed_checks"] = len(failed_checks)
        quality_results["warning_checks"] = len(warning_checks)

        # ------------------------------------------
        # STEP 11: RETURN RESULTS
        # ------------------------------------------

        return {
            "quality_results": quality_results,
            "findings": findings,
            "validation_status": validation_status,
            "workflow_status": "IN_PROGRESS",
            "current_agent": "QUALITY_AGENT",
            "next_agent": "COMPARISON_AGENT",
            "errors": []
        }

    except Exception as error:

        return {
            "validation_status": "FAILED",
            "workflow_status": "FAILED",
            "current_agent": "QUALITY_AGENT",
            "next_agent": "QUALITY_AGENT",
            "errors": [str(error)]
        }
