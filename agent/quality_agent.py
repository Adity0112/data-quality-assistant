
import pandas as pd

from agent.state import WorkflowState, AgentFinding

from pipeline.null_duplicate_check import (
    check_null_values,
    check_duplicates,
)

from pipeline.datatypecheck import (
    run_datatype_check,
    validate_dataset_values,
    validate_snapshot_values_sql,
)

from pipeline.schema_check import run_schema_check


# ============================================================
# 1. HELPER: CREATE FINDINGS
# ============================================================

def create_finding(
    check_name,
    status,
    message,
    details=None,
):
    return AgentFinding(
        check_name=check_name,
        status=status,
        message=message,
        details=details or {},
    )


# ============================================================
# 2. NULL CHECK
# ============================================================

def run_null_check(snapshot_id):

    result = check_null_values(snapshot_id)

    if not result:
        return create_finding(
            "NULL_CHECK",
            "WARNING",
            "Null check returned no result.",
        )

    null_results = result.get("null_results", [])

    total_nulls = sum(
        item.get("null_count", 0)
        for item in null_results
    )

    if result.get("has_null_values", False) or total_nulls > 0:
        status = "FAILED"
        message = f"Found {total_nulls} null values."
    else:
        status = "PASSED"
        message = "No null values found."

    return create_finding(
        "NULL_CHECK",
        status,
        message,
        details=result,
    )


# ============================================================
# 3. DUPLICATE CHECK
# ============================================================

def run_duplicate_check(snapshot_id):

    result = check_duplicates(snapshot_id)

    if not result:
        return create_finding(
            "DUPLICATE_CHECK",
            "WARNING",
            "Duplicate check returned no result.",
        )

    duplicate_count = result.get("duplicate_count", 0)

    if result.get("has_duplicates", False) or duplicate_count > 0:
        status = "FAILED"
        message = f"Found {duplicate_count} duplicate records."
    else:
        status = "PASSED"
        message = "No duplicate records found."

    return create_finding(
        "DUPLICATE_CHECK",
        status,
        message,
        details=result,
    )


# ============================================================
# 4. SCHEMA COMPARISON
# ============================================================

def run_schema_validation(
    previous_snapshot_id,
    current_snapshot_id,
):

    result = run_schema_check(
        previous_snapshot_id,
        current_snapshot_id,
    )

    if not result:
        return create_finding(
            "SCHEMA_CHECK",
            "WARNING",
            "Schema check returned no result.",
        )

    if result.get("has_schema_changes", False):
        status = "FAILED"
        message = "Schema changes detected."
    else:
        status = "PASSED"
        message = "No schema changes detected."

    return create_finding(
        "SCHEMA_CHECK",
        status,
        message,
        details=result,
    )


# ============================================================
# 5. DATATYPE COMPARISON
# ============================================================

def run_datatype_comparison(
    previous_snapshot_id,
    current_snapshot_id,
):

    result = run_datatype_check(
        previous_snapshot_id,
        current_snapshot_id,
    )

    if not result:
        return create_finding(
            "DATATYPE_COMPARISON",
            "WARNING",
            "Datatype comparison returned no result.",
        )

    has_changes = (
        result.get("has_datatype_changes", False)
        or result.get("has_type_changes", False)
    )

    if has_changes:
        status = "FAILED"
        message = "Datatype changes detected."
    else:
        status = "PASSED"
        message = "No datatype changes detected."

    return create_finding(
        "DATATYPE_COMPARISON",
        status,
        message,
        details=result,
    )


# ============================================================
# 6. PANDAS VALUE VALIDATION
# Only for uploaded files.
# ============================================================

def run_file_value_validation(
    df,
    approved_schema,
    mapping_result,
):

    result = validate_dataset_values(
        df=df,
        approved_schema=approved_schema,
        mapping_result=mapping_result,
        max_invalid_samples=20,
    )

    review_required = result.get("review_required", False)
    invalid_count = result.get("total_invalid_values", 0)

    if review_required:
        status = "REVIEW_REQUIRED"
        message = (
            "Some values require analyst confirmation. "
            "Ambiguous formats were not automatically converted."
        )

    elif invalid_count > 0:
        status = "FAILED"
        message = f"Found {invalid_count} invalid values."

    else:
        status = "PASSED"
        message = "Value validation passed."

    return create_finding(
        "VALUE_VALIDATION",
        status,
        message,
        details=result,
    )


# ============================================================
# 7. DATABRICKS SQL VALUE VALIDATION
# Full-table validation executes inside Databricks.
# ============================================================

def run_databricks_value_validation(
    previous_snapshot_id,
    current_snapshot_id,
    mapping_result,
):

    result = validate_snapshot_values_sql(
        previous_snapshot_id=previous_snapshot_id,
        current_snapshot_id=current_snapshot_id,
        mapping_result=mapping_result,
        max_invalid_samples=20,
    )

    if not result:
        return create_finding(
            "VALUE_VALIDATION",
            "WARNING",
            "Databricks value validation returned no result.",
        )

    review_required = result.get("review_required", False)
    invalid_count = result.get("total_invalid_values", 0)

    if review_required:
        status = "REVIEW_REQUIRED"
        message = (
            "Some values require analyst confirmation. "
            "Ambiguous formats were not automatically converted."
        )

    elif invalid_count > 0:
        status = "FAILED"
        message = f"Found {invalid_count} invalid values."

    else:
        status = "PASSED"
        message = "Databricks value validation passed."

    return create_finding(
        "VALUE_VALIDATION",
        status,
        message,
        details=result,
    )


# ============================================================
# 8. MAIN QUALITY AGENT
# ============================================================

def quality_agent(state: WorkflowState) -> dict:
    """
    Quality Agent:

    1. Null validation.
    2. Duplicate validation.
    3. Schema comparison.
    4. Datatype comparison.
    5. Value validation.

    Databricks:
        Full-table validation runs inside Databricks SQL.
        Python receives aggregate results and limited samples.

    File uploads:
        Pandas validation runs locally.
    """

    print("\n" + "=" * 60)
    print("QUALITY AGENT STARTED")
    print("=" * 60)

    findings = []

    # --------------------------------------------------------
    # 1. GET SNAPSHOT INFORMATION
    # --------------------------------------------------------

    current_snapshot_id = state.get("current_snapshot_id")
    previous_snapshot_id = state.get("previous_snapshot_id")

    if not current_snapshot_id:
        current_snapshot_id = state.get("snapshot_id")

    if not previous_snapshot_id:
        previous_snapshot_id = state.get(
            "previous_approved_snapshot_id"
        )

    # --------------------------------------------------------
    # 2. CHECK PENDING APPROVAL
    # --------------------------------------------------------

    approval_status = state.get("approval_status")

    if approval_status == "PENDING":
        print("Approval is pending. Quality checks skipped.")

        return {
            "quality_findings": [],
            "quality_status": "PENDING_APPROVAL",
        }

    # --------------------------------------------------------
    # 3. IDENTIFY DATA SOURCE
    # --------------------------------------------------------

    incoming_data = state.get("incoming_data")
    standardized_data = state.get("standardized_data")

    is_dataframe = (
        isinstance(incoming_data, pd.DataFrame)
        or isinstance(standardized_data, pd.DataFrame)
    )

    is_databricks_dataset = (
        not is_dataframe
        and bool(current_snapshot_id)
    )

    # --------------------------------------------------------
    # 4. NULL VALIDATION
    # --------------------------------------------------------

    if current_snapshot_id:

        print("\nRunning null validation...")

        try:
            findings.append(
                run_null_check(current_snapshot_id)
            )

        except Exception as exc:
            findings.append(
                create_finding(
                    "NULL_CHECK",
                    "WARNING",
                    f"Null validation error: {str(exc)}",
                )
            )

    # --------------------------------------------------------
    # 5. DUPLICATE VALIDATION
    # --------------------------------------------------------

    if current_snapshot_id:

        print("\nRunning duplicate validation...")

        try:
            findings.append(
                run_duplicate_check(current_snapshot_id)
            )

        except Exception as exc:
            findings.append(
                create_finding(
                    "DUPLICATE_CHECK",
                    "WARNING",
                    f"Duplicate validation error: {str(exc)}",
                )
            )

    # --------------------------------------------------------
    # 6. SCHEMA AND DATATYPE COMPARISON
    # --------------------------------------------------------

    if previous_snapshot_id and current_snapshot_id:

        print("\nRunning schema comparison...")

        try:
            findings.append(
                run_schema_validation(
                    previous_snapshot_id,
                    current_snapshot_id,
                )
            )

        except Exception as exc:
            findings.append(
                create_finding(
                    "SCHEMA_CHECK",
                    "WARNING",
                    f"Schema comparison error: {str(exc)}",
                )
            )

        print("\nRunning datatype comparison...")

        try:
            findings.append(
                run_datatype_comparison(
                    previous_snapshot_id,
                    current_snapshot_id,
                )
            )

        except Exception as exc:
            findings.append(
                create_finding(
                    "DATATYPE_COMPARISON",
                    "WARNING",
                    f"Datatype comparison error: {str(exc)}",
                )
            )

    # --------------------------------------------------------
    # 7. VALUE VALIDATION
    # --------------------------------------------------------

    mapping_result = state.get("mapping_result") or {}
    approved_schema = state.get("previous_approved_schema") or {}

    if is_dataframe:

        print("\nRunning local Pandas value validation...")

        df = (
            standardized_data
            if isinstance(standardized_data, pd.DataFrame)
            else incoming_data
        )

        if approved_schema and mapping_result:

            try:
                findings.append(
                    run_file_value_validation(
                        df=df,
                        approved_schema=approved_schema,
                        mapping_result=mapping_result,
                    )
                )

            except Exception as exc:
                findings.append(
                    create_finding(
                        "VALUE_VALIDATION",
                        "WARNING",
                        f"File value validation error: {str(exc)}",
                    )
                )

        else:
            findings.append(
                create_finding(
                    "VALUE_VALIDATION",
                    "REVIEW_REQUIRED",
                    (
                        "Value validation skipped because an approved "
                        "schema or column mapping is unavailable."
                    ),
                )
            )

    elif is_databricks_dataset:

        print("\nRunning Databricks SQL value validation...")

        if previous_snapshot_id and mapping_result:

            try:
                findings.append(
                    run_databricks_value_validation(
                        previous_snapshot_id=previous_snapshot_id,
                        current_snapshot_id=current_snapshot_id,
                        mapping_result=mapping_result,
                    )
                )

            except Exception as exc:
                findings.append(
                    create_finding(
                        "VALUE_VALIDATION",
                        "WARNING",
                        f"Databricks value validation error: {str(exc)}",
                    )
                )

        else:
            findings.append(
                create_finding(
                    "VALUE_VALIDATION",
                    "REVIEW_REQUIRED",
                    (
                        "Value validation skipped because the previous "
                        "approved snapshot or confirmed column mapping "
                        "is unavailable."
                    ),
                )
            )

    else:
        findings.append(
            create_finding(
                "VALUE_VALIDATION",
                "WARNING",
                "No supported dataset or snapshot was found.",
            )
        )

    # --------------------------------------------------------
    # 8. CALCULATE OVERALL STATUS
    # --------------------------------------------------------

    statuses = [
        finding.status
        for finding in findings
    ]

    if "FAILED" in statuses:
        overall_status = "ISSUES_FOUND"

    elif "REVIEW_REQUIRED" in statuses:
        overall_status = "REVIEW_REQUIRED"

    elif "WARNING" in statuses:
        overall_status = "WARNING"

    elif statuses and all(
        status == "PASSED"
        for status in statuses
    ):
        overall_status = "PASSED"

    else:
        overall_status = "NOT_VALIDATED"

    # --------------------------------------------------------
    # 9. PRINT RESULTS
    # --------------------------------------------------------

    print("\n" + "=" * 60)
    print("QUALITY VALIDATION RESULTS")
    print("=" * 60)

    for finding in findings:
        print(
            f"{finding.check_name}: "
            f"{finding.status} - {finding.message}"
        )

    print("\nOverall Status:", overall_status)
    print("=" * 60)

    # --------------------------------------------------------
    # 10. RETURN STATE UPDATE
    # --------------------------------------------------------

    return {
        "quality_findings": findings,
        "quality_status": overall_status,
    }
