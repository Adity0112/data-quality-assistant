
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
# 8. HELPERS: DATA SOURCE DETECTION
# ============================================================

def is_dataframe_dataset(state):

    return (
        isinstance(state.get("incoming_data"), pd.DataFrame)
        or isinstance(state.get("standardized_data"), pd.DataFrame)
    )


def is_databricks_dataset(state):

    source_type = str(
        state.get("source_type") or ""
    ).upper()

    data_ref = (
        state.get("data_ref")
        or state.get("full_table_name")
        or state.get("current_snapshot_table")
    )

    return (
        source_type in {"DATABRICKS", "DATABRICKS_TABLE"}
        or bool(data_ref)
    )


# ============================================================
# 9. MAIN QUALITY AGENT
# ============================================================

def quality_agent(state: WorkflowState) -> dict:
    """
    Quality Agent.

    File uploads:
        Perform local Pandas value validation.

    Databricks:
        Perform snapshot-based SQL validation when snapshot IDs
        are available. Do not load the complete Databricks table
        into Pandas.

    Routing:
        Explicitly route to BUSINESS_KEY_AGENT after quality
        validation so the supervisor cannot repeatedly execute
        this node using stale next_agent state.
    """

    print("\n" + "=" * 60)
    print("QUALITY AGENT STARTED")
    print("=" * 60)

    findings = []

    # --------------------------------------------------------
    # 1. SNAPSHOT INFORMATION
    # --------------------------------------------------------

    current_snapshot_id = (
        state.get("current_snapshot_id")
        or state.get("snapshot_id")
    )

    previous_snapshot_id = (
        state.get("previous_snapshot_id")
        or state.get("previous_approved_snapshot_id")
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
            "quality_results": {
                "status": "PENDING_APPROVAL",
                "findings": [],
            },
            "findings": [],
            "current_agent": "QUALITY_AGENT",
            "next_agent": "",
            "workflow_status": "WAITING_FOR_APPROVAL",
        }

    # --------------------------------------------------------
    # 3. IDENTIFY DATA SOURCE
    # --------------------------------------------------------

    is_dataframe = is_dataframe_dataset(state)
    is_databricks = is_databricks_dataset(state)

    incoming_data = state.get("incoming_data")
    standardized_data = state.get("standardized_data")

    mapping_result = state.get("mapping_result") or {}

    approved_schema = (
        state.get("previous_approved_schema")
        or state.get("baseline_schema")
        or []
    )

    print("\n[QUALITY DEBUG]")
    print("Source type:", state.get("source_type"))
    print("Dataset ID:", state.get("dataset_id"))
    print("Data reference:", state.get("data_ref"))
    print("Current snapshot ID:", current_snapshot_id)
    print("Previous snapshot ID:", previous_snapshot_id)
    print("DataFrame available:", is_dataframe)
    print("Databricks dataset:", is_databricks)
    print("Mapping available:", bool(mapping_result))

    # --------------------------------------------------------
    # 4. NULL AND DUPLICATE VALIDATION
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

    elif is_databricks:

        findings.append(
            create_finding(
                "SNAPSHOT_CHECKS",
                "WARNING",
                (
                    "Null and duplicate checks were skipped because "
                    "a current snapshot ID is not available yet."
                ),
                details={
                    "dataset_id": state.get("dataset_id"),
                    "data_ref": state.get("data_ref"),
                },
            )
        )

    elif not is_dataframe:

        findings.append(
            create_finding(
                "SNAPSHOT_CHECKS",
                "WARNING",
                (
                    "Null and duplicate checks were skipped because "
                    "neither a snapshot ID nor a supported dataset "
                    "reference is available."
                ),
            )
        )

    # --------------------------------------------------------
    # 5. SCHEMA AND DATATYPE COMPARISON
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
    # 6. VALUE VALIDATION
    # --------------------------------------------------------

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
                        "schema or confirmed column mapping is unavailable."
                    ),
                )
            )

    elif is_databricks:

        print("\nRunning Databricks SQL value validation...")

        if (
            previous_snapshot_id
            and current_snapshot_id
            and mapping_result
        ):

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
                    "WARNING",
                    (
                        "Databricks value validation was skipped because "
                        "the required current snapshot, previous approved "
                        "snapshot, or confirmed mapping is unavailable."
                    ),
                    details={
                        "current_snapshot_id": current_snapshot_id,
                        "previous_snapshot_id": previous_snapshot_id,
                        "mapping_available": bool(mapping_result),
                        "data_ref": state.get("data_ref"),
                    },
                )
            )

    else:

        findings.append(
            create_finding(
                "VALUE_VALIDATION",
                "WARNING",
                (
                    "No supported DataFrame or Databricks dataset "
                    "reference was found."
                ),
            )
        )

    # --------------------------------------------------------
    # 7. CALCULATE OVERALL STATUS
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
    # 8. PRINT RESULTS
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
    # 9. EXPLICIT WORKFLOW ROUTING
    # --------------------------------------------------------

    # Quality findings, including warnings and validation failures,
    # are passed to downstream agents for business-key discovery
    # and final reporting. A failed data-quality check does not
    # itself mean that the entire workflow execution has crashed.

    next_agent = "BUSINESS_KEY_AGENT"
    workflow_status = "IN_PROGRESS"

    # --------------------------------------------------------
    # 10. RETURN COMPLETE STATE UPDATE
    # --------------------------------------------------------

    return {
        "quality_findings": findings,
        "quality_status": overall_status,

        # Keep the findings available to downstream agents.
        "findings": findings,

        "quality_results": {
            "status": overall_status,
            "findings": [
                finding.model_dump()
                for finding in findings
            ],
        },

        # Explicit routing prevents stale state from routing
        # repeatedly back to QUALITY_AGENT.
        "current_agent": "QUALITY_AGENT",
        "next_agent": next_agent,
        "workflow_status": workflow_status,
    }
