from pipeline.version_comparator import compare_snapshot_versions

from pipeline.snapshot_manager import (
    validate_snapshot_id,
    get_snapshot_info,
    validate_same_table_snapshots
)

from pipeline.ingestion import get_full_table_name

from pipeline.business_key_registry import invalidate_business_key


# ==================================================
# 1. SOURCE TABLE NORMALIZATION
# ==================================================

def normalize_source_table(source_table):
    """
    Normalize simple and fully qualified Databricks table names.
    """

    if not isinstance(source_table, str) or not source_table.strip():
        raise ValueError("Source table name is required.")

    parts = [
        part.strip().strip("`")
        for part in source_table.strip().split(".")
    ]

    if len(parts) == 1:
        full_name = get_full_table_name(parts[0])

        parts = [
            part.strip().strip("`")
            for part in full_name.split(".")
        ]

    if len(parts) != 3:
        raise ValueError(
            f"Invalid source table identifier: {source_table}"
        )

    return ".".join(parts).lower()


def source_tables_match(first_table, second_table):
    return (
        normalize_source_table(first_table)
        == normalize_source_table(second_table)
    )


# ==================================================
# 2. VALIDATE SNAPSHOT INPUTS
# ==================================================

def validate_comparison_inputs(state):

    current_snapshot_id = state.get("current_snapshot_id")

    previous_snapshot_id = (
        state.get("previous_approved_snapshot_id")
        or state.get("previous_snapshot_id")
    )

    if not current_snapshot_id:
        raise ValueError("Current snapshot ID is required.")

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
# 3. VALIDATE DATASET AND SNAPSHOT APPROVAL
# ==================================================

def validate_snapshot_dataset(
    previous_snapshot_id,
    current_snapshot_id,
    expected_dataset_id=None,
    expected_source_table=None
):

    current_info = get_snapshot_info(current_snapshot_id)

    if (
        expected_dataset_id
        and current_info["dataset_id"] != expected_dataset_id
    ):
        raise ValueError(
            "Current snapshot does not belong to the expected dataset."
        )

    current_status = str(
        current_info.get("approval_status", "")
    ).strip().upper()

    if current_status == "REJECTED":
        raise ValueError(
            "Current snapshot has been rejected."
        )

    # First snapshot: no previous baseline.
    if not previous_snapshot_id:
        return {
            "dataset_id": current_info["dataset_id"],
            "source_table": current_info["source_table"],
            "previous_snapshot": None,
            "current_snapshot": current_info
        }

    previous_info = get_snapshot_info(previous_snapshot_id)

    snapshot_information = validate_same_table_snapshots(
        previous_snapshot_id,
        current_snapshot_id
    )

    if (
        expected_dataset_id
        and snapshot_information["dataset_id"] != expected_dataset_id
    ):
        raise ValueError(
            "Snapshot dataset ID does not match the registered dataset."
        )

    # Dataset identity is enforced by dataset_id above. The staging
    # table name can legitimately differ between runs (for example,
    # when a file is loaded into a new staging table), so a different
    # source table name is reported but does not block comparison.
    for label, info in (
        ("Previous", previous_info),
        ("Current", current_info)
    ):
        try:
            names_match = (
                not expected_source_table
                or source_tables_match(
                    info["source_table"],
                    expected_source_table
                )
            )
        except ValueError:
            names_match = False

        if not names_match:
            print(
                f"NOTE: {label} snapshot source table "
                f"'{info['source_table']}' differs from "
                f"'{expected_source_table}'. Same dataset ID, "
                "so comparison continues."
            )

    previous_status = str(
        previous_info.get("approval_status", "")
    ).strip().upper()

    if previous_status != "APPROVED":
        raise ValueError(
            "Previous snapshot is not APPROVED. "
            "Only an approved snapshot can be used as a baseline."
        )

    return {
        "dataset_id": snapshot_information["dataset_id"],
        "source_table": snapshot_information["source_table"],
        "previous_snapshot": previous_info,
        "current_snapshot": current_info
    }


# ==================================================
# 4. CREATE COMPARISON FINDING
# ==================================================

def create_comparison_finding(
    check_name,
    status,
    message,
    details=None
):

    return {
        "check_name": check_name,
        "status": status,
        "message": message,
        "details": details or {}
    }


# ==================================================
# 5. BUILD COMPARISON FINDINGS
# ==================================================

def build_comparison_findings(comparison_result):

    findings = []

    column_comparison = comparison_result.get(
        "column_comparison", {}
    )

    datatype_comparison = comparison_result.get(
        "datatype_comparison", {}
    )

    row_comparison = comparison_result.get(
        "row_comparison", {}
    )

    null_comparison = comparison_result.get(
        "null_comparison", {}
    )

    duplicate_comparison = comparison_result.get(
        "duplicate_comparison", {}
    )

    value_comparison = comparison_result.get(
        "value_comparison", {}
    )

    if column_comparison.get("added_columns"):
        findings.append(
            create_comparison_finding(
                "COLUMN_ADDITION",
                "WARNING",
                "New columns were detected.",
                {"added_columns": column_comparison["added_columns"]}
            )
        )

    if column_comparison.get("removed_columns"):
        findings.append(
            create_comparison_finding(
                "COLUMN_REMOVAL",
                "WARNING",
                "Previously existing columns are missing.",
                {"removed_columns": column_comparison["removed_columns"]}
            )
        )

    if column_comparison.get("renamed_case_columns"):
        findings.append(
            create_comparison_finding(
                "COLUMN_NAME_CHANGE",
                "WARNING",
                "Column naming changes were detected.",
                {
                    "renamed_case_columns":
                        column_comparison["renamed_case_columns"]
                }
            )
        )

    if datatype_comparison.get("changes"):
        findings.append(
            create_comparison_finding(
                "DATA_TYPE_CHANGE",
                "WARNING",
                "Data type changes were detected.",
                {"changes": datatype_comparison["changes"]}
            )
        )

    if row_comparison.get("difference", 0) != 0:
        findings.append(
            create_comparison_finding(
                "ROW_COUNT_CHANGE",
                "WARNING",
                "The number of rows has changed.",
                row_comparison
            )
        )

    if null_comparison.get("changed_columns"):
        findings.append(
            create_comparison_finding(
                "NULL_COUNT_CHANGE",
                "WARNING",
                "Null-count changes were detected.",
                null_comparison
            )
        )

    if duplicate_comparison.get("difference", 0) != 0:
        findings.append(
            create_comparison_finding(
                "DUPLICATE_COUNT_CHANGE",
                "WARNING",
                "Duplicate record counts have changed.",
                duplicate_comparison
            )
        )

    inserted = value_comparison.get("inserted_records")

    if inserted is not None and inserted > 0:
        findings.append(
            create_comparison_finding(
                "INSERTED_RECORDS",
                "WARNING",
                f"{inserted} new records were detected.",
                {"inserted_records": inserted}
            )
        )

    deleted = value_comparison.get("deleted_records")

    if deleted is not None and deleted > 0:
        findings.append(
            create_comparison_finding(
                "DELETED_RECORDS",
                "WARNING",
                f"{deleted} records were removed.",
                {"deleted_records": deleted}
            )
        )

    modified = value_comparison.get("modified_records")

    if modified is not None and modified > 0:
        findings.append(
            create_comparison_finding(
                "MODIFIED_RECORDS",
                "WARNING",
                f"{modified} records contain changed field values.",
                value_comparison
            )
        )

    return findings


# ==================================================
# 6. BUSINESS KEY NORMALIZATION
# ==================================================

def normalize_business_key(key):

    if key is None:
        return []

    if isinstance(key, str):
        key = [key]

    if not isinstance(key, (list, tuple)):
        return []

    normalized = []

    for item in key:

        if isinstance(item, dict):
            column = (
                item.get("column_name")
                or item.get("name")
                or item.get("column")
            )
        else:
            column = item

        if isinstance(column, str) and column.strip():
            normalized.append(column.strip())

    return list(dict.fromkeys(normalized))


# ==================================================
# 7. BUILD BUSINESS KEY APPROVAL REQUEST
# ==================================================

def build_business_key_approval_request(
    value_comparison,
    state=None
):
    """
    Build a business-key approval request.

    Retains candidate columns when a selected key is invalid,
    so the analyst can choose another candidate.

    The selected key is never automatically accepted.
    """

    state = state or {}

    reason_code = value_comparison.get(
        "reason_code",
        "BUSINESS_KEY_MISSING"
    )

    candidates = (
        value_comparison.get("candidate_columns")
        or []
    )

    # Reuse candidates from the previous approval request.
    if not candidates:

        previous_request = state.get("approval_request") or {}

        candidates = (
            previous_request.get("candidate_columns")
            or []
        )

    # Reuse candidates stored separately in state.
    if not candidates:

        candidates = (
            state.get("business_key_candidates")
            or []
        )

    # Normalize candidates while preserving their metadata.
    normalized_candidates = []
    seen = set()

    for candidate in candidates:

        if isinstance(candidate, dict):

            column_name = (
                candidate.get("column_name")
                or candidate.get("name")
                or candidate.get("column")
            )

            if not column_name:
                continue

            normalized_name = str(column_name).strip()

            if normalized_name.lower() in seen:
                continue

            seen.add(normalized_name.lower())
            normalized_candidates.append(candidate)

        elif isinstance(candidate, str):

            normalized_name = candidate.strip()

            if not normalized_name:
                continue

            if normalized_name.lower() in seen:
                continue

            seen.add(normalized_name.lower())

            normalized_candidates.append({
                "column_name": normalized_name
            })

    return {
        "approval_type": "BUSINESS_KEY",
        "reason_code": reason_code,
        "message": value_comparison.get(
            "message",
            "Business key review is required."
        ),
        "candidate_columns": normalized_candidates,
        "key_columns": normalize_business_key(
            value_comparison.get("key_columns")
        ),
        "llm_recommendation_required": True,
        "analyst_approval_required": True,
        "approved": False
    }



# ==================================================
# 7B. VALID CANDIDATES FOR HUMAN REVIEW
# ==================================================

def get_alternative_valid_candidates(state, failed_key):
    """
    Candidates already validated by the Business Key Agent,
    excluding the key that just failed during comparison.

    The Human Review Agent can only offer candidates found in
    approval_request["valid_candidates"]. Without them it reports
    "No candidate passed validation" and stops the workflow.
    """

    failed = tuple(
        column.lower()
        for column in normalize_business_key(failed_key)
    )

    alternatives = []

    for candidate in state.get("valid_business_key_candidates") or []:

        if isinstance(candidate, dict):
            columns = normalize_business_key(
                candidate.get("key_columns")
                or candidate.get("columns")
            )
        else:
            columns = normalize_business_key(candidate)

        if not columns:
            continue

        if tuple(column.lower() for column in columns) == failed:
            continue

        alternatives.append(candidate)

    return alternatives

# ==================================================
# 8. MAIN COMPARISON AGENT
# ==================================================

def comparison_agent(state):
    """
    Comparison Agent responsibilities:

    1. Validate snapshots.
    2. Verify dataset identity.
    3. Compare schema and data-quality metadata.
    4. Validate the approved business key.
    5. Compare records using Databricks SQL.
    6. Request analyst approval if the key is missing or invalid.
    7. Pass completed results to Impact Agent.

    Full table processing remains in Databricks.
    """

    try:

        # ------------------------------------------
        # STEP 1: VALIDATE SNAPSHOT INPUTS
        # ------------------------------------------

        previous_snapshot_id, current_snapshot_id = (
            validate_comparison_inputs(state)
        )

        dataset_id = state.get("dataset_id")

        if not dataset_id:
            raise ValueError(
                "Dataset ID is required for comparison."
            )

        expected_source_table = (
            state.get("full_table_name")
            or state.get("table_name")
            or state.get("source_name")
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
        # STEP 3: FIRST SNAPSHOT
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
                "source_table": snapshot_information["source_table"]
            }

            first_finding = create_comparison_finding(
                "INITIAL_SNAPSHOT",
                "WARNING",
                (
                    "Initial dataset version recorded. "
                    "Future versions will be compared against "
                    "an approved baseline."
                ),
                first_snapshot_result
            )

            existing_findings = state.get("findings") or []

            return {
                "comparison_results": first_snapshot_result,
                "comparison_result": first_snapshot_result,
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

        key_columns = normalize_business_key(
            state.get("approved_business_key")
            or state.get("business_key_columns")
        )

        # Do not reuse a rejected or pending key decision.
        if (
            state.get("business_key_approved") is False
            or str(
                state.get("business_key_approval_status", "")
            ).upper() == "REJECTED"
        ):
            key_columns = []

        # ------------------------------------------
        # STEP 5: COMPARE SNAPSHOTS
        # ------------------------------------------

        comparison_result = compare_snapshot_versions(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            key_columns=key_columns or None
        )

        # ------------------------------------------
        # STEP 6: BUILD FINDINGS
        # ------------------------------------------

        comparison_findings = build_comparison_findings(
            comparison_result
        )

        value_comparison = comparison_result.get(
            "value_comparison",
            {}
        )

        # ------------------------------------------
        # STEP 7: BUSINESS KEY REVIEW
        # ------------------------------------------

        if value_comparison.get("status") == "REVIEW_REQUIRED":

            approval_request = build_business_key_approval_request(
                value_comparison,
                state
            )

            # The key used for this comparison failed validation.
            failed_key = (
                value_comparison.get("key_columns") or key_columns
            )

            alternatives = get_alternative_valid_candidates(
                state,
                failed_key
            )

            approval_request["valid_candidates"] = alternatives

            approval_request["recommended_business_key"] = (
                normalize_business_key(
                    alternatives[0].get("key_columns")
                    if alternatives and isinstance(alternatives[0], dict)
                    else None
                )
            )

            # Stop reusing a saved key that does not work.
            if value_comparison.get("reason_code") == "BUSINESS_KEY_INVALID":
                invalidate_business_key(
                    dataset_id,
                    reason=value_comparison.get("message")
                )

            review_finding = create_comparison_finding(
                "BUSINESS_KEY_REVIEW",
                "REVIEW_REQUIRED",
                approval_request["message"],
                approval_request
            )

            comparison_findings.append(review_finding)

            existing_findings = state.get("findings") or []

            # Keep the candidates in a separate persistent state field.
            candidate_columns = approval_request["candidate_columns"]

            return {
                "comparison_results": comparison_result,
                "comparison_result": comparison_result,
                "comparison_status": "REVIEW_REQUIRED",
                "comparison_findings": comparison_findings,
                "findings": existing_findings + comparison_findings,

                "business_key_candidates": candidate_columns,
                "valid_business_key_candidates": alternatives,

                # Do not reuse the key that just failed.
                "approved_business_key": [],
                "business_key_columns": [],
                "business_key_approved": False,
                "business_key_status": "PENDING_REVALIDATION",

                "approval_required": True,
                "approval_type": "BUSINESS_KEY",
                "approval_status": "PENDING",
                "approval_request": approval_request,

                "approval_message": (
                    "The selected business key is missing or invalid. "
                    "Select another candidate and approve it. "
                    "The key must pass uniqueness and null validation "
                    "in both snapshots."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "COMPARISON_AGENT",
                "next_agent": "HUMAN_REVIEW",
                "errors": []
            }

        # ------------------------------------------
        # STEP 8: EMPTY DATASETS
        # ------------------------------------------

        if comparison_result.get("status") == "EMPTY_DATASETS":

            comparison_findings.append(
                create_comparison_finding(
                    "EMPTY_DATASETS",
                    "WARNING",
                    (
                        "Both snapshot versions are empty. "
                        "Record-level comparison was not possible."
                    ),
                    comparison_result
                )
            )

        # ------------------------------------------
        # STEP 9: SUCCESSFUL COMPARISON
        # ------------------------------------------

        comparison_status = comparison_result.get(
            "status",
            "UNKNOWN"
        )

        existing_findings = state.get("findings") or []

        all_findings = existing_findings + comparison_findings

        return {
            "comparison_results": comparison_result,
            "comparison_result": comparison_result,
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
            "comparison_results": {},
            "comparison_result": {},
            "comparison_status": "FAILED",
            "comparison_findings": [],
            "workflow_status": "FAILED",
            "current_agent": "COMPARISON_AGENT",
            "next_agent": None,
            "errors": [
                f"Comparison Agent Error: {str(error)}"
            ]
        }