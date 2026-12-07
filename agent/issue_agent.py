
from agent.state import WorkflowState
from pipeline.issue_manager import insert_approved_issues


# ============================================================
# 1. DETERMINE ISSUE SEVERITY
# ============================================================

def determine_severity(finding):

    status = str(finding.get("status", "")).upper()

    check_name = str(
        finding.get("check_name", "")
    ).upper()

    if status == "FAILED":

        if any(word in check_name for word in [
            "BUSINESS_RULE",
            "PRIMARY_KEY",
            "DUPLICATE"
        ]):
            return "HIGH"

        return "MEDIUM"

    if status == "WARNING":
        return "LOW"

    if status == "REVIEW_REQUIRED":
        return "MEDIUM"

    return None


# ============================================================
# 2. GENERATE RECOMMENDATIONS
# ============================================================

def generate_recommendation(finding):

    check_name = str(
        finding.get("check_name", "")
    ).upper()

    recommendations = {
        "NULL_CHECK": (
            "Review missing values and determine whether "
            "they should be corrected or explicitly allowed."
        ),

        "DUPLICATE_CHECK": (
            "Investigate duplicate records and confirm the "
            "appropriate business-key handling."
        ),

        "SCHEMA_CHECK": (
            "Review schema differences and obtain analyst "
            "approval for ambiguous column mappings."
        ),

        "DATATYPE_CHECK": (
            "Review datatype differences and validate "
            "conversions before applying them."
        ),

        "BUSINESS_RULE": (
            "Investigate the failed business rule and "
            "confirm the required correction."
        ),

        "REPORT_IMPACT": (
            "Review downstream reports that depend on "
            "the changed dataset columns."
        ),

        "AFFECTED_REPORTS": (
            "Notify report owners and validate the affected "
            "reports before publishing refreshed results."
        )
    }

    for key, recommendation in recommendations.items():

        if key in check_name:
            return recommendation

    return (
        "Investigate this finding and confirm the appropriate "
        "corrective action with the data owner."
    )


# ============================================================
# 3. PREPARE ISSUE RECORDS
# ============================================================

def prepare_issue_records(state):

    report_result = state.get("report_result") or {}

    findings = report_result.get("findings", [])

    if not findings:
        findings = state.get("findings", [])

    issue_records = []

    for finding in findings:

        if hasattr(finding, "model_dump"):
            finding = finding.model_dump()

        if not isinstance(finding, dict):
            continue

        severity = determine_severity(finding)

        # PASSED findings do not become issues.
        if severity is None:
            continue

        details = finding.get("details") or {}

        issue_records.append({

            "dataset_id": state.get("dataset_id"),

            "dataset_name": state.get(
                "dataset_name",
                "Unknown Dataset"
            ),

            "snapshot_id": state.get(
                "current_snapshot_id"
            ),

            "previous_snapshot_id": state.get(
                "previous_approved_snapshot_id"
            ),

            "issue_type": finding.get(
                "check_name",
                "DATA_QUALITY"
            ),

            "severity": severity,

            "description": finding.get(
                "message",
                "Data quality finding requires investigation."
            ),

            "recommendation": generate_recommendation(
                finding
            ),

            "impacted_columns": details.get(
                "changed_columns",
                details.get("impacted_columns", [])
            ),

            "affected_reports": details.get(
                "affected_reports",
                state.get("affected_reports", [])
            )
        })

    return issue_records


# ============================================================
# 4. MAIN ISSUE AGENT
# ============================================================

def issue_agent(state: WorkflowState) -> dict:

    try:

        # ----------------------------------------------------
        # STEP 1: CHECK REPORT
        # ----------------------------------------------------

        report_result = state.get("report_result") or {}

        if report_result.get("status") != "SUCCESS":

            raise ValueError(
                "A successfully generated report is required "
                "before preparing issue records."
            )

        # ----------------------------------------------------
        # STEP 2: PREPARE ISSUES
        # ----------------------------------------------------

        issue_records = prepare_issue_records(state)

        if not issue_records:

            return {
                "issue_records": [],

                "issue_insertion_approved": False,

                "issue_insertion_status": "NO_ISSUES",

                "approval_required": False,

                "approval_type": None,

                "approval_status": "NOT_REQUIRED",

                "approval_message": (
                    "No actionable findings were identified. "
                    "No issue records need to be inserted."
                ),

                "current_agent": "ISSUE_AGENT",

                "next_agent": "SUPERVISOR",

                "workflow_status": "COMPLETED"
            }

        # ----------------------------------------------------
        # STEP 3: WAIT FOR ANALYST APPROVAL
        # ----------------------------------------------------

        # Never insert issues automatically.
        # The analyst must approve them explicitly.

        if state.get("issue_insertion_approved") is not True:

            return {
                "issue_records": issue_records,

                "issue_insertion_approved": False,

                "issue_insertion_status": "PENDING_APPROVAL",

                "approval_required": True,

                "approval_type": "ISSUE_INSERTION",

                "approval_status": "PENDING",

                "approval_message": (
                    f"{len(issue_records)} proposed issue(s) "
                    "are ready for analyst review. "
                    "Approve or reject before Databricks insertion."
                ),

                "current_agent": "ISSUE_AGENT",

                "next_agent": "HUMAN_REVIEW",

                "workflow_status": "WAITING_FOR_APPROVAL"
            }

        # ----------------------------------------------------
        # STEP 4: VERIFY ANALYST APPROVAL
        # ----------------------------------------------------

        if state.get("approval_type") != "ISSUE_INSERTION":

            raise PermissionError(
                "Approval type must be ISSUE_INSERTION."
            )

        if state.get("approval_status") != "APPROVED":

            raise PermissionError(
                "Explicit analyst approval is required."
            )

        approved_by = state.get("approved_by")

        if not approved_by:

            raise ValueError(
                "Analyst identity is required."
            )

        # ----------------------------------------------------
        # STEP 5: INSERT APPROVED ISSUES
        # ----------------------------------------------------

        insertion_result = insert_approved_issues(
            issue_records=issue_records,
            analyst_approved=True,
            approved_by=approved_by
        )

        # ----------------------------------------------------
        # STEP 6: UPDATE WORKFLOW STATE
        # ----------------------------------------------------

        return {
            "issue_records": issue_records,

            "issue_insertion_approved": True,

            "issue_insertion_status": "SUCCESS",

            "issue_insertion_result": insertion_result,

            "approval_required": False,

            "approval_type": None,

            "approval_status": "APPROVED",

            "approval_message": (
                "Analyst approved the issue records. "
                "Databricks insertion completed."
            ),

            "current_agent": "ISSUE_AGENT",

            "next_agent": "SUPERVISOR",

            "workflow_status": "COMPLETED"
        }

    except Exception as error:

        return {
            "issue_insertion_status": "FAILED",

            "issue_insertion_result": {
                "status": "FAILED",
                "error": str(error)
            },

            "current_agent": "ISSUE_AGENT",

            "next_agent": "SUPERVISOR",

            "workflow_status": "FAILED",

            "errors": state.get("errors", []) + [
                f"Issue Agent Error: {str(error)}"
            ]
        }
