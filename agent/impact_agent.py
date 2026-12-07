
from pipeline.impact_analyzer import analyze_snapshot_impact
from agent.state import WorkflowState


# ============================================================
# 1. IMPACT ANALYSIS AGENT
# ============================================================

def impact_agent(state: WorkflowState) -> dict:
    """
    Analyze the impact of changes between two snapshots.

    Responsibilities:
    1. Retrieve previous and current snapshots.
    2. Compare records using the approved business key.
    3. Identify changed columns.
    4. Identify affected downstream reports.
    5. Store impact results in workflow state.
    """

    try:

        # ----------------------------------------------------
        # 1. GET REQUIRED INPUTS
        # ----------------------------------------------------

        previous_snapshot_id = state.get(
            "previous_approved_snapshot_id"
        )

        current_snapshot_id = state.get(
            "current_snapshot_id"
        )

        dataset_name = state.get(
            "dataset_name",
            "Unknown Dataset"
        )

        report_dependencies = state.get(
            "report_dependencies"
        )

        key_columns = state.get(
            "approved_business_key"
        )

        # ----------------------------------------------------
        # 2. VALIDATE SNAPSHOT IDS
        # ----------------------------------------------------

        if not previous_snapshot_id:
            raise ValueError(
                "Previous approved snapshot ID is missing."
            )

        if not current_snapshot_id:
            raise ValueError(
                "Current snapshot ID is missing."
            )

        if previous_snapshot_id == current_snapshot_id:
            raise ValueError(
                "Previous and current snapshot IDs cannot be the same."
            )

        if not state.get("dataset_id"):
            raise ValueError(
                "Dataset ID is missing."
            )

        # ----------------------------------------------------
        # 3. RUN IMPACT ANALYSIS
        # ----------------------------------------------------

        result = analyze_snapshot_impact(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            report_dependencies=report_dependencies,
            key_columns=key_columns
        )

        # ----------------------------------------------------
        # 4. GET ANALYSIS RESULTS
        # ----------------------------------------------------

        record_comparison = result.get(
            "record_comparison",
            {}
        )

        report_result = result.get(
            "affected_reports",
            {}
        )

        affected_reports = report_result.get(
            "affected_reports",
            []
        )

        # ----------------------------------------------------
        # 5. CHECK WHETHER BUSINESS KEY APPROVAL IS REQUIRED
        # ----------------------------------------------------

        if record_comparison.get("status") == "REVIEW_REQUIRED":

            return {
                "impact_results": result,
                "affected_reports": affected_reports,
                "impact_status": "REVIEW_REQUIRED",

                "approval_required": True,
                "approval_type": "BUSINESS_KEY",
                "approval_status": "PENDING",

                "approval_message": (
                    "Business key confirmation is required "
                    "before record-level impact analysis."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "IMPACT_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # ----------------------------------------------------
        # 6. CHECK REPORT DEPENDENCIES
        # ----------------------------------------------------

        if report_result.get("status") == "UNKNOWN":

            impact_status = "PARTIAL"

            result["impact_warning"] = (
                "Record comparison completed, but report "
                "dependencies were not provided. Report impact "
                "could not be determined."
            )

        else:

            impact_status = "SUCCESS"

        # ----------------------------------------------------
        # 7. BUILD FINDINGS
        # ----------------------------------------------------

        findings = list(
            state.get("findings", [])
        )

        if result.get("changed_columns"):

            findings.append({
                "check_name": "REPORT_IMPACT",
                "status": "WARNING",
                "message": (
                    "Changes detected in dataset columns."
                ),
                "details": {
                    "changed_columns": result.get(
                        "changed_columns", []
                    ),
                    "affected_reports": affected_reports
                }
            })

        if affected_reports:

            findings.append({
                "check_name": "AFFECTED_REPORTS",
                "status": "WARNING",
                "message": (
                    "One or more downstream reports may be affected."
                ),
                "details": {
                    "affected_reports": affected_reports
                }
            })

        # ----------------------------------------------------
        # 8. RETURN UPDATED WORKFLOW STATE
        # ----------------------------------------------------

        return {
            "impact_results": result,
            "affected_reports": affected_reports,
            "impact_status": impact_status,

            "findings": findings,

            "approval_required": False,
            "approval_type": None,
            "approval_status": "NOT_REQUIRED",

            "current_agent": "IMPACT_AGENT",
            "next_agent": "REPORT_AGENT",

            "workflow_status": "IN_PROGRESS"
        }

    except Exception as error:

        return {
            "impact_status": "FAILED",

            "impact_results": {
                "status": "FAILED",
                "error": str(error)
            },

            "current_agent": "IMPACT_AGENT",
            "next_agent": "SUPERVISOR",

            "workflow_status": "FAILED",

            "errors": state.get("errors", []) + [
                f"Impact Agent Error: {str(error)}"
            ]
        }
