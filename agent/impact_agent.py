
from pipeline.impact_analyzer import analyze_snapshot_impact
from agent.state import WorkflowState


# ============================================================
# 1. IMPACT ANALYSIS AGENT
# ============================================================

def impact_agent(state: WorkflowState) -> dict:
    """
    Analyze the impact of changes between two snapshots.

    Initial baseline:
        No previous approved snapshot exists.
        Skip impact analysis and continue to REPORT_AGENT.

    Subsequent snapshots:
        Compare previous approved snapshot with current snapshot.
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

        dataset_id = state.get("dataset_id")

        # ----------------------------------------------------
        # 2. VALIDATE CURRENT SNAPSHOT
        # ----------------------------------------------------

        if not current_snapshot_id:
            raise ValueError(
                "Current snapshot ID is missing."
            )

        if not dataset_id:
            raise ValueError(
                "Dataset ID is missing."
            )

        # ----------------------------------------------------
        # 3. HANDLE INITIAL BASELINE
        # ----------------------------------------------------

        if not previous_snapshot_id:

            print(
                "\n[IMPACT AGENT] Initial baseline detected."
            )

            print(
                "[IMPACT AGENT] No previous approved snapshot exists."
            )

            print(
                "[IMPACT AGENT] Skipping impact analysis."
            )

            result = {
                "status": "SKIPPED_INITIAL_BASELINE",

                "dataset_id": dataset_id,
                "dataset_name": dataset_name,

                "previous_snapshot_id": None,
                "current_snapshot_id": current_snapshot_id,

                "record_comparison": {
                    "status": "SKIPPED",
                    "message": (
                        "No previous approved snapshot exists "
                        "for record-level comparison."
                    )
                },

                "affected_reports": {
                    "status": "NOT_ANALYZED",
                    "affected_reports": [],
                    "message": (
                        "Impact analysis requires a previous "
                        "approved snapshot."
                    )
                },

                "changed_columns": []
            }

            findings = list(
                state.get("findings", [])
            )

            findings.append({
                "check_name": "INITIAL_BASELINE",
                "status": "INFO",
                "message": (
                    "This is the first snapshot of the dataset. "
                    "Impact analysis was skipped because no "
                    "previous approved snapshot exists."
                ),
                "details": {
                    "dataset_id": dataset_id,
                    "dataset_name": dataset_name,
                    "current_snapshot_id": current_snapshot_id
                }
            })

            return {
                "impact_results": result,

                "affected_reports": [],

                "impact_status": "SKIPPED_INITIAL_BASELINE",

                "findings": findings,

                "approval_required": False,
                "approval_type": None,
                "approval_status": "NOT_REQUIRED",

                "current_agent": "IMPACT_AGENT",
                "next_agent": "REPORT_AGENT",

                "workflow_status": "IN_PROGRESS"
            }

        # ----------------------------------------------------
        # 4. VALIDATE SNAPSHOT RELATIONSHIP
        # ----------------------------------------------------

        if previous_snapshot_id == current_snapshot_id:
            raise ValueError(
                "Previous and current snapshot IDs cannot be the same."
            )

        # ----------------------------------------------------
        # 5. RUN IMPACT ANALYSIS
        # ----------------------------------------------------

        result = analyze_snapshot_impact(
            previous_snapshot_id=previous_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            report_dependencies=report_dependencies,
            key_columns=key_columns
        )

        # ----------------------------------------------------
        # 6. GET ANALYSIS RESULTS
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
        # 7. CHECK BUSINESS KEY APPROVAL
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
        # 8. CHECK REPORT DEPENDENCIES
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
        # 9. BUILD FINDINGS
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
        # 10. RETURN UPDATED WORKFLOW STATE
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
