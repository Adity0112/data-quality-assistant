
from datetime import datetime, timezone
from typing import Any

from agent.state import WorkflowState


# ============================================================
# 1. HELPER: CONVERT FINDINGS INTO DICTIONARIES
# ============================================================

def convert_finding(finding: Any) -> dict:

    if isinstance(finding, dict):
        return finding

    if hasattr(finding, "model_dump"):
        return finding.model_dump()

    return {
        "message": str(finding)
    }


# ============================================================
# 2. HELPER: CREATE REPORT SUMMARY
# ============================================================

def create_report_summary(state: WorkflowState) -> dict:

    profile = state.get("profile_result") or {}
    quality = state.get("quality_results") or {}
    comparison = state.get("comparison_results") or {}
    impact = state.get("impact_results") or {}

    record_comparison = (
        impact.get("record_comparison") or {}
    )

    report_impact = (
        impact.get("affected_reports") or {}
    )

    return {
        "dataset_name": state.get(
            "dataset_name", "Unknown Dataset"
        ),

        "dataset_id": state.get("dataset_id"),

        "total_rows": state.get(
            "total_rows",
            profile.get("total_rows")
        ),

        "total_columns": state.get(
            "total_columns",
            profile.get("total_columns")
        ),

        "total_nulls": profile.get("total_nulls"),

        "duplicate_rows": profile.get("duplicate_rows"),

        "validation_status": state.get(
            "validation_status", "NOT_AVAILABLE"
        ),

        "comparison_status": state.get(
            "comparison_status", "NOT_AVAILABLE"
        ),

        "impact_status": state.get(
            "impact_status", "NOT_AVAILABLE"
        ),

        "added_records": record_comparison.get(
            "added_records"
        ),

        "removed_records": record_comparison.get(
            "removed_records"
        ),

        "modified_records": record_comparison.get(
            "modified_records"
        ),

        "changed_columns_count": len(
            impact.get("changed_columns", [])
        ),

        "affected_reports_count": len(
            report_impact.get("affected_reports", [])
        )
    }


# ============================================================
# 3. HELPER: BUILD MARKDOWN REPORT
# ============================================================

def build_markdown_report(
    dataset_information: dict,
    findings: list[dict],
    quality_results: dict,
    comparison_results: dict,
    impact_results: dict,
    affected_reports: list,
    errors: list
) -> str:

    lines = []

    lines.append("# DATA QUALITY FINDINGS REPORT")
    lines.append("")

    lines.append(
        f"Generated At: {datetime.now(timezone.utc).isoformat()}"
    )

    lines.append("")

    # --------------------------------------------------------
    # DATASET INFORMATION
    # --------------------------------------------------------

    lines.append("## 1. Dataset Information")
    lines.append("")

    for key, value in dataset_information.items():
        lines.append(f"- **{key}:** {value}")

    lines.append("")

    # --------------------------------------------------------
    # QUALITY RESULTS
    # --------------------------------------------------------

    lines.append("## 2. Data Quality Results")
    lines.append("")

    if quality_results:
        lines.append("```text")
        lines.append(str(quality_results))
        lines.append("```")
    else:
        lines.append("No quality results available.")

    lines.append("")

    # --------------------------------------------------------
    # FINDINGS
    # --------------------------------------------------------

    lines.append("## 3. Findings")
    lines.append("")

    if findings:

        for index, finding in enumerate(findings, start=1):

            lines.append(
                f"### Finding {index}: "
                f"{finding.get('check_name', 'General Finding')}"
            )

            lines.append(
                f"- **Status:** {finding.get('status', 'UNKNOWN')}"
            )

            lines.append(
                f"- **Message:** {finding.get('message', '')}"
            )

            details = finding.get("details", {})

            if details:
                lines.append(
                    f"- **Details:** {details}"
                )

            lines.append("")

    else:
        lines.append("No findings were recorded.")
        lines.append("")

    # --------------------------------------------------------
    # SNAPSHOT COMPARISON
    # --------------------------------------------------------

    lines.append("## 4. Snapshot Comparison")
    lines.append("")

    if comparison_results:
        lines.append("```text")
        lines.append(str(comparison_results))
        lines.append("```")
    else:
        lines.append("No comparison results available.")

    lines.append("")

    # --------------------------------------------------------
    # IMPACT ANALYSIS
    # --------------------------------------------------------

    lines.append("## 5. Impact Analysis")
    lines.append("")

    if impact_results:

        lines.append(
            f"- **Changed Columns:** "
            f"{impact_results.get('changed_columns', [])}"
        )

        record_comparison = (
            impact_results.get("record_comparison", {})
        )

        lines.append(
            f"- **Record Comparison:** {record_comparison}"
        )

    else:
        lines.append("No impact analysis results available.")

    lines.append("")

    # --------------------------------------------------------
    # AFFECTED REPORTS
    # --------------------------------------------------------

    lines.append("## 6. Affected Reports")
    lines.append("")

    if affected_reports:

        for report in affected_reports:

            lines.append(
                f"- **{report.get('report_name', 'Unknown Report')}**"
            )

            lines.append(
                f"  - Impacted Columns: "
                f"{report.get('impacted_columns', [])}"
            )

    else:
        lines.append(
            "No affected reports were identified, "
            "or report dependencies were unavailable."
        )

    lines.append("")

    # --------------------------------------------------------
    # ERRORS
    # --------------------------------------------------------

    lines.append("## 7. Errors")
    lines.append("")

    if errors:

        for error in errors:
            lines.append(f"- {error}")

    else:
        lines.append("No workflow errors recorded.")

    lines.append("")

    lines.append("---")
    lines.append(
        "This report contains the results available in the "
        "workflow state at generation time."
    )

    return "\n".join(lines)


# ============================================================
# 4. MAIN REPORT AGENT
# ============================================================

def report_agent(state: WorkflowState) -> dict:

    try:

        # ----------------------------------------------------
        # 1. COLLECT WORKFLOW DATA
        # ----------------------------------------------------

        findings = [
            convert_finding(item)
            for item in state.get("findings", [])
        ]

        quality_results = (
            state.get("quality_results") or {}
        )

        comparison_results = (
            state.get("comparison_results") or {}
        )

        impact_results = (
            state.get("impact_results") or {}
        )

        report_impact = (
            impact_results.get("affected_reports") or {}
        )

        affected_reports = report_impact.get(
            "affected_reports", []
        )

        errors = state.get("errors", [])

        # ----------------------------------------------------
        # 2. BUILD DATASET SUMMARY
        # ----------------------------------------------------

        dataset_information = create_report_summary(
            state
        )

        # ----------------------------------------------------
        # 3. GENERATE MARKDOWN REPORT
        # ----------------------------------------------------

        markdown_report = build_markdown_report(
            dataset_information=dataset_information,
            findings=findings,
            quality_results=quality_results,
            comparison_results=comparison_results,
            impact_results=impact_results,
            affected_reports=affected_reports,
            errors=errors
        )

        # ----------------------------------------------------
        # 4. BUILD STRUCTURED REPORT
        # ----------------------------------------------------

        report_result = {
            "status": "SUCCESS",

            "generated_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "dataset_information": dataset_information,

            "findings": findings,

            "quality_results": quality_results,

            "comparison_results": comparison_results,

            "impact_results": impact_results,

            "affected_reports": affected_reports,

            "errors": errors,

            "markdown_report": markdown_report
        }

        # ----------------------------------------------------
        # 5. RETURN UPDATED WORKFLOW STATE
        # ----------------------------------------------------

        return {
            "report_result": report_result,

            "report_status": "SUCCESS",

            "current_agent": "REPORT_AGENT",

            "next_agent": "ISSUE_AGENT",

            "workflow_status": "IN_PROGRESS"
        }

    except Exception as error:

        return {
            "report_status": "FAILED",

            "report_result": {
                "status": "FAILED",
                "error": str(error)
            },

            "current_agent": "REPORT_AGENT",

            "next_agent": "SUPERVISOR",

            "workflow_status": "FAILED",

            "errors": state.get("errors", []) + [
                f"Report Agent Error: {str(error)}"
            ]
        }
