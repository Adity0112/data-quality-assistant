
from langgraph.graph import StateGraph, START, END

from agent.state import WorkflowState


# ============================================================
# IMPORT SPECIALIST AGENTS
# ============================================================

from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
from agent.business_key_agent import business_key_agent
from agent.comparison_agent import comparison_agent
from agent.impact_agent import impact_agent
from agent.report_agent import report_agent
from agent.issue_agent import issue_agent


# ============================================================
# 1. AGENT REGISTRY
# ============================================================

AGENT_NODES = {
    "INGESTION_AGENT": "ingestion",
    "DATASET_AGENT": "dataset",
    "SCHEMA_MAPPING_AGENT": "schema_mapping",
    "QUALITY_AGENT": "quality",
    "BUSINESS_KEY_AGENT": "business_key",
    "COMPARISON_AGENT": "comparison",
    "IMPACT_AGENT": "impact",
    "REPORT_AGENT": "report",
    "ISSUE_AGENT": "issue",
}


AGENT_FUNCTIONS = {
    "ingestion": ingestion_agent,
    "dataset": dataset_agent,
    "schema_mapping": schema_mapping_agent,
    "quality": quality_agent,
    "business_key": business_key_agent,
    "comparison": comparison_agent,
    "impact": impact_agent,
    "report": report_agent,
    "issue": issue_agent,
}



# ============================================================
# 2. SUPERVISOR ENTRY NODE
# ============================================================

def supervisor_entry(state: WorkflowState):

    workflow_status = str(
        state.get("workflow_status") or ""
    ).upper()

    # Never restart a terminal or paused workflow.
    if workflow_status in {
        "WAITING_FOR_APPROVAL",
        "FAILED",
        "COMPLETED"
    }:
        return {
            "current_agent": "SUPERVISOR"
        }

    next_agent = state.get("next_agent")

    if not next_agent:
        next_agent = "INGESTION_AGENT"

    if next_agent not in AGENT_NODES:
        raise ValueError(
            f"[SUPERVISOR] Invalid next_agent: {next_agent}. "
            f"Valid agents: {list(AGENT_NODES.keys())}"
        )

    print(
        f"[SUPERVISOR] Starting workflow at: {next_agent}"
    )

    return {
        "current_agent": "SUPERVISOR",
        "next_agent": next_agent,
        "workflow_status": "IN_PROGRESS"
    }


# ============================================================
# 3. WORKFLOW ROUTING
# ============================================================

def route_workflow(state: WorkflowState):

    workflow_status = str(
        state.get("workflow_status") or ""
    ).upper()

    current_agent = state.get("current_agent")
    next_agent = state.get("next_agent")

    print("\n[SUPERVISOR ROUTER]")
    print("Current agent:", current_agent)
    print("Next agent:", next_agent)
    print("Workflow status:", workflow_status)

    # Stop terminal workflows.
    if workflow_status in {
        "WAITING_FOR_APPROVAL",
        "FAILED",
        "COMPLETED"
    }:
        print(
            f"[SUPERVISOR] Stopping: {workflow_status}"
        )
        return END

    # Stop if no next agent was specified.
    if not next_agent:
        print(
            "[SUPERVISOR] No next agent. Ending workflow."
        )
        return END

    # Reject invalid routing targets.
    if next_agent not in AGENT_NODES:
        raise ValueError(
            f"[SUPERVISOR] Invalid routing target: "
            f"{next_agent}"
        )

    target_node = AGENT_NODES[next_agent]

    print(
        f"[SUPERVISOR] Routing to node: {target_node}"
    )

    return target_node


# ============================================================
# 4. BUILD LANGGRAPH WORKFLOW
# ============================================================

def create_supervisor_graph():

    workflow = StateGraph(WorkflowState)

    workflow.add_node(
        "supervisor_entry",
        supervisor_entry
    )

    # Register specialist agents.
    for node_name, agent_function in AGENT_FUNCTIONS.items():

        workflow.add_node(
            node_name,
            agent_function
        )

    workflow.add_edge(
        START,
        "supervisor_entry"
    )

    # Supervisor entry routing.
    workflow.add_conditional_edges(
        "supervisor_entry",
        route_workflow,
        {
            **{
                node: node
                for node in AGENT_FUNCTIONS
            },
            END: END
        }
    )

    # Each agent returns control to the router.
    for node_name in AGENT_FUNCTIONS:

        workflow.add_conditional_edges(
            node_name,
            route_workflow,
            {
                **{
                    node: node
                    for node in AGENT_FUNCTIONS
                },
                END: END
            }
        )

    return workflow.compile()


# ============================================================
# 5. COMPILE SUPERVISOR
# ============================================================

supervisor = create_supervisor_graph()


# ============================================================
# 6. RUN NEW WORKFLOW
# ============================================================

def run_supervisor(initial_state: dict):
    """
    Starts a new NEXUS AI workflow.
    """

    return supervisor.invoke(initial_state)


# ============================================================
# 7. APPROVAL RESUME ROUTING
# ============================================================

APPROVAL_RESUME_AGENTS = {

    "DATASET_IDENTIFICATION": "DATASET_AGENT",

    "NEW_DATASET_REGISTRATION": "DATASET_AGENT",

    "FIRST_SNAPSHOT_BASELINE": "SCHEMA_MAPPING_AGENT",

    "SCHEMA_MAPPING": "SCHEMA_MAPPING_AGENT",

    "COLUMN_MAPPING": "SCHEMA_MAPPING_AGENT",

    "INITIAL_SCHEMA_APPROVAL": "QUALITY_AGENT",

    # Revalidate the analyst-selected key.
    "BUSINESS_KEY": "BUSINESS_KEY_AGENT",

    # Insert only after explicit approval.
    "ISSUE_INSERTION": "ISSUE_AGENT",
}


# ============================================================
# 8. EXTRACT ANALYST-APPROVED BUSINESS KEY
# ============================================================

def extract_approved_business_key(
    state: dict
) -> list[str]:
    """
    Extracts the complete analyst-approved business key.

    Supports single-column and composite keys.
    """

    decision = (
        state.get("business_key_approval_decision") or {}
    )

    approval_request = (
        state.get("approval_request") or {}
    )

    approved_key = (
        state.get("approved_business_key")
        or decision.get("approved_key")
        or decision.get("selected_option")
        or decision.get("business_key")
        or approval_request.get("approved_key")
        or approval_request.get("selected_option")
    )

    if isinstance(approved_key, str):
        approved_key = [approved_key]

    if not isinstance(approved_key, (list, tuple)):
        raise ValueError(
            "Business key approval is incomplete. "
            "The analyst must select and approve a business key."
        )

    normalized_key = []

    for column in approved_key:

        if not isinstance(column, str):
            raise ValueError(
                "Business key contains an invalid column value."
            )

        column = column.strip()

        if column and column not in normalized_key:
            normalized_key.append(column)

    if not normalized_key:
        raise ValueError(
            "No business key was approved by the analyst."
        )

    if len(normalized_key) != len(approved_key):
        raise ValueError(
            "Business key contains empty or duplicate column names."
        )

    return normalized_key


# ============================================================
# 9. VALIDATE BUSINESS KEY APPROVAL
# ============================================================

def validate_business_key_approval(
    approved_state: dict
) -> list[str]:
    """
    Ensures the business key was explicitly approved
    by the analyst before resuming the workflow.
    """

    decision = (
        approved_state.get(
            "business_key_approval_decision"
        ) or {}
    )

    if decision.get("approved") is not True:
        raise ValueError(
            "Business key approval decision is missing or invalid."
        )

    if approved_state.get("business_key_approved") is not True:
        raise ValueError(
            "Business key has not been explicitly approved."
        )

    if not approved_state.get("approved_by"):
        raise ValueError(
            "Analyst identity is required for business-key approval."
        )

    approved_key = extract_approved_business_key(
        approved_state
    )

    return approved_key


# ============================================================
# 10. VALIDATE ISSUE INSERTION APPROVAL
# ============================================================

def validate_issue_insertion_approval(
    approved_state: dict
) -> None:
    """
    Issue insertion requires explicit analyst approval.
    """

    if approved_state.get(
        "issue_insertion_approved"
    ) is not True:

        raise ValueError(
            "Issue insertion has not been explicitly approved."
        )

    if not approved_state.get("approved_by"):
        raise ValueError(
            "Analyst identity is required for issue insertion."
        )

    if not approved_state.get("issue_records"):
        raise ValueError(
            "There are no issue records available for insertion."
        )


# ============================================================
# 11. RESUME AFTER ANALYST APPROVAL
# ============================================================

def resume_supervisor(
    approved_state: dict
):
    """
    Resumes a paused NEXUS AI workflow after approval.

    BUSINESS_KEY:
        1. Verify analyst approval.
        2. Extract approved single/composite key.
        3. Mark key as pending revalidation.
        4. Route to Business Key Agent.
        5. Business Key Agent revalidates both snapshots.
        6. Comparison runs only after successful validation.

    ISSUE_INSERTION:
        1. Verify explicit analyst approval.
        2. Verify analyst identity.
        3. Verify issue records exist.
        4. Route to Issue Agent.
    """

    approved_state = dict(approved_state)

    # --------------------------------------------------------
    # VERIFY APPROVAL
    # --------------------------------------------------------

    approval_status = (
        approved_state.get("approval_status") or ""
    ).upper()

    if approval_status != "APPROVED":
        raise ValueError(
            "Cannot resume workflow: explicit analyst approval "
            "is required."
        )

    approval_type = approved_state.get("approval_type")

    if not approval_type:
        raise ValueError(
            "Cannot resume workflow: approval_type is missing."
        )

    next_agent = APPROVAL_RESUME_AGENTS.get(
        approval_type
    )

    if not next_agent:
        raise ValueError(
            f"Unsupported approval type: {approval_type}"
        )

    # --------------------------------------------------------
    # BUSINESS KEY APPROVAL
    # --------------------------------------------------------

    if approval_type == "BUSINESS_KEY":

        approved_key = validate_business_key_approval(
            approved_state
        )

        approved_state["approved_business_key"] = (
            approved_key
        )

        approved_state["business_key_columns"] = (
            approved_key
        )

        approved_state["business_key_approved"] = True

        # Force the Business Key Agent to revalidate.
        approved_state["business_key_status"] = (
            "PENDING_REVALIDATION"
        )

        decision = dict(
            approved_state.get(
                "business_key_approval_decision"
            ) or {}
        )

        decision.update({
            "approved": True,
            "approved_key": approved_key,
            "status": "APPROVED"
        })

        approved_state[
            "business_key_approval_decision"
        ] = decision

        request = dict(
            approved_state.get("approval_request") or {}
        )

        request.update({
            "approved_key": approved_key,
            "status": "APPROVED"
        })

        approved_state["approval_request"] = request

        approved_state["approval_message"] = (
            "Business key approved by analyst. "
            "Business Key Agent will revalidate the approved key "
            "on both snapshots before comparison."
        )

    # --------------------------------------------------------
    # ISSUE INSERTION APPROVAL
    # --------------------------------------------------------

    elif approval_type == "ISSUE_INSERTION":

        validate_issue_insertion_approval(
            approved_state
        )

    # --------------------------------------------------------
    # RESUME WORKFLOW
    # --------------------------------------------------------

    approved_state["next_agent"] = next_agent

    approved_state["workflow_status"] = "IN_PROGRESS"

    approved_state["approval_required"] = False

    approved_state["approval_status"] = "APPROVED"

    # --------------------------------------------------------
    # EXECUTE RESUMED WORKFLOW
    # --------------------------------------------------------

    return supervisor.invoke(
        approved_state
    )
