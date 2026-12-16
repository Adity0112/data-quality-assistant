
from langgraph.graph import StateGraph, START, END

from agent.state import WorkflowState

# Import all specialist agents
from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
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
    "comparison": comparison_agent,
    "impact": impact_agent,
    "report": report_agent,
    "issue": issue_agent,
}


# ============================================================
# 2. ENTRY NODE
# ============================================================

def supervisor_entry(state: WorkflowState):
    """
    Determines where the workflow should start.

    New workflow:
        INGESTION_AGENT

    Resumed workflow:
        The agent specified by next_agent.
    """

    next_agent = state.get("next_agent")

    if not next_agent:
        next_agent = "INGESTION_AGENT"

    if next_agent not in AGENT_NODES:
        raise ValueError(
            f"Invalid next agent: {next_agent}"
        )

    return {
        "current_agent": "SUPERVISOR",
        "next_agent": next_agent,
        "workflow_status": "IN_PROGRESS"
    }


# ============================================================
# 3. ROUTING FUNCTION
# ============================================================

def route_workflow(state: WorkflowState):
    """
    Routes execution to the next specialist agent.

    Stops when:
        - Approval is pending.
        - An error occurs.
        - Workflow is completed.
    """

    workflow_status = state.get("workflow_status")

    if workflow_status in {
        "WAITING_FOR_APPROVAL",
        "FAILED",
        "COMPLETED"
    }:
        return END

    next_agent = state.get("next_agent")

    if not next_agent:
        return END

    return AGENT_NODES.get(next_agent, END)


# ============================================================
# 4. BUILD LANGGRAPH WORKFLOW
# ============================================================

def create_supervisor_graph():

    workflow = StateGraph(WorkflowState)

    # Entry node
    workflow.add_node(
        "supervisor_entry",
        supervisor_entry
    )

    # Specialist agent nodes
    for node_name, agent_function in AGENT_FUNCTIONS.items():

        workflow.add_node(
            node_name,
            agent_function
        )

    # Start
    workflow.add_edge(
        START,
        "supervisor_entry"
    )

    # Entry routing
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

    # Every specialist returns control to the router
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
    Starts a new workflow.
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

    "BUSINESS_KEY": "COMPARISON_AGENT",

    "ISSUE_INSERTION": "ISSUE_AGENT",
}


# ============================================================
# 8. EXTRACT ANALYST-APPROVED BUSINESS KEY
# ============================================================

def extract_approved_business_key(state: dict) -> list[str]:
    """
    Extracts the business key explicitly approved by the analyst.

    It does NOT automatically accept an LLM recommendation.

    Supported locations:
        state["approved_business_key"]

        state["business_key_approval_decision"]["approved_key"]

        state["business_key_approval_decision"]["selected_option"]

        state["approval_request"]["approved_key"]

        state["approval_request"]["selected_option"]
    """

    decision = (
        state.get("business_key_approval_decision") or {}
    )

    approval_request = (
        state.get("approval_request") or {}
    )

    # Check possible analyst-approved values.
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

    approved_key = [
        str(column).strip()
        for column in approved_key
        if column is not None and str(column).strip()
    ]

    if not approved_key:
        raise ValueError(
            "No business key was approved by the analyst."
        )

    if len(approved_key) != len(set(approved_key)):
        raise ValueError(
            "The approved business key contains duplicate column names."
        )

    return approved_key


# ============================================================
# 9. RESUME AFTER ANALYST APPROVAL
# ============================================================

def resume_supervisor(approved_state: dict):

    """
    Resumes a paused workflow after an explicit analyst decision.

    For BUSINESS_KEY:
        1. Reads the analyst-approved key.
        2. Saves it in approved_business_key.
        3. Routes back to COMPARISON_AGENT.
        4. Python validates the approved key again.

    For ISSUE_INSERTION:
        Explicit insertion approval and analyst identity
        are mandatory.
    """

    # Do not modify the original dictionary supplied by the caller.
    approved_state = dict(approved_state)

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

        approved_key = extract_approved_business_key(
            approved_state
        )

        # Save the analyst-approved key.
        approved_state["approved_business_key"] = (
            approved_key
        )

        # Save a consistent approval decision.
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

        # Update the active approval request.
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
            "Python will validate the approved key "
            "before record-level comparison."
        )

    # --------------------------------------------------------
    # ISSUE INSERTION APPROVAL
    # --------------------------------------------------------

    if approval_type == "ISSUE_INSERTION":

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

    # --------------------------------------------------------
    # RESUME WORKFLOW
    # --------------------------------------------------------

    approved_state["next_agent"] = next_agent

    approved_state["workflow_status"] = "IN_PROGRESS"

    approved_state["approval_required"] = False

    approved_state["approval_status"] = "APPROVED"

    return supervisor.invoke(approved_state)
