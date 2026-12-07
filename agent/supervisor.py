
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

    A new workflow starts with ingestion.
    A resumed workflow starts with the agent that needs
    to continue after analyst approval.
    """

    next_agent = state.get("next_agent")

    if not next_agent:
        next_agent = "INGESTION_AGENT"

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

    Stops the workflow when:
    - Analyst approval is required.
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
# 4. BUILD SUPERVISOR GRAPH
# ============================================================

def create_supervisor_graph():

    workflow = StateGraph(WorkflowState)

    # Entry node
    workflow.add_node("supervisor_entry", supervisor_entry)

    # Specialist agent nodes
    for node_name, agent_function in AGENT_FUNCTIONS.items():
        workflow.add_node(node_name, agent_function)

    # Start
    workflow.add_edge(START, "supervisor_entry")

    # Entry routes to the correct agent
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

    # Every specialist agent returns control to the router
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

    Example:
        result = run_supervisor({
            "source_type": "FILE_UPLOAD",
            "file_path": "data/sales.csv",
            "source_name": "sales.csv"
        })
    """

    return supervisor.invoke(initial_state)


# ============================================================
# 7. RESUME AFTER ANALYST APPROVAL
# ============================================================

APPROVAL_RESUME_AGENTS = {
    "DATASET_IDENTIFICATION": "DATASET_AGENT",
    "NEW_DATASET_REGISTRATION": "DATASET_AGENT",
    "FIRST_SNAPSHOT_BASELINE": "SCHEMA_MAPPING_AGENT",
    "SCHEMA_MAPPING": "SCHEMA_MAPPING_AGENT",
    "BUSINESS_KEY": "COMPARISON_AGENT",
    "ISSUE_INSERTION": "ISSUE_AGENT",
}


def resume_supervisor(approved_state: dict):
    """
    Resumes a paused workflow after an analyst decision.

    The caller must explicitly provide the approval decision.
    This function does not approve anything automatically.
    """

    approval_status = approved_state.get("approval_status")

    if approval_status != "APPROVED":
        raise ValueError(
            "Cannot resume workflow: analyst approval is required."
        )

    approval_type = approved_state.get("approval_type")

    next_agent = APPROVAL_RESUME_AGENTS.get(approval_type)

    if not next_agent:
        raise ValueError(
            f"Unsupported approval type: {approval_type}"
        )

    # Issue insertion requires an explicit insertion approval
    if approval_type == "ISSUE_INSERTION":
        if approved_state.get("issue_insertion_approved") is not True:
            raise ValueError(
                "Issue insertion has not been explicitly approved."
            )

        if not approved_state.get("approved_by"):
            raise ValueError(
                "Analyst identity is required for issue insertion."
            )

    approved_state["next_agent"] = next_agent
    approved_state["workflow_status"] = "IN_PROGRESS"

    return supervisor.invoke(approved_state)
