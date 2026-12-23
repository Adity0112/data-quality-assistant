
from pprint import pformat

from langchain_core.messages import (
    SystemMessage,
    HumanMessage,
    ToolMessage
)

from agent.llm import llm
from agent.tools import tools


# ============================================================
# 1. CHAT CONFIGURATION
# ============================================================

MAX_TOOL_ROUNDS = 5

# Keep SQL execution excluded until its use in chat
# is separately verified.
CHAT_TOOLS = [
    tool for tool in tools
    if tool.name != "execute_sql_tool"
]

TOOL_MAP = {
    tool.name: tool
    for tool in CHAT_TOOLS
}


# ============================================================
# 2. EXISTING AGENT ARCHITECTURE
# ============================================================

AGENT_DESCRIPTIONS = {
    "INGESTION_AGENT": (
        "Reads the incoming Databricks table or source data, "
        "and prepares schema and ingestion information."
    ),

    "DATASET_AGENT": (
        "Identifies whether incoming data belongs to an "
        "existing registered dataset or a new dataset. "
        "Handles dataset registration after analyst approval."
    ),

    "SCHEMA_MAPPING_AGENT": (
        "Maps incoming columns to the previous approved schema, "
        "checks schema compatibility, and handles normalization "
        "and mapping approval."
    ),

    "QUALITY_AGENT": (
        "Runs data-quality checks, including null values, "
        "duplicates, schema issues, and datatype validation."
    ),

    "COMPARISON_AGENT": (
        "Compares the current snapshot with the previous "
        "approved snapshot and analyzes record-level changes."
    ),

    "IMPACT_AGENT": (
        "Analyzes downstream report dependencies and identifies "
        "reports affected by data changes."
    ),

    "REPORT_AGENT": (
        "Prepares the final data-quality findings and report."
    ),

    "ISSUE_AGENT": (
        "Handles issue records and insertion only after "
        "explicit analyst approval."
    )
}


WORKFLOW_SEQUENCE = [
    "INGESTION_AGENT",
    "DATASET_AGENT",
    "SCHEMA_MAPPING_AGENT",
    "QUALITY_AGENT",
    "COMPARISON_AGENT",
    "IMPACT_AGENT",
    "REPORT_AGENT",
    "ISSUE_AGENT"
]


# ============================================================
# 3. EXTRACT ACTIVE DATASET AND SNAPSHOTS
# ============================================================

def get_active_context(state):

    table_name = (
        state.get("table_name")
        or state.get("source_table")
        or state.get("source_name")
    )

    current_snapshot_id = (
        state.get("current_snapshot_id")
    )

    previous_snapshot_id = (
        state.get("previous_approved_snapshot_id")
        or state.get("previous_snapshot_id")
    )

    return {
        "table_name": table_name,
        "current_snapshot_id": current_snapshot_id,
        "previous_snapshot_id": previous_snapshot_id
    }


# ============================================================
# 4. BUILD WORKFLOW CONTEXT
# ============================================================

def build_workflow_context(state):

    relevant_fields = [
        "source_type",
        "source_name",
        "source_table",
        "table_name",
        "dataset_id",
        "dataset_name",
        "dataset_description",
        "dataset_identification_status",
        "current_snapshot_id",
        "previous_snapshot_id",
        "previous_approved_snapshot_id",
        "snapshot_status",
        "workflow_status",
        "current_agent",
        "next_agent",
        "approval_required",
        "approval_status",
        "approval_type",
        "approval_message",
        "quality_results",
        "validation_status",
        "comparison_result",
        "comparison_results",
        "comparison_status",
        "impact_result",
        "impact_results",
        "affected_reports",
        "impact_status",
        "report_result",
        "report_status",
        "findings",
        "errors",
        "business_key_recommendation",
        "approved_business_key",
        "business_key_candidates",
        "issue_insertion_status"
    ]

    context = {}

    for field in relevant_fields:

        value = state.get(field)

        if value is not None:
            context[field] = value

    return pformat(
        context,
        width=100,
        sort_dicts=False
    )[:15000]


# ============================================================
# 5. SYSTEM PROMPT
# ============================================================

def create_system_prompt(state):

    workflow_context = build_workflow_context(state)

    active_context = get_active_context(state)

    return f"""
You are NEXUS AI, an intelligent multi-agent
Data Quality and Data Analysis Assistant.

You help analysts understand their datasets,
agents, validation results, snapshots, schema changes,
business-key recommendations, and report impacts.


============================================================
EXISTING SPECIALIST AGENTS
============================================================

{pformat(AGENT_DESCRIPTIONS, width=100)}

WORKFLOW EXECUTION ORDER:

{pformat(WORKFLOW_SEQUENCE)}


============================================================
CURRENT DATASET CONTEXT
============================================================

{pformat(active_context, width=100)}


============================================================
ACTUAL WORKFLOW RESULTS
============================================================

{workflow_context}


============================================================
YOUR RESPONSIBILITIES
============================================================

1. Answer questions about the existing NEXUS AI architecture.

2. Explain what each specialist agent does.

3. Explain the complete workflow and the responsibilities
   of each agent.

4. Answer questions using actual workflow results.

5. Use available tools when fresh Databricks information
   is required.

6. Explain validation failures using actual findings.

7. Explain differences between current and previous
   approved snapshots.

8. Explain affected reports using actual impact results.

9. Explain why analyst approval is required.

10. Explain business-key recommendations without treating
    an LLM recommendation as analyst approval.

11. Clearly distinguish available information from
    information that has not yet been generated.

12. Never invent row counts, column names, snapshot IDs,
    validation results, or report impacts.


============================================================
TOOL RULES
============================================================

Use available tools for actual database information.

Available tools include:

- null_check_tool
- duplicate_check_tool
- null_duplicate_tool
- schema_check_tool
- datatype_check_tool
- snapshot_history_tool
- compare_latest_nulls_tool
- compare_latest_snapshots_tool
- compare_selected_snapshots_tool
- compare_tables_tool
- validate_aggregation_tool
- dataset_info_tool
- get_row_tool
- filter_data_tool
- aggregate_data_tool
- get_record_by_id_tool
- schema_tables_tool

Do not claim that a tool was executed unless it actually ran.

Do not invent tool results.

Use the active dataset when the user does not specify
another table.

Use the current and previous snapshot IDs when appropriate.

Never bypass analyst approval.

Do not insert, update, or delete database records.

If information is not available, clearly say so.


============================================================
CONVERSATION STYLE
============================================================

- Answer in English.
- Use simple, beginner-friendly explanations.
- Be direct and practical.
- Use bullet points when useful.
- Remember earlier messages in this conversation.
- Understand follow-up questions using conversation history.
"""


# ============================================================
# 6. FORMAT TOOL OUTPUT
# ============================================================

def format_tool_result(result):

    try:

        return pformat(
            result,
            width=100,
            sort_dicts=False
        )

    except Exception:

        return str(result)


# ============================================================
# 7. ADD DEFAULT DATASET AND SNAPSHOT ARGUMENTS
# ============================================================

def prepare_tool_arguments(tool_name, tool_args, state):

    args = dict(tool_args or {})

    context = get_active_context(state)

    table_name = context["table_name"]

    current_snapshot = context["current_snapshot_id"]

    previous_snapshot = context["previous_snapshot_id"]

    # --------------------------------------------------------
    # DATASET ARGUMENTS
    # --------------------------------------------------------

    table_argument_tools = {
        "dataset_info_tool": "table_name",
        "get_row_tool": "table_name",
        "filter_data_tool": "table_name",
        "aggregate_data_tool": "table_name",
        "snapshot_history_tool": "source_table",
        "compare_latest_nulls_tool": "source_table",
        "compare_latest_snapshots_tool": "source_table",
        "compare_selected_snapshots_tool": "source_table"
    }

    argument_name = table_argument_tools.get(tool_name)

    if (
        argument_name
        and not args.get(argument_name)
        and table_name
    ):

        args[argument_name] = table_name

    # --------------------------------------------------------
    # CURRENT SNAPSHOT ARGUMENTS
    # --------------------------------------------------------

    current_snapshot_tools = {
        "null_check_tool": "snapshot_id",
        "duplicate_check_tool": "snapshot_id",
        "null_duplicate_tool": "snapshot_id"
    }

    argument_name = current_snapshot_tools.get(tool_name)

    if (
        argument_name
        and not args.get(argument_name)
        and current_snapshot
    ):

        args[argument_name] = current_snapshot

    # --------------------------------------------------------
    # PREVIOUS AND CURRENT SNAPSHOT ARGUMENTS
    # --------------------------------------------------------

    if tool_name == "schema_check_tool":

        if not args.get("snapshot_id_1") and previous_snapshot:
            args["snapshot_id_1"] = previous_snapshot

        if not args.get("snapshot_id_2") and current_snapshot:
            args["snapshot_id_2"] = current_snapshot

    if tool_name == "datatype_check_tool":

        if (
            not args.get("previous_snapshot_id")
            and previous_snapshot
        ):
            args["previous_snapshot_id"] = previous_snapshot

        if (
            not args.get("current_snapshot_id")
            and current_snapshot
        ):
            args["current_snapshot_id"] = current_snapshot

    return args


# ============================================================
# 8. EXECUTE LLM TOOL CALLS
# ============================================================

def execute_tool_call(tool_call, state):

    tool_name = tool_call.get("name")

    tool_args = tool_call.get("args", {})

    if tool_name not in TOOL_MAP:

        return (
            f"Tool '{tool_name}' is not available "
            "for analyst conversations."
        )

    selected_tool = TOOL_MAP[tool_name]

    tool_args = prepare_tool_arguments(
        tool_name,
        tool_args,
        state
    )

    print(f"\n[NEXUS TOOL] Executing: {tool_name}")

    try:

        result = selected_tool.invoke(tool_args)

        print("[NEXUS TOOL] Completed.")

        return format_tool_result(result)

    except Exception as error:

        print("[NEXUS TOOL] Failed:", error)

        return f"Tool execution failed: {str(error)}"


# ============================================================
# 9. TERMINAL CHAT
# ============================================================

def run_terminal_chat(state):

    print("\n")
    print("=" * 75)
    print("NEXUS AI - ANALYST CHAT")
    print("=" * 75)

    context = get_active_context(state)

    print("\nWorkflow status:", state.get("workflow_status"))

    print("Dataset:", state.get("dataset_name"))

    print("Source table:", context.get("table_name"))

    print("Current snapshot:", context.get("current_snapshot_id"))

    print("Previous approved snapshot:", context.get("previous_snapshot_id"))

    print("\nYou can ask questions about:")

    print("- Your NEXUS AI agents")
    print("- Dataset identification")
    print("- Schema mapping and normalization")
    print("- Data quality validation")
    print("- Snapshot comparisons")
    print("- Business-key recommendations")
    print("- Report impact analysis")
    print("- Final quality reports")

    print("\nType 'exit' or 'quit' to close the chat.")

    if not CHAT_TOOLS:

        print("\nNo tools are available for the chat.")
        return

    try:

        llm_with_tools = llm.bind_tools(CHAT_TOOLS)

    except Exception as error:

        print("\nCould not connect tools to the LLM.")
        print(error)
        return

    messages = [
        SystemMessage(
            content=create_system_prompt(state)
        )
    ]

    # --------------------------------------------------------
    # CONVERSATION LOOP
    # --------------------------------------------------------

    while True:

        try:

            user_input = input("\nYou: ").strip()

            if not user_input:
                continue

            if user_input.lower() in ["exit", "quit"]:
                print("\nNEXUS AI chat closed.")
                break

            messages.append(
                HumanMessage(content=user_input)
            )

            # ------------------------------------------------
            # LLM + TOOL EXECUTION LOOP
            # ------------------------------------------------

            for round_number in range(MAX_TOOL_ROUNDS):

                response = llm_with_tools.invoke(messages)

                messages.append(response)

                tool_calls = getattr(
                    response,
                    "tool_calls",
                    []
                )

                # Final response without tool calls.
                if not tool_calls:

                    print("\nNEXUS AI:")

                    if isinstance(response.content, str):
                        print(response.content)
                    else:
                        print(format_tool_result(response.content))

                    break

                # Execute requested tools.
                for tool_call in tool_calls:

                    result = execute_tool_call(
                        tool_call,
                        state
                    )

                    messages.append(
                        ToolMessage(
                            content=result,
                            tool_call_id=tool_call["id"]
                        )
                    )

            else:

                print(
                    "\nNEXUS AI: Tool execution limit reached. "
                    "Please try a more specific question."
                )

        except KeyboardInterrupt:

            print("\n\nNEXUS AI chat interrupted.")
            break

        except Exception as error:

            print("\nCHAT ERROR:")
            print(error)

            print(
                "\nYou can continue asking another question."
            )
