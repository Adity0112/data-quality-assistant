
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

# SQL execution is temporarily excluded until its
# read-only restrictions have been verified.
CHAT_TOOLS = [
    tool for tool in tools
    if tool.name != "execute_sql_tool"
]

TOOL_MAP = {
    tool.name: tool
    for tool in CHAT_TOOLS
}


# ============================================================
# 2. BUILD WORKFLOW CONTEXT
# ============================================================

def build_workflow_context(state):
    """
    Give the LLM useful workflow information without
    passing large datasets or DataFrames into its prompt.
    """

    relevant_fields = [
        "source_name",
        "source_table",
        "dataset_id",
        "dataset_name",
        "dataset_identification_status",
        "current_snapshot_id",
        "previous_snapshot_id",
        "previous_approved_snapshot_id",
        "workflow_status",
        "current_agent",
        "next_agent",
        "approval_required",
        "approval_status",
        "approval_type",
        "quality_results",
        "comparison_result",
        "impact_result",
        "report_result",
        "findings",
        "errors"
    ]

    context = {}

    for field in relevant_fields:

        value = state.get(field)

        if value is not None:
            context[field] = value

    context_text = pformat(
        context,
        width=100,
        sort_dicts=False
    )

    # Prevent an unnecessarily large prompt.
    return context_text[:15000]


# ============================================================
# 3. SYSTEM INSTRUCTIONS
# ============================================================

def create_system_prompt(state):

    workflow_context = build_workflow_context(state)

    return f"""
You are NEXUS AI, an intelligent data quality assistant.

You help data analysts understand datasets, validation
results, snapshots, schema changes, and report impacts.

CURRENT WORKFLOW INFORMATION:
{workflow_context}


YOUR RESPONSIBILITIES:

1. Understand the analyst's question.
2. Use the available tools when real database information
   is required.
3. Explain tool results in simple, clear English.
4. Use the workflow information when it is relevant.
5. Clearly distinguish confirmed facts from assumptions.
6. If information is unavailable, say so.
7. Never invent row counts, null counts, duplicate counts,
   snapshot IDs, validation results, or report impacts.
8. Explain why a validation check failed when the actual
   results provide enough information.
9. If a business key or analyst approval is required,
   explain why it is required.

TOOL RULES:

- Use the available tools for database questions.
- Do not guess tool results.
- Do not claim a tool was executed if it was not.
- Use the appropriate dataset/table argument when needed.
- Do not make changes to datasets or database records.
- Do not bypass human approval checkpoints.

CONVERSATION STYLE:

- Answer in English.
- Use beginner-friendly explanations.
- Be direct and practical.
- Use bullet points when they improve clarity.
"""


# ============================================================
# 4. FORMAT TOOL OUTPUT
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
# 5. EXECUTE LLM TOOL CALLS
# ============================================================

def execute_tool_call(tool_call):
    """
    Execute one tool selected by the LLM.
    """

    tool_name = tool_call.get("name")
    tool_args = tool_call.get("args", {})

    if tool_name not in TOOL_MAP:

        return (
            f"Tool '{tool_name}' is not available "
            "for analyst conversations."
        )

    selected_tool = TOOL_MAP[tool_name]

    print(f"\n[NEXUS TOOL] Executing: {tool_name}")

    try:

        result = selected_tool.invoke(tool_args)

        print("[NEXUS TOOL] Completed.")

        return format_tool_result(result)

    except Exception as error:

        print("[NEXUS TOOL] Failed:", error)

        return (
            f"Tool execution failed: {str(error)}"
        )


# ============================================================
# 6. TERMINAL CHAT
# ============================================================

def run_terminal_chat(state):

    print("\n")
    print("=" * 75)
    print("NEXUS AI - ANALYST CHAT")
    print("=" * 75)

    print("\nWorkflow status:", state.get("workflow_status"))
    print("Dataset:", state.get("dataset_name"))
    print("\nAsk questions about your dataset and validation results.")
    print("Type 'exit' or 'quit' to close the chat.")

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

                # No tool call: display final LLM response.
                if not tool_calls:

                    print("\nNEXUS AI:")

                    if isinstance(response.content, str):
                        print(response.content)
                    else:
                        print(format_tool_result(response.content))

                    break

                # Execute tools selected by the LLM.
                for tool_call in tool_calls:

                    result = execute_tool_call(
                        tool_call
                    )

                    messages.append(
                        ToolMessage(
                            content=result,
                            tool_call_id=tool_call["id"]
                        )
                    )

            else:

                print(
                    "\nNEXUS AI: I reached the tool execution "
                    "limit for this question. Please try a "
                    "more specific question."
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
