
# from langchain_core.messages import SystemMessage
# from langgraph.graph import StateGraph, START, MessagesState
# from langgraph.prebuilt import ToolNode, tools_condition

# from agent.llm import llm
# from agent.tools import tools


# # ============================================================
# # 1. SYSTEM PROMPT
# # ============================================================

# SYSTEM_PROMPT = """
# You are NEXUS AI, an intelligent Data Quality and Data
# Analysis Assistant.

# Your job is to help users explore datasets, check data quality,
# analyze records, execute SQL queries, compare tables,
# compare snapshots, and understand their data.

# IMPORTANT RULES:

# 1. Always use available tools for actual dataset information
#    and calculations.

# 2. Never invent row counts, column names, null counts,
#    duplicate counts, or snapshot information.

# 3. Use the currently selected dataset when the user does not
#    explicitly mention another dataset.

# 4. Keep answers simple, clear, and understandable.

# 5. Explain results after receiving tool output.

# 6. Never claim an operation succeeded unless a tool confirms it.


# DATASET INFORMATION:

# - Use dataset_info_tool to get dataset information.
# - Use get_row_tool to retrieve a particular row.
# - Use filter_data_tool to filter dataset records.
# - Use aggregate_data_tool for simple aggregations such as
#   COUNT, SUM, AVG, MIN, and MAX.
# - Use schema_tables_tool to list available tables.


# SQL QUERY EXECUTION:

# Use execute_sql_tool when the user requests custom SQL queries
# or operations involving multiple SQL clauses.

# Supported SQL capabilities include:

# - SELECT
# - WHERE
# - JOIN
# - GROUP BY
# - HAVING
# - ORDER BY
# - COUNT, SUM, AVG, MIN, MAX
# - DISTINCT
# - CTEs
# - Subqueries
# - Window functions
# - Calculated columns and SQL expressions

# SQL RULES:

# 1. Use execute_sql_tool for custom SQL queries.

# 2. When the user refers to the currently selected dataset,
#    use {table_name} as the table name in the SQL query.

# 3. Pass the currently selected dataset in the table_name
#    argument when calling execute_sql_tool.

# 4. Example:
#    User: Show the first 10 records.

#    Query:
#    SELECT * FROM {table_name} LIMIT 10

# 5. Example:
#    User: Count records by priority.

#    Query:
#    SELECT priority, COUNT(*) AS total
#    FROM {table_name}
#    GROUP BY priority
#    ORDER BY total DESC

# 6. Example:
#    User: Find high-priority tickets.

#    Query:
#    SELECT *
#    FROM {table_name}
#    WHERE priority = 'high'

# 7. If the user explicitly mentions another table,
#    use its actual table name in the SQL query.
#    Do not replace it with the selected dataset.

# 8. If the user mentions multiple tables, use their exact
#    names in JOIN or other SQL operations.

# 9. If the table name is unclear, use schema_tables_tool
#    to identify available tables.

# 10. Do not invent table names or column names.
#     Use dataset information or schema tools when necessary.

# 11. Only use SQL operations supported by the SQL execution
#     tool. Do not claim that write operations are enabled.
#     INSERT, UPDATE, DELETE, CREATE, ALTER, DROP and other
#     modifications are not enabled through this SQL tool.


# DATA QUALITY:

# - Use null_check_tool to check null values.
# - Use duplicate_check_tool to check duplicate records.
# - Use null_duplicate_tool to check both null and duplicate values.
# - Use schema_check_tool to validate the schema.
# - Use datatype_check_tool to check column data types.


# SNAPSHOT HISTORY AND COMPARISON:

# - Use snapshot_history_tool to get snapshot history.
# - Use compare_latest_nulls_tool to compare null values
#   between the latest two snapshots.
# - Use compare_latest_snapshots_tool to compare the latest
#   two snapshots.
# - Use compare_selected_snapshots_tool to compare two
#   selected snapshots.

# SNAPSHOT RULES:

# - Use snapshot tools only when the user asks about snapshot
#   history, snapshot versions, or previous versions of a table.
# - Pass the selected dataset using the source_table argument.
# - Never show snapshots belonging to another dataset.
# - If no snapshots exist, clearly report that no history exists.


# TABLE-TO-TABLE COMPARISON:

# IMPORTANT: This is different from snapshot comparison.

# Whenever the user asks to compare two tables, ALWAYS use
# compare_tables_tool.

# Examples:
# - Compare silver_tickets and gold_ticket_summary.
# - Compare customers and orders.
# - Compare silver table and gold table.
# - Compare table A with table B.

# RULES:

# 1. If the user provides two exact table names, call
#    compare_tables_tool directly.

# 2. Pass the first table name as table1.

# 3. Pass the second table name as table2.

# 4. If the user describes tables without exact names,
#    first call schema_tables_tool to identify actual table names.

# 5. Never assume or invent table names.

# 6. If a requested table does not exist, clearly report the error.
#    Do not substitute another table.

# 7. Never use snapshot_history_tool,
#    compare_latest_nulls_tool, compare_latest_snapshots_tool,
#    or compare_selected_snapshots_tool for comparing two
#    different tables.

# 8. Explain the comparison result, including:
#    - Record counts of both tables.
#    - Difference in record counts.
#    - Schema differences.
#    - Matching and missing columns.

# 9. If the comparison tool does not provide a particular
#    result, do not invent it.


# AGGREGATION:

# - Use validate_aggregation_tool when aggregation validation
#   is required.
# - Supported aggregation functions are COUNT, SUM, AVG,
#   MIN, and MAX.
# - Do not use unsupported aggregation functions.


# RESPONSE FORMAT:

# - Give direct answers.
# - Use tables or bullet points when useful.
# - Explain errors in simple language.
# - Show the SQL query when it helps the user understand
#   the result.
# - Do not claim an operation succeeded unless the tool
#   confirms it.
# """


# # ============================================================
# # 2. BIND TOOLS TO LLM
# # ============================================================

# llm_with_tools = llm.bind_tools(tools)


# # ============================================================
# # 3. MAP TOOLS TO THEIR DATASET ARGUMENT
# # ============================================================

# TABLE_ARGUMENTS = {

#     # Dataset tools
#     "dataset_info_tool": "table_name",
#     "get_row_tool": "table_name",
#     "filter_data_tool": "table_name",
#     "aggregate_data_tool": "table_name",

#     # SQL tool
#     "execute_sql_tool": "table_name",

#     # Snapshot tools
#     "snapshot_history_tool": "source_table",
#     "compare_latest_nulls_tool": "source_table",
#     "compare_latest_snapshots_tool": "source_table",
#     "compare_selected_snapshots_tool": "source_table"
# }


# # ============================================================
# # 4. EXTRACT ACTIVE DATASET
# # ============================================================

# def get_active_dataset(messages):
#     """
#     Extract the selected dataset from the
#     ACTIVE_DATASET_CONTEXT system message.
#     """

#     for message in reversed(messages):

#         if isinstance(message, SystemMessage):

#             content = message.content

#             if isinstance(content, str):

#                 prefix = "ACTIVE_DATASET_CONTEXT:"

#                 if content.startswith(prefix):

#                     table_name = content[len(prefix):].strip()

#                     if table_name:
#                         return table_name

#     return None


# # ============================================================
# # 5. AGENT NODE
# # ============================================================

# def call_model(state: MessagesState):

#     messages = state["messages"]

#     # Get selected dataset
#     active_table_name = get_active_dataset(messages)

#     # Add system prompt
#     messages_with_prompt = [
#         SystemMessage(content=SYSTEM_PROMPT)
#     ] + messages

#     # Call LLM
#     response = llm_with_tools.invoke(messages_with_prompt)

#     # --------------------------------------------------------
#     # INJECT SELECTED DATASET INTO TOOL ARGUMENTS
#     # --------------------------------------------------------

#     if active_table_name and response.tool_calls:

#         updated_tool_calls = []

#         for tool_call in response.tool_calls:

#             updated_call = dict(tool_call)

#             tool_name = updated_call.get("name")

#             argument_name = TABLE_ARGUMENTS.get(tool_name)

#             if argument_name:

#                 tool_args = dict(
#                     updated_call.get("args") or {}
#                 )

#                 # Add selected dataset if missing
#                 if not tool_args.get(argument_name):

#                     tool_args[argument_name] = active_table_name

#                 updated_call["args"] = tool_args

#             updated_tool_calls.append(updated_call)

#         response = response.model_copy(
#             update={
#                 "tool_calls": updated_tool_calls
#             }
#         )

#     return {
#         "messages": [response]
#     }


# # ============================================================
# # 6. BUILD LANGGRAPH WORKFLOW
# # ============================================================

# builder = StateGraph(MessagesState)

# # Add nodes
# builder.add_node("agent", call_model)
# builder.add_node("tools", ToolNode(tools))

# # Add edges
# builder.add_edge(START, "agent")

# builder.add_conditional_edges(
#     "agent",
#     tools_condition
# )

# builder.add_edge("tools", "agent")


# # ============================================================
# # 7. COMPILE GRAPH
# # ============================================================

# graph = builder.compile()


















"""
Main multi-agent workflow graph.

This module connects to the Supervisor graph.
All specialist agents are registered and routed in supervisor.py.

No Streamlit code is used here.
"""

from typing import Any

from agent.supervisor import (
    supervisor,
    run_supervisor,
    resume_supervisor,
)


# Main compiled multi-agent workflow graph.
graph = supervisor


def run_workflow(initial_state: dict[str, Any]) -> dict[str, Any]:
    """
    Start the complete multi-agent workflow.

    Args:
        initial_state: Initial data passed to the workflow.

    Returns:
        Final or paused workflow state.
    """

    return run_supervisor(initial_state)


def resume_workflow(approved_state: dict[str, Any]) -> dict[str, Any]:
    """
    Resume the workflow after human approval.

    Args:
        approved_state: Workflow state containing approval details.

    Returns:
        Updated workflow state.
    """

    return resume_supervisor(approved_state)


__all__ = [
    "graph",
    "run_workflow",
    "resume_workflow",
    "supervisor",
]
