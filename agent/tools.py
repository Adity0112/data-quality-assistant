
from langchain_core.tools import tool
from pipeline.sql_executor import execute_sql_query
from pipeline.ingestion import get_full_table_name

# ------------------------------------------------
# PIPELINE IMPORTS
# ------------------------------------------------

from pipeline.null_duplicate_check import (
    check_null_values,
    check_duplicates,
    run_null_duplicate_check,
    compare_latest_snapshot_nulls
)

from pipeline.schema_check import run_schema_check
from pipeline.datatypecheck import run_datatype_check

from pipeline.snapshot_manager import (
    get_bronze_history,
    validate_snapshot_id,
    validate_same_table_snapshots
)

from pipeline.snapshot_comparison import (
    compare_snapshots,
    compare_latest_snapshots
)

from pipeline.data_query import (
    get_dataset_info,
    get_row,
    filter_data,
    aggregate_data,
    get_record_by_id,
    get_schema_tables
)

from pipeline.comparison import (
    compare_record_counts,
    get_comparable_schema,
    validate_aggregated_table
)


# ================================================================
# 1. NULL CHECK TOOL
# ================================================================

@tool
def null_check_tool(snapshot_id: str):
    """Check null values in a particular snapshot."""
    return check_null_values(snapshot_id)


# ================================================================
# 2. DUPLICATE CHECK TOOL
# ================================================================

@tool
def duplicate_check_tool(snapshot_id: str):
    """Check duplicate records in a particular snapshot."""
    return check_duplicates(snapshot_id)


# ================================================================
# 3. NULL AND DUPLICATE CHECK TOOL
# ================================================================

@tool
def null_duplicate_tool(snapshot_id: str):
    """Perform null-value and duplicate-record checks on a snapshot."""
    return run_null_duplicate_check(snapshot_id)


# ================================================================
# 4. SCHEMA COMPARISON TOOL
# ================================================================

@tool
def schema_check_tool(snapshot_id_1: str, snapshot_id_2: str):
    """Compare the schemas of two snapshots of the same table."""
    return run_schema_check(snapshot_id_1, snapshot_id_2)


# ================================================================
# 5. DATATYPE COMPARISON TOOL
# ================================================================

@tool
def datatype_check_tool(
    previous_snapshot_id: str,
    current_snapshot_id: str
):
    """Compare column data types between two snapshots."""

    return run_datatype_check(
        previous_snapshot_id,
        current_snapshot_id
    )


# ================================================================
# 6. SNAPSHOT HISTORY TOOL
# ================================================================

@tool
def snapshot_history_tool(source_table: str = ""):
    """Get snapshot history only for the requested source table."""

    if not source_table or not source_table.strip():
        return "Please select a dataset to view its snapshot history."

    source_table = source_table.strip()

    history = get_bronze_history(source_table)

    if not history:
        return (
            f"No snapshot history is available for the selected "
            f"table '{source_table}'."
        )

    return history


# ================================================================
# 7. LATEST SNAPSHOT NULL COMPARISON TOOL
# ================================================================

@tool
def compare_latest_nulls_tool(source_table: str = ""):
    """Compare null values between the latest two snapshots of a table."""

    if not source_table or not source_table.strip():
        return "Please select a dataset before comparing snapshots."

    source_table = source_table.strip()

    history = get_bronze_history(source_table)

    if not history:
        return {
            "message": (
                f"No snapshot history is available for the selected "
                f"table '{source_table}'."
            )
        }

    if len(history) < 2:
        return {
            "message": (
                f"Only {len(history)} snapshot(s) found for "
                f"'{source_table}'. At least two snapshots are "
                "required for comparison."
            )
        }

    return compare_latest_snapshot_nulls(source_table)


# ================================================================
# 8. LATEST SNAPSHOT COMPARISON TOOL
# ================================================================

@tool
def compare_latest_snapshots_tool(source_table: str = ""):
    """Compare record counts, nulls, duplicates, schema and data types."""

    if not source_table or not source_table.strip():
        return "Please select a dataset before comparing snapshots."

    source_table = source_table.strip()

    history = get_bronze_history(source_table)

    if not history:
        return {
            "message": (
                f"No snapshot history is available for the selected "
                f"table '{source_table}'."
            )
        }

    if len(history) < 2:
        return {
            "message": (
                f"Only {len(history)} snapshot(s) found for "
                f"'{source_table}'. At least two snapshots are "
                "required for comparison."
            )
        }

    return compare_latest_snapshots(source_table)


# ================================================================
# 9. SNAPSHOT POSITION HELPER
# ================================================================

def is_snapshot_position(value: str) -> bool:

    if not isinstance(value, str):
        return False

    value = value.strip().lower()

    if value in ("latest", "oldest"):
        return True

    if value.isdigit():
        return True

    if value.startswith("snapshot "):
        return value.replace("snapshot ", "").strip().isdigit()

    return False


# ================================================================
# 10. SELECTED SNAPSHOT COMPARISON TOOL
# ================================================================

@tool
def compare_selected_snapshots_tool(
    snapshot_1: str,
    snapshot_2: str,
    source_table: str = ""
):
    """Compare two selected snapshots using positions or UUIDs."""

    snapshot_1 = str(snapshot_1).strip()
    snapshot_2 = str(snapshot_2).strip()

    position_1 = is_snapshot_position(snapshot_1)
    position_2 = is_snapshot_position(snapshot_2)

    if (position_1 or position_2) and not source_table:
        return {
            "error": (
                "Please provide the source table name "
                "when selecting snapshots by position."
            )
        }

    if not source_table:

        try:
            snapshot_1 = validate_snapshot_id(snapshot_1)
            snapshot_2 = validate_snapshot_id(snapshot_2)

            source_table = validate_same_table_snapshots(
                snapshot_1,
                snapshot_2
            )

        except Exception as error:
            return {"error": str(error)}

    history = get_bronze_history(source_table)

    if not history:
        return {
            "error": (
                f"No snapshot history is available for "
                f"the selected table '{source_table}'."
            )
        }

    def resolve_snapshot(value):

        value = str(value).strip()
        normalized = value.lower()

        if normalized == "latest":
            index = 0

        elif normalized == "oldest":
            index = len(history) - 1

        elif normalized.startswith("snapshot "):
            number = int(
                normalized.replace("snapshot ", "").strip()
            )
            index = number - 1

        elif normalized.isdigit():
            number = int(normalized)
            index = number - 1

        else:

            snapshot_id = validate_snapshot_id(value)

            matching_snapshot = next(
                (
                    item for item in history
                    if str(item["snapshot_id"]) == snapshot_id
                ),
                None
            )

            if matching_snapshot is None:
                raise ValueError(
                    f"Snapshot {snapshot_id} does not belong "
                    f"to table {source_table}."
                )

            return snapshot_id

        if index < 0 or index >= len(history):
            raise ValueError(
                f"Snapshot position {value} is not available. "
                f"This table has {len(history)} snapshots."
            )

        return history[index]["snapshot_id"]

    try:

        resolved_snapshot_1 = resolve_snapshot(snapshot_1)
        resolved_snapshot_2 = resolve_snapshot(snapshot_2)

        validate_same_table_snapshots(
            resolved_snapshot_1,
            resolved_snapshot_2
        )

        return compare_snapshots(
            resolved_snapshot_1,
            resolved_snapshot_2
        )

    except Exception as error:
        return {"error": str(error)}


# ================================================================
# 11. TABLE-TO-TABLE COMPARISON TOOL
# ================================================================

@tool
def compare_tables_tool(table1: str, table2: str):
    """Compare record counts and schemas of two Databricks tables."""

    try:

        count_comparison = compare_record_counts(
            table1,
            table2
        )

        schema_comparison = get_comparable_schema(
            table1,
            table2
        )

        return {
            "table_1": table1,
            "table_2": table2,
            "record_count_comparison": count_comparison,
            "schema_comparison": schema_comparison
        }

    except Exception as error:
        return {"error": str(error)}


# ================================================================
# 12. AGGREGATION VALIDATION TOOL
# ================================================================

@tool
def validate_aggregation_tool(
    source_table: str,
    gold_table: str,
    group_columns: list[str],
    gold_count_column: str = "total_tickets"
):
    """Validate a Gold aggregation against its source table."""

    return validate_aggregated_table(
        source_table,
        gold_table,
        group_columns,
        gold_count_column
    )


# ================================================================
# 13. DATASET INFORMATION TOOL
# ================================================================

@tool
def dataset_info_tool(table_name: str = ""):
    """Get information about a selected Databricks table."""

    return get_dataset_info(
        table_name or None
    )


# ================================================================
# 14. GET ROW TOOL
# ================================================================

@tool
def get_row_tool(
    column_name: str,
    value: str,
    table_name: str = ""
):
    """Retrieve records matching a column and value."""

    return get_row(
        column_name,
        value,
        table_name or None
    )


# ================================================================
# 15. FILTER DATA TOOL
# ================================================================

@tool
def filter_data_tool(
    column_name: str,
    operator: str,
    value: str,
    limit: int = 20,
    table_name: str = ""
):
    """Filter records from the selected table."""

    return filter_data(
        column_name=column_name,
        operator=operator,
        value=value,
        limit=limit,
        table_name=table_name or None
    )


# ================================================================
# 16. AGGREGATE DATA TOOL
# ================================================================

@tool
def aggregate_data_tool(
    aggregation: str,
    column_name: str = "",
    group_by_column: str = "",
    table_name: str = "",
    filter_column: str = "",
    filter_operator: str = "=",
    filter_value: str = "",
    filter_values: list[str] | None = None
):
    """Perform aggregation and grouping on the selected Databricks table."""

    allowed_aggregations = [
        "COUNT",
        "SUM",
        "AVG",
        "MIN",
        "MAX"
    ]

    aggregation = aggregation.strip().upper()

    if aggregation not in allowed_aggregations:
        return {
            "error": (
                "Unsupported aggregation. "
                "Use COUNT, SUM, AVG, MIN, or MAX."
            )
        }

    return aggregate_data(
        aggregation=aggregation,
        column_name=column_name or None,
        group_by_column=group_by_column or None,
        table_name=table_name or None,
        filter_column=filter_column or None,
        filter_operator=filter_operator,
        filter_value=filter_value if filter_value != "" else None,
        filter_values=filter_values
    )


# ================================================================
# 17. GET RECORD BY ID TOOL
# ================================================================

@tool
def get_record_by_id_tool(row_id: str):
    """Retrieve a record using its unique row ID."""
    return get_record_by_id(row_id)


# ================================================================
# 18. SCHEMA TABLES TOOL
# ================================================================

@tool
def schema_tables_tool():
    """Get available tables in the configured Databricks schema."""
    return get_schema_tables()



# ================================================================
# 19. SQL QUERY EXECUTION TOOL
# ================================================================

@tool
def execute_sql_tool(
    query: str,
    table_name: str = "",
    limit: int = 500
):
    """
    Execute a SQL query on Databricks.

    Supports read queries such as SELECT, WHERE, JOIN,
    GROUP BY, HAVING, ORDER BY, CTEs, subqueries and
    window functions.

    Use {table_name} in the query to refer to the
    currently selected dataset.

    Write operations are not enabled through this tool.
    They require a separate explicit confirmation workflow.
    """

    try:

        if not isinstance(query, str) or not query.strip():
            return {"error": "Please provide a SQL query."}

        # Replace the selected dataset placeholder safely.
        if "{table_name}" in query:

            if not table_name or not table_name.strip():
                return {
                    "error": (
                        "No dataset is selected. "
                        "Please select a dataset or provide a table name."
                    )
                }

            full_table_name = get_full_table_name(
                table_name.strip()
            )

            query = query.replace(
                "{table_name}",
                full_table_name
            )

        return execute_sql_query(
            query=query,
            confirmed=False,
            limit=limit
        )

    except Exception as error:
        return {
            "error": str(error)
        }


# ================================================================
# REGISTER ALL TOOLS
# ================================================================

tools = [
    null_check_tool,
    duplicate_check_tool,
    null_duplicate_tool,
    schema_check_tool,
    datatype_check_tool,
    snapshot_history_tool,
    compare_latest_nulls_tool,
    compare_latest_snapshots_tool,
    compare_selected_snapshots_tool,
    compare_tables_tool,
    validate_aggregation_tool,
    dataset_info_tool,
    get_row_tool,
    filter_data_tool,
    aggregate_data_tool,
    get_record_by_id_tool,
    schema_tables_tool,
    execute_sql_tool
]
