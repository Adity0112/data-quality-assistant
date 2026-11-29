
import uuid

from pipeline.ingestion import (
    get_connection,
    get_full_table_name,
    get_table_schema,
    get_table_row_count,
    get_table_preview
)

from config.settings import (
    new_data_table,
    bronze_history_table,
    catalog_name,
    schema_name
)


# ------------------------------------------------
# 1. GET SELECTED DATASET TABLE
# ------------------------------------------------

def get_dataset_table(table_name=None):

    table_name = table_name or new_data_table

    return get_full_table_name(table_name)


# ------------------------------------------------
# 2. VALIDATE COLUMN NAME
# ------------------------------------------------

def get_valid_column(column_name, table_name=None):

    table_name = table_name or new_data_table

    if not isinstance(column_name, str) or not column_name.strip():
        raise ValueError("Column name cannot be empty.")

    schema = get_table_schema(table_name)

    for column in schema:

        if column["column_name"].lower() == column_name.strip().lower():

            return column["column_name"]

    raise ValueError(
        f"Column '{column_name}' does not exist "
        f"in table '{table_name}'."
    )


# ------------------------------------------------
# 3. QUOTE COLUMN NAME
# ------------------------------------------------

def quote_column(column_name):

    return f"`{column_name.replace('`', '``')}`"


# ------------------------------------------------
# 4. EXECUTE SELECT QUERY
# ------------------------------------------------

def execute_select(query, parameters=None):

    connection = None
    cursor = None

    try:

        connection = get_connection()
        cursor = connection.cursor()

        if parameters is None:
            cursor.execute(query)

        else:
            cursor.execute(query, parameters)

        if cursor.description is None:
            return []

        columns = [
            description[0]
            for description in cursor.description
        ]

        rows = cursor.fetchall()

        return [
            dict(zip(columns, row))
            for row in rows
        ]

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# ------------------------------------------------
# 5. GET ROW USING COLUMN VALUE
# ------------------------------------------------

def get_row(column_name, value, table_name=None):

    table_name = table_name or new_data_table

    column = get_valid_column(
        column_name,
        table_name
    )

    table = get_dataset_table(table_name)

    query = f"""
        SELECT *
        FROM {table}
        WHERE {quote_column(column)} = ?
        LIMIT 10
    """

    return execute_select(query, [value])


# ------------------------------------------------
# 6. FILTER DATA
# ------------------------------------------------

def filter_data(
    column_name,
    operator,
    value,
    limit=20,
    table_name=None
):

    table_name = table_name or new_data_table

    if (
        not isinstance(limit, int)
        or isinstance(limit, bool)
        or not 1 <= limit <= 100
    ):

        raise ValueError(
            "Limit must be between 1 and 100."
        )

    column = get_valid_column(
        column_name,
        table_name
    )

    table = get_dataset_table(table_name)

    allowed_operators = [
        "=",
        "!=",
        ">",
        ">=",
        "<",
        "<=",
        "LIKE"
    ]

    operator = operator.upper().strip()

    if operator not in allowed_operators:

        raise ValueError(
            "Unsupported filter operator."
        )

    query = f"""
        SELECT *
        FROM {table}
        WHERE {quote_column(column)} {operator} ?
        LIMIT {limit}
    """

    return execute_select(query, [value])


# ------------------------------------------------
# 7. AGGREGATE DATA
# ------------------------------------------------

def aggregate_data(
    aggregation,
    column_name=None,
    group_by_column=None,
    table_name=None
):

    table_name = table_name or new_data_table

    aggregation = aggregation.upper().strip()

    allowed_aggregations = [
        "COUNT",
        "SUM",
        "AVG",
        "MIN",
        "MAX"
    ]

    if aggregation not in allowed_aggregations:

        raise ValueError(
            "Unsupported aggregation. "
            "Use COUNT, SUM, AVG, MIN, or MAX."
        )

    table = get_dataset_table(table_name)

    # --------------------------------------------
    # HANDLE COUNT(*)
    # --------------------------------------------

    if (
        aggregation == "COUNT"
        and (
            column_name is None
            or (
                isinstance(column_name, str)
                and column_name.strip() == "*"
            )
        )
    ):

        metric = "COUNT(*)"

    else:

        if not column_name:

            raise ValueError(
                f"{aggregation} requires a column name."
            )

        # Validate the requested column
        column = get_valid_column(
            column_name,
            table_name
        )

        metric = (
            f"{aggregation}({quote_column(column)})"
        )

    # --------------------------------------------
    # HANDLE GROUP BY
    # --------------------------------------------

    if group_by_column:

        group_column = get_valid_column(
            group_by_column,
            table_name
        )

        query = f"""
            SELECT
                {quote_column(group_column)} AS group_value,
                {metric} AS result
            FROM {table}
            GROUP BY {quote_column(group_column)}
            ORDER BY result DESC
            LIMIT 100
        """

    else:

        query = f"""
            SELECT
                {metric} AS result
            FROM {table}
        """

    return execute_select(query)


# ------------------------------------------------
# 8. GET SELECTED DATASET INFORMATION
# ------------------------------------------------

def get_dataset_info(table_name=None):

    table_name = table_name or new_data_table

    return {

        "table_name": table_name,

        "total_records": get_table_row_count(
            table_name
        ),

        "columns": get_table_schema(
            table_name
        ),

        "preview": get_table_preview(
            table_name,
            limit=5
        )

    }


# ------------------------------------------------
# 9. GET RECORD USING UNIQUE ROW ID
# ------------------------------------------------

def get_record_by_id(row_id):

    try:

        row_id = str(uuid.UUID(row_id))

    except (ValueError, TypeError, AttributeError):

        raise ValueError("Invalid row ID.")

    history = get_full_table_name(
        bronze_history_table
    )

    query = f"""
        SELECT *
        FROM {history}
        WHERE row_id = ?
        LIMIT 1
    """

    records = execute_select(
        query,
        [row_id]
    )

    if not records:

        return {
            "message": "No record found for this row ID.",
            "row_id": row_id
        }

    return records[0]


# ------------------------------------------------
# 10. DISCOVER ALL TABLES IN THE SCHEMA
# ------------------------------------------------

def get_schema_tables():

    catalog = quote_column(catalog_name)

    query = f"""
        SELECT
            table_name,
            table_type
        FROM {catalog}.information_schema.tables
        WHERE LOWER(table_schema) = LOWER(?)
        ORDER BY table_name
    """

    all_tables = execute_select(
        query,
        [schema_name]
    )

    internal_tables = [
        table for table in all_tables
        if (
            table["table_name"].endswith("___online_index_view")
            or table["table_name"].startswith("event_log_")
        )
    ]

    project_tables = [
        table for table in all_tables
        if (
            not table["table_name"].endswith("___online_index_view")
            and not table["table_name"].startswith("event_log_")
        )
    ]

    return {

        "catalog": catalog_name,

        "schema": schema_name,

        "total_objects": len(all_tables),

        "total_tables": len(project_tables),

        "internal_objects": len(internal_tables),

        "tables": project_tables,

        "excluded_internal_objects": internal_tables

    }


# ------------------------------------------------
# 11. GET CURRENT DATASET INFORMATION
# ------------------------------------------------

def get_dataset_version(table_name=None):

    return {
        "current_dataset": table_name or new_data_table
    }
