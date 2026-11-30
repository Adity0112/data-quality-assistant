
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
# 5. BUILD FILTER CONDITION
# ------------------------------------------------

def build_filter_condition(
    column_name,
    operator,
    value=None,
    values=None
):

    operator = str(operator).upper().strip()

    allowed_operators = [
        "=",
        "!=",
        ">",
        ">=",
        "<",
        "<=",
        "LIKE",
        "IN",
        "IS NULL",
        "IS NOT NULL"
    ]

    if operator not in allowed_operators:
        raise ValueError("Unsupported filter operator.")

    column_sql = quote_column(column_name)

    # Handle NULL conditions
    if operator == "IS NULL":
        return f"{column_sql} IS NULL", []

    if operator == "IS NOT NULL":
        return f"{column_sql} IS NOT NULL", []

    # Handle IN conditions
    if operator == "IN":

        if values is None:

            if isinstance(value, (list, tuple)):
                values = list(value)

            elif isinstance(value, str):
                values = [
                    item.strip()
                    for item in value.split(",")
                    if item.strip()
                ]

            else:
                values = [value]

        if not values:
            raise ValueError(
                "At least one value is required for IN."
            )

        placeholders = ", ".join(
            ["?"] * len(values)
        )

        condition = (
            f"{column_sql} IN ({placeholders})"
        )

        return condition, list(values)

    # Handle normal comparison conditions
    if value is None:
        raise ValueError("Filter value cannot be empty.")

    condition = f"{column_sql} {operator} ?"

    return condition, [value]


# ------------------------------------------------
# 6. GET ROW USING COLUMN VALUE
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
# 7. FILTER DATA
# ------------------------------------------------

def filter_data(
    column_name,
    operator,
    value,
    limit=20,
    table_name=None
):

    table_name = table_name or new_data_table

    # Normalize limit safely
    if isinstance(limit, bool):
        limit = 20

    try:
        limit = int(limit)
    except (ValueError, TypeError):
        limit = 20

    # Keep sample retrieval between 1 and 100
    limit = max(1, min(limit, 100))

    column = get_valid_column(
        column_name,
        table_name
    )

    table = get_dataset_table(table_name)

    condition, parameters = build_filter_condition(
        column,
        operator,
        value
    )

    query = f"""
        SELECT *
        FROM {table}
        WHERE {condition}
        LIMIT {limit}
    """

    return execute_select(query, parameters)


# ------------------------------------------------
# 8. AGGREGATE DATA WITH OPTIONAL FILTERING
# ------------------------------------------------

def aggregate_data(
    aggregation,
    column_name=None,
    group_by_column=None,
    table_name=None,
    filter_column=None,
    filter_operator="=",
    filter_value=None,
    filter_values=None
):

    table_name = table_name or new_data_table

    if not isinstance(aggregation, str):
        raise ValueError("Invalid aggregation.")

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
    # BUILD AGGREGATION METRIC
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

        column = get_valid_column(
            column_name,
            table_name
        )

        metric = (
            f"{aggregation}({quote_column(column)})"
        )

    # --------------------------------------------
    # BUILD WHERE CONDITION
    # --------------------------------------------

    where_sql = ""
    parameters = []

    if filter_column:

        valid_filter_column = get_valid_column(
            filter_column,
            table_name
        )

        condition, filter_parameters = build_filter_condition(
            valid_filter_column,
            filter_operator,
            filter_value,
            filter_values
        )

        where_sql = f"WHERE {condition}"

        parameters.extend(filter_parameters)

    # --------------------------------------------
    # BUILD GROUP BY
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
            {where_sql}
            GROUP BY {quote_column(group_column)}
            ORDER BY result DESC
            LIMIT 100
        """

    else:

        query = f"""
            SELECT
                {metric} AS result
            FROM {table}
            {where_sql}
        """

    return execute_select(query, parameters)


# ------------------------------------------------
# 9. GET SELECTED DATASET INFORMATION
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
# 10. GET RECORD USING UNIQUE ROW ID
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
# 11. DISCOVER ALL TABLES IN THE SCHEMA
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
# 12. GET CURRENT DATASET INFORMATION
# ------------------------------------------------

def get_dataset_version(table_name=None):

    return {
        "current_dataset": table_name or new_data_table
    }
