
import re
import time

from pipeline.ingestion import (
    get_connection,
    validate_identifier,
    catalog_name,
    schema_name
)


# ============================================================
# 1. SQL QUERY VALIDATION
# ============================================================

READ_ONLY_COMMANDS = {
    "SELECT",
    "WITH",
    "SHOW",
    "DESCRIBE",
    "DESC",
    "EXPLAIN"
}

MODIFICATION_COMMANDS = {
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "CREATE",
    "ALTER",
    "DROP",
    "TRUNCATE"
}


def validate_sql_query(query):

    if not isinstance(query, str) or not query.strip():
        raise ValueError("SQL query cannot be empty.")

    query = query.strip()

    # Remove trailing semicolon
    query = query.rstrip(";").strip()

    # Reject multiple SQL statements
    if ";" in query:
        raise ValueError(
            "Only one SQL statement is allowed at a time."
        )

    # Reject SQL comments to avoid bypassing validation
    if "--" in query or "/*" in query or "*/" in query:
        raise ValueError(
            "SQL comments are not allowed."
        )

    # Identify the first SQL keyword
    match = re.match(
        r"^\s*([A-Za-z]+)",
        query
    )

    if not match:
        raise ValueError("Invalid SQL query.")

    command = match.group(1).upper()

    if command in READ_ONLY_COMMANDS:
        return query, "READ"

    if command in MODIFICATION_COMMANDS:
        return query, "WRITE"

    raise ValueError(
        f"SQL command '{command}' is not supported."
    )


# ============================================================
# 2. EXECUTE SQL QUERY
# ============================================================

def execute_sql_query(
    query,
    confirmed=False,
    limit=500
):

    query, query_type = validate_sql_query(query)

    if query_type == "WRITE" and not confirmed:
        return {
            "status": "CONFIRMATION_REQUIRED",
            "message": (
                "This query modifies data or database objects. "
                "Please explicitly confirm before execution."
            ),
            "query": query
        }

    if query_type == "READ":

        if (
            not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 5000
        ):
            raise ValueError(
                "Result limit must be between 1 and 5000."
            )

    connection = get_connection()
    start_time = time.perf_counter()

    try:
        cursor = connection.cursor()

        try:
            cursor.execute(query)

            columns = []
            records = []
            affected_rows = None

            if cursor.description is not None:

                columns = [
                    item[0]
                    for item in cursor.description
                ]

                rows = cursor.fetchmany(limit + 1)

                truncated = len(rows) > limit

                rows = rows[:limit]

                records = [
                    dict(zip(columns, row))
                    for row in rows
                ]

            else:
                truncated = False

                affected_rows = getattr(
                    cursor,
                    "rowcount",
                    None
                )

            execution_time = round(
                time.perf_counter() - start_time,
                4
            )

            return {
                "status": "SUCCESS",
                "query_type": query_type,
                "columns": columns,
                "records": records,
                "returned_rows": len(records),
                "affected_rows": affected_rows,
                "truncated": truncated,
                "execution_time_seconds": execution_time,
                "query": query
            }

        finally:
            cursor.close()

    finally:
        connection.close()
