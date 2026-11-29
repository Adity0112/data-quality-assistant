
import uuid

from pipeline.ingestion import (
    get_connection,
    get_full_table_name,
    execute_query,
    get_table_schema
)

from config.settings import (
    bronze_history_table,
    snapshot_schema_table
)


# ------------------------------------------------
# 1. HELPER FUNCTIONS
# ------------------------------------------------

def validate_snapshot_id(snapshot_id):

    if not isinstance(snapshot_id, str):
        raise ValueError("Snapshot ID must be a string.")

    try:
        return str(uuid.UUID(snapshot_id))

    except ValueError:
        raise ValueError("Invalid snapshot UUID.")


def escape_sql_string(value):

    return str(value).replace("'", "''")


def quote_column(column_name):

    return f"`{column_name.replace('`', '``')}`"


# ------------------------------------------------
# 2. GET SNAPSHOT TABLE
# ------------------------------------------------

def get_snapshot_table():

    return get_full_table_name(bronze_history_table)


# ------------------------------------------------
# 3. CREATE BRONZE HISTORY TABLE
# ------------------------------------------------

def create_history_table(source_table):

    source = get_full_table_name(source_table)
    history = get_snapshot_table()

    source_schema = get_table_schema(source_table)

    if not source_schema:
        raise ValueError("Source table has no columns.")

    reserved_columns = {
        "row_id",
        "snapshot_id",
        "snapshot_timestamp",
        "source_table"
    }

    source_columns = {
        column["column_name"].lower()
        for column in source_schema
    }

    if source_columns.intersection(reserved_columns):
        raise ValueError(
            "Source table contains a reserved snapshot column."
        )

    query = f"""
        CREATE TABLE IF NOT EXISTS {history}
        USING DELTA
        AS
        SELECT
            *,
            CAST(NULL AS STRING) AS row_id,
            CAST(NULL AS STRING) AS snapshot_id,
            CAST(NULL AS TIMESTAMP) AS snapshot_timestamp,
            CAST(NULL AS STRING) AS source_table
        FROM {source}
        WHERE 1 = 0
    """

    execute_query(query)

    history_schema = get_table_schema(bronze_history_table)

    history_columns = {
        column["column_name"].lower()
        for column in history_schema
    }

    metadata_columns = {
        "row_id": "STRING",
        "snapshot_id": "STRING",
        "snapshot_timestamp": "TIMESTAMP",
        "source_table": "STRING"
    }

    for column_name, data_type in metadata_columns.items():

        if column_name not in history_columns:

            execute_query(f"""
                ALTER TABLE {history}
                ADD COLUMNS ({quote_column(column_name)} {data_type})
            """)

            history_columns.add(column_name)

    for column in source_schema:

        column_name = column["column_name"]
        data_type = column["data_type"]

        if column_name.lower() not in history_columns:

            execute_query(f"""
                ALTER TABLE {history}
                ADD COLUMNS ({quote_column(column_name)} {data_type})
            """)

            history_columns.add(column_name.lower())

    return {
        "history_table": bronze_history_table,
        "status": "CREATED_OR_ALREADY_EXISTS"
    }


# ------------------------------------------------
# 4. CREATE SNAPSHOT SCHEMA TABLE
# ------------------------------------------------

def create_snapshot_schema_table():

    schema_table = get_full_table_name(snapshot_schema_table)

    query = f"""
        CREATE TABLE IF NOT EXISTS {schema_table} (
            snapshot_id STRING,
            source_table STRING,
            column_name STRING,
            data_type STRING,
            snapshot_timestamp TIMESTAMP
        )
        USING DELTA
    """

    execute_query(query)

    return {
        "schema_table": snapshot_schema_table,
        "status": "CREATED_OR_ALREADY_EXISTS"
    }


# ------------------------------------------------
# 5. SAVE SNAPSHOT SCHEMA
# ------------------------------------------------

def save_snapshot_schema(
    snapshot_id,
    source_table,
    source_schema
):

    snapshot_id = validate_snapshot_id(snapshot_id)

    create_snapshot_schema_table()

    schema_table = get_full_table_name(snapshot_schema_table)

    values = []

    for column in source_schema:

        values.append(f"""
            (
                '{escape_sql_string(snapshot_id)}',
                '{escape_sql_string(source_table)}',
                '{escape_sql_string(column["column_name"])}',
                '{escape_sql_string(column["data_type"])}',
                CURRENT_TIMESTAMP()
            )
        """)

    if not values:
        raise ValueError("Source schema is empty.")

    query = f"""
        INSERT INTO {schema_table}
        VALUES {", ".join(values)}
    """

    execute_query(query)

    return {
        "snapshot_id": snapshot_id,
        "saved_columns": len(values),
        "status": "SUCCESS"
    }


# ------------------------------------------------
# 6. SAVE BRONZE SNAPSHOT
# ------------------------------------------------

def save_bronze_snapshot(source_table):

    source_schema = get_table_schema(source_table)

    if not source_schema:
        raise ValueError("Source table has no columns.")

    create_history_table(source_table)

    source = get_full_table_name(source_table)
    history = get_snapshot_table()

    snapshot_id = str(uuid.uuid4())

    columns = [
        quote_column(column["column_name"])
        for column in source_schema
    ]

    column_list = ", ".join(columns)

    safe_snapshot_id = escape_sql_string(snapshot_id)
    safe_source_table = escape_sql_string(source_table)

    insert_query = f"""
        INSERT INTO {history}
        (
            {column_list},
            row_id,
            snapshot_id,
            snapshot_timestamp,
            source_table
        )
        SELECT
            {column_list},
            uuid() AS row_id,
            '{safe_snapshot_id}' AS snapshot_id,
            CURRENT_TIMESTAMP() AS snapshot_timestamp,
            '{safe_source_table}' AS source_table
        FROM {source}
    """

    execute_query(insert_query)

    save_snapshot_schema(
        snapshot_id,
        source_table,
        source_schema
    )

    return {
        "source_table": source_table,
        "history_table": bronze_history_table,
        "snapshot_id": snapshot_id,
        "total_columns": len(source_schema),
        "row_id_generated": True,
        "status": "SUCCESS"
    }


# ------------------------------------------------
# 7. GET SNAPSHOT HISTORY
# ------------------------------------------------

def get_bronze_history(source_table=None):

    history = get_snapshot_table()

    query = f"""
        SELECT
            snapshot_id,
            snapshot_timestamp,
            source_table,
            COUNT(*) AS total_records
        FROM {history}
        WHERE snapshot_id IS NOT NULL
    """

    if source_table:

        safe_source_table = escape_sql_string(source_table)

        query += f"""
            AND source_table = '{safe_source_table}'
        """

    query += """
        GROUP BY
            snapshot_id,
            snapshot_timestamp,
            source_table
        ORDER BY snapshot_timestamp DESC
    """

    rows = execute_query(query)

    history_records = []

    for row in rows:

        history_records.append({
            "snapshot_id": row[0],
            "snapshot_timestamp": str(row[1]),
            "source_table": row[2],
            "total_records": row[3]
        })

    return history_records


# ------------------------------------------------
# 8. GET INFORMATION ABOUT ONE SNAPSHOT
# ------------------------------------------------

def get_snapshot_info(snapshot_id):

    snapshot_id = validate_snapshot_id(snapshot_id)

    schema_table = get_full_table_name(snapshot_schema_table)
    history = get_snapshot_table()

    query = f"""
        SELECT
            source_table,
            MAX(snapshot_timestamp)
        FROM {schema_table}
        WHERE snapshot_id = '{snapshot_id}'
        GROUP BY source_table
    """

    rows = execute_query(query)

    if not rows:
        raise ValueError(
            f"Snapshot not found: {snapshot_id}"
        )

    if len(rows) > 1:
        raise ValueError(
            "Snapshot metadata contains multiple source tables."
        )

    source_table = rows[0][0]
    snapshot_timestamp = rows[0][1]

    count_query = f"""
        SELECT COUNT(*)
        FROM {history}
        WHERE snapshot_id = '{snapshot_id}'
    """

    count_rows = execute_query(count_query)

    total_records = count_rows[0][0] if count_rows else 0

    return {
        "snapshot_id": snapshot_id,
        "source_table": source_table,
        "snapshot_timestamp": str(snapshot_timestamp),
        "total_records": total_records
    }


# ------------------------------------------------
# 9. VALIDATE TWO SNAPSHOTS BELONG TO SAME TABLE
# ------------------------------------------------

def validate_same_table_snapshots(
    snapshot_id_1,
    snapshot_id_2
):

    snapshot_1 = get_snapshot_info(snapshot_id_1)
    snapshot_2 = get_snapshot_info(snapshot_id_2)

    if snapshot_1["source_table"] != snapshot_2["source_table"]:

        raise ValueError(
            "Cannot compare snapshots from different tables. "
            f"First table: {snapshot_1['source_table']}, "
            f"Second table: {snapshot_2['source_table']}."
        )

    return {
        "source_table": snapshot_1["source_table"],
        "snapshot_1": snapshot_1,
        "snapshot_2": snapshot_2
    }


# ------------------------------------------------
# 10. GET SNAPSHOT DATA
# ------------------------------------------------

def get_snapshot_data(snapshot_id):

    snapshot_id = validate_snapshot_id(snapshot_id)

    history = get_snapshot_table()

    query = f"""
        SELECT *
        FROM {history}
        WHERE snapshot_id = '{snapshot_id}'
    """

    connection = get_connection()

    try:

        cursor = connection.cursor()

        try:

            cursor.execute(query)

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
            cursor.close()

    finally:
        connection.close()


# ------------------------------------------------
# 11. GET LATEST TWO SNAPSHOTS
# ------------------------------------------------

def get_latest_snapshots(source_table=None):

    history = get_bronze_history(source_table)

    if not history:

        return {
            "message": "No snapshots found for this table.",
            "snapshots": []
        }

    # Do not compare snapshots from different tables.
    if source_table is None:

        available_tables = {
            item["source_table"]
            for item in history
        }

        if len(available_tables) > 1:

            return {
                "message": (
                    "Multiple tables have snapshot history. "
                    "Please specify a source_table."
                ),
                "available_tables": sorted(available_tables)
            }

    if len(history) < 2:

        return {
            "message": (
                "At least two snapshots are required "
                "for comparison."
            ),
            "snapshots": history
        }

    return {
        "source_table": history[0]["source_table"],
        "previous_snapshot": history[1],
        "latest_snapshot": history[0]
    }
