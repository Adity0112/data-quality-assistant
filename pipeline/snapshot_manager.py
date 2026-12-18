
import uuid
import hashlib

from pipeline.ingestion import (
    get_connection,
    get_full_table_name,
    execute_query,
    get_table_schema,
    get_table_row_count
)

from config.settings import (
    bronze_history_table,
    snapshot_schema_table
)


# ============================================================
# 1. HELPER FUNCTIONS
# ============================================================

def validate_snapshot_id(snapshot_id):

    if not isinstance(snapshot_id, str):
        raise ValueError("Snapshot ID must be a string.")

    try:
        return str(uuid.UUID(snapshot_id))

    except ValueError:
        raise ValueError("Invalid snapshot UUID.")


def escape_sql_string(value):

    if value is None:
        return ""

    return str(value).replace("'", "''")


def quote_column(column_name):

    if not isinstance(column_name, str) or not column_name:
        raise ValueError("Invalid column name.")

    return f"`{column_name.replace('`', '``')}`"


def validate_source_table(source_table):
    """
    Source table must be a simple Databricks table name.
    """

    if (
        not isinstance(source_table, str)
        or not source_table.strip()
    ):
        raise ValueError("Source table name is required.")

    source_table = source_table.strip()

    if not source_table.replace("_", "").isalnum():
        raise ValueError(
            f"Invalid source table name: {source_table}"
        )

    return source_table


# ============================================================
# 2. DATASET REGISTRY VALIDATION
# ============================================================

def get_dataset_id(source_table):
    """
    Find the registered dataset ID for a source table.

    Returns None if the source has not been registered.
    """

    from pipeline.dataset_registry import (
        get_dataset_by_source
    )

    dataset = get_dataset_by_source(
        "DATABRICKS_TABLE",
        source_table
    )

    if dataset:
        return dataset["dataset_id"]

    return None


def validate_dataset_identity(source_table, dataset_id):
    """
    Verify that a supplied dataset ID belongs to the
    requested Databricks source table.

    This prevents a snapshot from being associated
    with another dataset's registration.
    """

    from pipeline.dataset_registry import (
        get_dataset,
        get_dataset_by_source
    )

    source_table = validate_source_table(source_table)

    if not dataset_id or not isinstance(dataset_id, str):
        raise ValueError(
            "A valid dataset_id is required."
        )

    # --------------------------------------------------------
    # CHECK THAT THE DATASET ID EXISTS
    # --------------------------------------------------------

    dataset = get_dataset(dataset_id)

    if not dataset:

        raise ValueError(
            f"Dataset ID does not exist in registry: {dataset_id}"
        )

    if dataset.get("source_type") != "DATABRICKS_TABLE":

        raise ValueError(
            f"Dataset ID {dataset_id} is not registered "
            "as a DATABRICKS_TABLE."
        )

    # --------------------------------------------------------
    # CHECK THAT THE SOURCE TABLE MATCHES THE DATASET ID
    # --------------------------------------------------------

    registered_source = get_dataset_by_source(
        source_type="DATABRICKS_TABLE",
        source_name=source_table
    )

    if not registered_source:

        raise ValueError(
            f"Source table '{source_table}' is not registered."
        )

    registered_dataset_id = registered_source["dataset_id"]

    if registered_dataset_id != dataset_id:

        raise ValueError(
            "DATASET IDENTITY MISMATCH: "
            f"Provided dataset ID: {dataset_id}. "
            f"Registered dataset ID for source '{source_table}': "
            f"{registered_dataset_id}. "
            "Snapshot creation stopped to prevent incorrect "
            "dataset association."
        )

    return dataset


def resolve_dataset_id(source_table, dataset_id=None):
    """
    Resolve and validate the dataset ID before snapshot creation.

    If an ID is supplied by LangGraph, validate and preserve it.

    If no ID is supplied, use the registry lookup as a
    backward-compatible fallback.
    """

    source_table = validate_source_table(source_table)

    # Preferred path: use the ID supplied by the workflow.
    if dataset_id:

        dataset = validate_dataset_identity(
            source_table=source_table,
            dataset_id=dataset_id
        )

        print(
            f"[SNAPSHOT] Using workflow dataset ID: "
            f"{dataset['dataset_id']}"
        )

        return dataset["dataset_id"]

    # Backward-compatible fallback.
    print(
        "[SNAPSHOT] No dataset ID supplied. "
        "Looking up the registered source."
    )

    resolved_dataset_id = get_dataset_id(source_table)

    if not resolved_dataset_id:

        raise ValueError(
            f"Dataset '{source_table}' is not registered. "
            "Register the dataset before creating a snapshot."
        )

    # Validate the ID returned by the fallback lookup too.
    validate_dataset_identity(
        source_table=source_table,
        dataset_id=resolved_dataset_id
    )

    return resolved_dataset_id


def get_snapshot_storage_name(source_table, snapshot_id):
    """
    Generate a unique physical table name for each snapshot.

    The source hash prevents long or similar source names
    from creating conflicting table names.
    """

    source_hash = hashlib.sha256(
        source_table.lower().encode("utf-8")
    ).hexdigest()[:12]

    snapshot_suffix = snapshot_id.replace("-", "")

    return (
        f"snapshot_{source_hash}_{snapshot_suffix}"
    )


# ============================================================
# 3. CENTRAL METADATA TABLE NAMES
# ============================================================

def get_snapshot_table():

    return get_full_table_name(
        bronze_history_table
    )


def get_schema_history_table():

    return get_full_table_name(
        snapshot_schema_table
    )


# ============================================================
# 4. CREATE SNAPSHOT HISTORY METADATA TABLE
# ============================================================

def create_history_table(source_table=None):
    """
    Create the central snapshot metadata table.

    Actual snapshot rows are NOT stored here.
    Each snapshot gets its own Delta table.
    """

    history = get_snapshot_table()

    query = f"""
        CREATE TABLE IF NOT EXISTS {history} (

            dataset_id STRING,
            snapshot_id STRING,
            source_table STRING,
            snapshot_table STRING,
            snapshot_timestamp TIMESTAMP,
            total_records BIGINT,
            total_columns INT,
            approval_status STRING

        )
        USING DELTA
    """

    execute_query(query)

    existing_columns = {
        column["column_name"].lower()
        for column in get_table_schema(bronze_history_table)
    }

    required_columns = {
        "dataset_id": "STRING",
        "snapshot_id": "STRING",
        "source_table": "STRING",
        "snapshot_table": "STRING",
        "snapshot_timestamp": "TIMESTAMP",
        "total_records": "BIGINT",
        "total_columns": "INT",
        "approval_status": "STRING"
    }

    for column_name, data_type in required_columns.items():

        if column_name not in existing_columns:

            execute_query(f"""
                ALTER TABLE {history}
                ADD COLUMNS (
                    {quote_column(column_name)} {data_type}
                )
            """)

            existing_columns.add(column_name)

    return {
        "history_table": bronze_history_table,
        "status": "CREATED_OR_ALREADY_EXISTS"
    }


# ============================================================
# 5. CREATE CENTRAL SCHEMA HISTORY TABLE
# ============================================================

def create_snapshot_schema_table():
    """
    Store the schema of every individual snapshot.
    """

    schema_table = get_schema_history_table()

    query = f"""
        CREATE TABLE IF NOT EXISTS {schema_table} (

            dataset_id STRING,
            snapshot_id STRING,
            source_table STRING,
            column_name STRING,
            data_type STRING,
            snapshot_timestamp TIMESTAMP

        )
        USING DELTA
    """

    execute_query(query)

    existing_columns = {
        column["column_name"].lower()
        for column in get_table_schema(snapshot_schema_table)
    }

    required_columns = {
        "dataset_id": "STRING",
        "snapshot_id": "STRING",
        "source_table": "STRING",
        "column_name": "STRING",
        "data_type": "STRING",
        "snapshot_timestamp": "TIMESTAMP"
    }

    for column_name, data_type in required_columns.items():

        if column_name not in existing_columns:

            execute_query(f"""
                ALTER TABLE {schema_table}
                ADD COLUMNS (
                    {quote_column(column_name)} {data_type}
                )
            """)

            existing_columns.add(column_name)

    return {
        "schema_table": snapshot_schema_table,
        "status": "CREATED_OR_ALREADY_EXISTS"
    }


# ============================================================
# 6. SAVE SNAPSHOT SCHEMA
# ============================================================

def save_snapshot_schema(
    snapshot_id,
    source_table,
    source_schema,
    dataset_id=None
):
    """
    Save column names and data types for one snapshot.
    """

    snapshot_id = validate_snapshot_id(snapshot_id)
    source_table = validate_source_table(source_table)

    if not source_schema:
        raise ValueError("Source schema is empty.")

    if not dataset_id:
        raise ValueError(
            "Dataset ID is required to save snapshot schema."
        )

    create_snapshot_schema_table()

    schema_table = get_schema_history_table()

    safe_snapshot_id = escape_sql_string(snapshot_id)
    safe_source_table = escape_sql_string(source_table)
    safe_dataset_id = escape_sql_string(dataset_id)

    values = []

    for column in source_schema:

        column_name = escape_sql_string(
            column["column_name"]
        )

        data_type = escape_sql_string(
            column["data_type"]
        )

        values.append(f"""
            (
                '{safe_dataset_id}',
                '{safe_snapshot_id}',
                '{safe_source_table}',
                '{column_name}',
                '{data_type}',
                CURRENT_TIMESTAMP()
            )
        """)

    query = f"""
        INSERT INTO {schema_table}
        (
            dataset_id,
            snapshot_id,
            source_table,
            column_name,
            data_type,
            snapshot_timestamp
        )
        VALUES {", ".join(values)}
    """

    execute_query(query)

    return {
        "dataset_id": dataset_id,
        "snapshot_id": snapshot_id,
        "saved_columns": len(values),
        "status": "SUCCESS"
    }


# ============================================================
# 7. CREATE INDIVIDUAL SNAPSHOT DATA TABLE
# ============================================================

def create_snapshot_data_table(
    source_table,
    snapshot_id,
    dataset_id=None
):
    """
    Create an independent Delta table for one snapshot.

    The original source table is only read.
    """

    source_table = validate_source_table(source_table)
    snapshot_id = validate_snapshot_id(snapshot_id)

    if not dataset_id:
        raise ValueError(
            "Dataset ID is required to create a snapshot."
        )

    source = get_full_table_name(source_table)

    snapshot_table_name = get_snapshot_storage_name(
        source_table,
        snapshot_id
    )

    snapshot_table = get_full_table_name(
        snapshot_table_name
    )

    source_schema = get_table_schema(source_table)

    if not source_schema:
        raise ValueError("Source table has no columns.")

    reserved_columns = {
        "row_id",
        "snapshot_id",
        "snapshot_timestamp",
        "source_table",
        "dataset_id"
    }

    source_columns = {
        column["column_name"].lower()
        for column in source_schema
    }

    if source_columns.intersection(reserved_columns):
        raise ValueError(
            "Source table contains a reserved snapshot column."
        )

    source_column_list = ", ".join(
        quote_column(column["column_name"])
        for column in source_schema
    )

    safe_snapshot_id = escape_sql_string(snapshot_id)
    safe_source_table = escape_sql_string(source_table)
    safe_dataset_id = escape_sql_string(dataset_id)

    query = f"""
        CREATE TABLE {snapshot_table}
        USING DELTA
        AS
        SELECT
            {source_column_list},

            uuid() AS row_id,

            '{safe_dataset_id}' AS dataset_id,

            '{safe_snapshot_id}' AS snapshot_id,

            CURRENT_TIMESTAMP() AS snapshot_timestamp,

            '{safe_source_table}' AS source_table

        FROM {source}
    """

    execute_query(query)

    return {
        "snapshot_table": snapshot_table_name,
        "total_columns": len(source_schema) + 5,
        "source_columns": len(source_schema),
        "status": "SUCCESS"
    }


# ============================================================
# 8. SAVE SNAPSHOT METADATA
# ============================================================

def save_snapshot_metadata(
    dataset_id,
    snapshot_id,
    source_table,
    snapshot_table,
    total_records,
    total_columns
):
    """
    Store metadata describing the snapshot.
    """

    if not dataset_id:
        raise ValueError(
            "Dataset ID is required for snapshot metadata."
        )

    create_history_table()

    history = get_snapshot_table()

    safe_dataset_id = escape_sql_string(dataset_id)
    safe_snapshot_id = escape_sql_string(snapshot_id)
    safe_source_table = escape_sql_string(source_table)
    safe_snapshot_table = escape_sql_string(snapshot_table)

    query = f"""
        INSERT INTO {history}
        (
            dataset_id,
            snapshot_id,
            source_table,
            snapshot_table,
            snapshot_timestamp,
            total_records,
            total_columns,
            approval_status
        )
        VALUES
        (
            '{safe_dataset_id}',
            '{safe_snapshot_id}',
            '{safe_source_table}',
            '{safe_snapshot_table}',
            CURRENT_TIMESTAMP(),
            {int(total_records)},
            {int(total_columns)},
            'PENDING_APPROVAL'
        )
    """

    execute_query(query)

    return {
        "dataset_id": dataset_id,
        "snapshot_id": snapshot_id,
        "approval_status": "PENDING_APPROVAL",
        "status": "SUCCESS"
    }


# ============================================================
# 9. SAVE BRONZE SNAPSHOT
# ============================================================

def save_bronze_snapshot(source_table, dataset_id=None):
    """
    Save a new independent snapshot for a registered dataset.

    Preferred workflow:
        1. Receive dataset_id from LangGraph state.
        2. Validate dataset_id against the source registry.
        3. Read source schema.
        4. Create snapshot-specific Delta table.
        5. Save schema metadata.
        6. Save snapshot metadata.

    If dataset_id is not supplied, use registry lookup
    as a backward-compatible fallback.
    """

    source_table = validate_source_table(source_table)

    # --------------------------------------------------------
    # RESOLVE AND VALIDATE DATASET IDENTITY FIRST
    # --------------------------------------------------------

    resolved_dataset_id = resolve_dataset_id(
        source_table=source_table,
        dataset_id=dataset_id
    )

    print(
        f"[SNAPSHOT] Validated dataset ID: {resolved_dataset_id}"
    )

    # --------------------------------------------------------
    # READ SOURCE SCHEMA
    # --------------------------------------------------------

    source_schema = get_table_schema(source_table)

    if not source_schema:
        raise ValueError("Source table has no columns.")

    # --------------------------------------------------------
    # GENERATE SNAPSHOT ID
    # --------------------------------------------------------

    snapshot_id = str(uuid.uuid4())

    # --------------------------------------------------------
    # READ SOURCE ROW COUNT
    # --------------------------------------------------------

    total_records = get_table_row_count(source_table)

    # --------------------------------------------------------
    # CREATE SNAPSHOT DATA TABLE
    # --------------------------------------------------------

    snapshot_result = create_snapshot_data_table(
        source_table=source_table,
        snapshot_id=snapshot_id,
        dataset_id=resolved_dataset_id
    )

    snapshot_table = snapshot_result["snapshot_table"]

    # --------------------------------------------------------
    # SAVE SCHEMA HISTORY
    # --------------------------------------------------------

    save_snapshot_schema(
        snapshot_id=snapshot_id,
        source_table=source_table,
        source_schema=source_schema,
        dataset_id=resolved_dataset_id
    )

    # --------------------------------------------------------
    # SAVE CENTRAL SNAPSHOT METADATA
    # --------------------------------------------------------

    save_snapshot_metadata(
        dataset_id=resolved_dataset_id,
        snapshot_id=snapshot_id,
        source_table=source_table,
        snapshot_table=snapshot_table,
        total_records=total_records,
        total_columns=len(source_schema)
    )

    print(
        f"[SNAPSHOT] Snapshot created: {snapshot_id}"
    )

    print(
        f"[SNAPSHOT] Dataset ID: {resolved_dataset_id}"
    )

    return {
        "dataset_id": resolved_dataset_id,
        "source_table": source_table,
        "snapshot_table": snapshot_table,
        "snapshot_id": snapshot_id,
        "total_records": total_records,
        "total_columns": len(source_schema),
        "row_id_generated": True,
        "approval_status": "PENDING_APPROVAL",
        "status": "SUCCESS"
    }




# ============================================================
# 10. GET SNAPSHOT HISTORY
# ============================================================

def get_bronze_history(source_table=None, dataset_id=None):
    """
    Retrieve snapshot history.

    Supports:
        get_bronze_history(dataset_id="...")
        get_bronze_history(source_table="tyre_dataset_v2")
        get_bronze_history(
            source_table="tyre_dataset_v2",
            dataset_id="..."
        )

    When dataset_id is supplied, it identifies the logical dataset.
    source_table is an optional additional filter.
    """

    create_history_table()

    history = get_snapshot_table()

    query = f"""
        SELECT
            dataset_id,
            snapshot_id,
            snapshot_timestamp,
            source_table,
            snapshot_table,
            total_records,
            total_columns,
            approval_status
        FROM {history}
        WHERE snapshot_id IS NOT NULL
          AND snapshot_table IS NOT NULL
    """

    # --------------------------------------------------------
    # FILTER BY DATASET ID
    # --------------------------------------------------------

    if dataset_id:

        from pipeline.dataset_registry import get_dataset

        dataset = get_dataset(dataset_id)

        if not dataset:
            raise ValueError(
                f"Dataset ID does not exist: {dataset_id}"
            )

        if dataset.get("source_type") != "DATABRICKS_TABLE":
            raise ValueError(
                f"Dataset {dataset_id} is not registered "
                "as a DATABRICKS_TABLE."
            )

        safe_dataset_id = escape_sql_string(dataset_id)

        query += f"""
            AND dataset_id = '{safe_dataset_id}'
        """

    # --------------------------------------------------------
    # OPTIONAL SOURCE TABLE FILTER
    # --------------------------------------------------------

    if source_table:

        source_table = validate_source_table(source_table)

        safe_source_table = escape_sql_string(source_table)

        query += f"""
            AND source_table = '{safe_source_table}'
        """

    # --------------------------------------------------------
    # NEWEST SNAPSHOTS FIRST
    # --------------------------------------------------------

    query += """
        ORDER BY snapshot_timestamp DESC
    """

    rows = execute_query(query)

    history_records = []

    for row in rows:

        history_records.append({
            "dataset_id": row[0],
            "snapshot_id": row[1],
            "snapshot_timestamp": str(row[2]),
            "source_table": row[3],
            "snapshot_table": row[4],
            "total_records": row[5],
            "total_columns": row[6],
            "approval_status": row[7]
        })

    return history_records



# ============================================================
# 11. GET INFORMATION ABOUT ONE SNAPSHOT
# ============================================================

def get_snapshot_info(snapshot_id):

    snapshot_id = validate_snapshot_id(snapshot_id)

    history = get_snapshot_table()

    query = f"""
        SELECT
            dataset_id,
            source_table,
            snapshot_table,
            snapshot_timestamp,
            total_records,
            total_columns,
            approval_status

        FROM {history}

        WHERE snapshot_id = '{snapshot_id}'
    """

    rows = execute_query(query)

    if not rows:
        raise ValueError(
            f"Snapshot not found: {snapshot_id}"
        )

    if len(rows) > 1:
        raise ValueError(
            f"Duplicate metadata found for snapshot: {snapshot_id}"
        )

    row = rows[0]

    return {
        "snapshot_id": snapshot_id,
        "dataset_id": row[0],
        "source_table": row[1],
        "snapshot_table": row[2],
        "snapshot_timestamp": str(row[3]),
        "total_records": row[4],
        "total_columns": row[5],
        "approval_status": row[6]
    }


# ============================================================
# 12. VALIDATE TWO SNAPSHOTS BELONG TO SAME DATASET
# ============================================================

def validate_same_table_snapshots(
    snapshot_id_1,
    snapshot_id_2
):

    snapshot_1 = get_snapshot_info(snapshot_id_1)
    snapshot_2 = get_snapshot_info(snapshot_id_2)

    if (
        snapshot_1["dataset_id"]
        != snapshot_2["dataset_id"]
    ):

        raise ValueError(
            "Cannot compare snapshots from different datasets. "
            f"First dataset: {snapshot_1['dataset_id']}, "
            f"Second dataset: {snapshot_2['dataset_id']}."
        )

    return {
        "dataset_id": snapshot_1["dataset_id"],
        "source_table": snapshot_1["source_table"],
        "snapshot_1": snapshot_1,
        "snapshot_2": snapshot_2
    }


# ============================================================
# 13. GET SNAPSHOT DATA
# ============================================================

def get_snapshot_data(snapshot_id):
    """
    Retrieve rows from the individual snapshot Delta table.
    """

    snapshot_id = validate_snapshot_id(snapshot_id)

    snapshot_info = get_snapshot_info(snapshot_id)

    snapshot_table_name = snapshot_info["snapshot_table"]

    snapshot_table = get_full_table_name(
        snapshot_table_name
    )

    query = f"""
        SELECT *
        FROM {snapshot_table}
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


# ============================================================
# 14. UPDATE SNAPSHOT APPROVAL STATUS
# ============================================================

def update_snapshot_approval(
    snapshot_id,
    approval_status
):
    """
    Update snapshot approval status.

    Allowed statuses:
        APPROVED
        REJECTED
        PENDING_APPROVAL
    """

    snapshot_id = validate_snapshot_id(snapshot_id)

    approval_status = str(
        approval_status
    ).strip().upper()

    allowed_statuses = {
        "APPROVED",
        "REJECTED",
        "PENDING_APPROVAL"
    }

    if approval_status not in allowed_statuses:
        raise ValueError(
            f"Invalid approval status: {approval_status}"
        )

    get_snapshot_info(snapshot_id)

    history = get_snapshot_table()

    query = f"""
        UPDATE {history}

        SET approval_status = '{approval_status}'

        WHERE snapshot_id = '{snapshot_id}'
    """

    execute_query(query)

    return {
        "snapshot_id": snapshot_id,
        "approval_status": approval_status,
        "status": "SUCCESS"
    }


# ============================================================
# 15. APPROVE SNAPSHOT
# ============================================================

def approve_snapshot(snapshot_id):

    return update_snapshot_approval(
        snapshot_id,
        "APPROVED"
    )




# ============================================================
# 16. GET LATEST SNAPSHOT AND APPROVED BASELINE
# ============================================================

def get_latest_snapshots(source_table=None, dataset_id=None):
    """
    Retrieve snapshots for one logical dataset.

    Dataset ID alone is sufficient.

    Rules:
        1. Retrieve history by dataset ID.
        2. Latest snapshot = newest snapshot of any status.
        3. Baseline = newest APPROVED snapshot.
        4. Never use PENDING_APPROVAL or REJECTED as baseline.
        5. The newest approved snapshot may also be the latest.
    """

    if not dataset_id and not source_table:
        raise ValueError(
            "Either dataset_id or source_table is required."
        )

    if source_table:
        source_table = validate_source_table(source_table)

    print("[SNAPSHOT] Searching snapshot history...")

    if dataset_id:
        print(f"[SNAPSHOT] Dataset ID: {dataset_id}")

    if source_table:
        print(f"[SNAPSHOT] Source table: {source_table}")

    # --------------------------------------------------------
    # GET HISTORY
    # --------------------------------------------------------

    history = get_bronze_history(
        source_table=source_table,
        dataset_id=dataset_id
    )

    if not history:

        return {
            "dataset_id": dataset_id,
            "source_table": source_table,
            "latest_snapshot": None,
            "previous_snapshot": None,
            "baseline_snapshot": None,
            "has_approved_baseline": False,
            "snapshots": [],
            "message": "No snapshots found for this dataset."
        }

    # History is already sorted newest first.
    latest_snapshot = history[0]

    # --------------------------------------------------------
    # FIND NEWEST APPROVED SNAPSHOT
    # --------------------------------------------------------

    approved_snapshots = [
        item
        for item in history
        if str(item.get("approval_status", "")).strip().upper()
        == "APPROVED"
    ]

    baseline_snapshot = (
        approved_snapshots[0]
        if approved_snapshots
        else None
    )

    # --------------------------------------------------------
    # DISPLAY RESULT
    # --------------------------------------------------------

    if baseline_snapshot:

        print(
            "[SNAPSHOT] Approved baseline found: "
            f"{baseline_snapshot['snapshot_id']}"
        )

    else:

        print(
            "[SNAPSHOT] No approved baseline exists."
        )

    return {
        "dataset_id": dataset_id or history[0]["dataset_id"],
        "source_table": source_table or history[0]["source_table"],
        "latest_snapshot": latest_snapshot,
        "previous_snapshot": baseline_snapshot,
        "baseline_snapshot": baseline_snapshot,
        "has_approved_baseline": baseline_snapshot is not None,
        "snapshots": history,
        "message": (
            "Latest approved baseline found."
            if baseline_snapshot
            else "No approved baseline exists for this dataset."
        )
    }

# ============================================================
# 17. GET SCHEMA OF A PARTICULAR SNAPSHOT
# ============================================================

def get_snapshot_schema(snapshot_id, dataset_id):
    """
    Retrieve schema belonging to one specific snapshot.
    """

    snapshot_id = validate_snapshot_id(snapshot_id)

    if not dataset_id:
        raise ValueError("Dataset ID is required.")

    schema_table = get_schema_history_table()

    safe_snapshot_id = escape_sql_string(snapshot_id)
    safe_dataset_id = escape_sql_string(dataset_id)

    query = f"""
        SELECT
            column_name,
            data_type
        FROM {schema_table}
        WHERE snapshot_id = '{safe_snapshot_id}'
          AND dataset_id = '{safe_dataset_id}'
        ORDER BY column_name
    """

    rows = execute_query(query)

    if not rows:
        raise ValueError(
            f"No schema found for snapshot {snapshot_id} "
            f"and dataset {dataset_id}."
        )

    return [
        {
            "column_name": row[0],
            "data_type": row[1]
        }
        for row in rows
    ]
