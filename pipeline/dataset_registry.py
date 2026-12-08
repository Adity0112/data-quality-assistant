
import uuid

from datetime import datetime, timezone

from pipeline.ingestion import (
    execute_query,
    get_full_table_name
)

from config.settings import dataset_registry_table


# ============================================================
# 1. REGISTRY CONFIGURATION
# ============================================================

SUPPORTED_SOURCE_TYPES = {
    "FILE_UPLOAD",
    "DATABRICKS_TABLE"
}


# ============================================================
# 2. GET REGISTRY TABLE NAME
# ============================================================

def get_registry_table():
    """
    Return the fully qualified Databricks registry table name.
    """

    return get_full_table_name(dataset_registry_table)


# ============================================================
# 3. ESCAPE SQL STRING VALUES
# ============================================================

def escape_sql_string(value):
    """
    Safely escape string values before using them in SQL literals.
    """

    if value is None:
        return ""

    return str(value).replace("'", "''")


# ============================================================
# 4. CREATE REGISTRY TABLE
# ============================================================

def create_registry_table():
    """
    Create the central dataset registry table if it does not exist.
    """

    table_name = get_registry_table()

    query = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (

            dataset_id STRING,
            dataset_name STRING,
            description STRING,
            source_type STRING,
            source_name STRING,
            status STRING,
            created_at STRING

        )
        USING DELTA
    """

    execute_query(query)

    return {
        "status": "SUCCESS",
        "table_name": table_name
    }


# ============================================================
# 5. LOAD REGISTRY
# ============================================================

def load_registry():
    """
    Load all registered dataset records from Databricks.
    """

    create_registry_table()

    table_name = get_registry_table()

    query = f"""
        SELECT
            dataset_id,
            dataset_name,
            description,
            source_type,
            source_name,
            status,
            created_at

        FROM {table_name}

        ORDER BY created_at
    """

    rows = execute_query(query)

    columns = [
        "dataset_id",
        "dataset_name",
        "description",
        "source_type",
        "source_name",
        "status",
        "created_at"
    ]

    return [
        dict(zip(columns, row))
        for row in rows
    ]


# ============================================================
# 6. SAVE REGISTRY
# ============================================================

def save_registry(registry):
    """
    Insert or update registry records in Databricks.

    Existing records are updated using dataset_id.
    Records not supplied are not deleted.
    """

    if not isinstance(registry, list):
        raise ValueError(
            "Registry must be a list."
        )

    create_registry_table()

    table_name = get_registry_table()

    for item in registry:

        required_fields = [
            "dataset_id",
            "dataset_name",
            "source_type",
            "source_name",
            "status",
            "created_at"
        ]

        for field in required_fields:

            if not item.get(field):
                raise ValueError(
                    f"Missing registry field: {field}"
                )

        dataset_id = escape_sql_string(item["dataset_id"])
        dataset_name = escape_sql_string(item["dataset_name"])
        description = escape_sql_string(item.get("description"))
        source_type = escape_sql_string(item["source_type"])
        source_name = escape_sql_string(item["source_name"])
        status = escape_sql_string(item["status"])
        created_at = escape_sql_string(item["created_at"])

        query = f"""
            MERGE INTO {table_name} AS target

            USING (
                SELECT
                    '{dataset_id}' AS dataset_id,
                    '{dataset_name}' AS dataset_name,
                    '{description}' AS description,
                    '{source_type}' AS source_type,
                    '{source_name}' AS source_name,
                    '{status}' AS status,
                    '{created_at}' AS created_at
            ) AS source

            ON target.dataset_id = source.dataset_id

            WHEN MATCHED THEN UPDATE SET

                target.dataset_name = source.dataset_name,
                target.description = source.description,
                target.source_type = source.source_type,
                target.source_name = source.source_name,
                target.status = source.status,
                target.created_at = source.created_at

            WHEN NOT MATCHED THEN INSERT (

                dataset_id,
                dataset_name,
                description,
                source_type,
                source_name,
                status,
                created_at

            )
            VALUES (

                source.dataset_id,
                source.dataset_name,
                source.description,
                source.source_type,
                source.source_name,
                source.status,
                source.created_at

            )
        """

        execute_query(query)

    return {
        "status": "SUCCESS",
        "records_processed": len(registry)
    }


# ============================================================
# 7. REGISTER NEW DATASET
# ============================================================

def register_dataset(
    dataset_name,
    source_type,
    source_name,
    description=None
):
    """
    Register a new dataset in Databricks.

    Supported sources:
        FILE_UPLOAD
        DATABRICKS_TABLE
    """

    if (
        not dataset_name
        or not isinstance(dataset_name, str)
        or not dataset_name.strip()
    ):
        raise ValueError(
            "Dataset name is required."
        )

    if (
        not source_name
        or not isinstance(source_name, str)
        or not source_name.strip()
    ):
        raise ValueError(
            "Source name is required."
        )

    source_type = str(source_type).strip().upper()

    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(
            f"Unsupported source type: {source_type}"
        )

    dataset_name = dataset_name.strip()
    source_name = source_name.strip()

    # Check whether the source is already registered.

    existing_dataset = get_dataset_by_source(
        source_type,
        source_name
    )

    if existing_dataset:

        return {
            "status": "ALREADY_REGISTERED",
            "dataset": existing_dataset
        }

    # Generate a unique dataset ID.

    dataset_id = str(uuid.uuid4())

    record = {
        "dataset_id": dataset_id,
        "dataset_name": dataset_name,
        "description": description,
        "source_type": source_type,
        "source_name": source_name,
        "status": "REGISTERED",
        "created_at": datetime.now(
            timezone.utc
        ).isoformat()
    }

    # Save the new record in Databricks.

    save_registry([record])

    return {
        "status": "SUCCESS",
        "dataset": record
    }


# ============================================================
# 8. GET DATASET BY ID
# ============================================================

def get_dataset(dataset_id):
    """
    Retrieve one dataset using its unique ID.
    """

    if not dataset_id:
        raise ValueError(
            "Dataset ID is required."
        )

    registry = load_registry()

    for item in registry:

        if item["dataset_id"] == dataset_id:
            return item

    return None


# ============================================================
# 9. GET DATASET BY SOURCE
# ============================================================

def get_dataset_by_source(
    source_type,
    source_name
):
    """
    Find a registered dataset using its source type and name.
    """

    if not source_name:
        raise ValueError(
            "Source name is required."
        )

    source_type = str(source_type).strip().upper()
    normalized_source = source_name.strip().lower()

    registry = load_registry()

    for item in registry:

        if (
            item["source_type"].upper() == source_type
            and item["source_name"].strip().lower()
            == normalized_source
            and item["status"] == "REGISTERED"
        ):

            return item

    return None


# ============================================================
# 10. GET ALL REGISTERED DATASETS
# ============================================================

def get_all_datasets():
    """
    Return all active registered datasets.
    """

    registry = load_registry()

    return [
        item
        for item in registry
        if item["status"] == "REGISTERED"
    ]


# ============================================================
# 11. CHECK DATASET REGISTRATION
# ============================================================

def is_dataset_registered(dataset_id):
    """
    Check whether a dataset ID exists in the registry.
    """

    return get_dataset(dataset_id) is not None
