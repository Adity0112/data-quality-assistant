
import uuid
from datetime import datetime, timezone

from pipeline.ingestion import (
    execute_query,
    get_full_table_name
)

from config.settings import (
    dataset_registry_table,
    dataset_sources_table,
    catalog_name,
    schema_name
)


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

    return get_full_table_name(
        dataset_registry_table
    )


# ============================================================
# 3. ESCAPE SQL STRING VALUES
# ============================================================

def escape_sql_string(value):

    if value is None:
        return ""

    return str(value).replace("'", "''")


# ============================================================
# 4. NORMALIZE DATABRICKS TABLE NAME
# ============================================================

def normalize_databricks_source_name(source_name):
    """
    Convert different representations of the same Databricks
    table into one canonical name.

    Examples:

        aa_dataset
        dragonball.vegeta.aa_dataset
        `dragonball`.`vegeta`.`aa_dataset`

    All become:

        dragonball.vegeta.aa_dataset

    One-part names use the configured catalog and schema.
    Two-part names use the configured catalog.
    Three-part names use the supplied catalog, schema and table.
    """

    if not isinstance(source_name, str) or not source_name.strip():
        raise ValueError("Databricks source name is required.")

    parts = [
        part.strip().strip("`").strip()
        for part in source_name.strip().split(".")
    ]

    if any(not part for part in parts):
        raise ValueError(
            f"Invalid Databricks table name: {source_name}"
        )

    if len(parts) == 1:

        catalog = str(catalog_name).strip().strip("`")
        schema = str(schema_name).strip().strip("`")
        table = parts[0]

    elif len(parts) == 2:

        catalog = str(catalog_name).strip().strip("`")
        schema, table = parts

    elif len(parts) == 3:

        catalog, schema, table = parts

    else:

        raise ValueError(
            f"Invalid Databricks table name: {source_name}"
        )

    return ".".join(
        [
            catalog.lower(),
            schema.lower(),
            table.lower()
        ]
    )


# ============================================================
# 5. NORMALIZE SOURCE IDENTITY
# ============================================================

def normalize_source_name(source_type, source_name):
    """
    Normalize a source name according to its source type.
    """

    source_type = str(source_type).strip().upper()

    if not isinstance(source_name, str) or not source_name.strip():
        raise ValueError("Source name is required.")

    if source_type == "DATABRICKS_TABLE":

        return normalize_databricks_source_name(source_name)

    # File upload names are compared without case sensitivity.
    return source_name.strip().lower()


# ============================================================
# 6. CREATE REGISTRY TABLE
# ============================================================

def create_registry_table():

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
# 7. LOAD REGISTRY
# ============================================================

def load_registry():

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
# 8. SAVE REGISTRY
# ============================================================

def save_registry(registry):
    """
    Insert or update registry records using dataset_id.
    Existing records not supplied are preserved.
    """

    if not isinstance(registry, list):
        raise ValueError("Registry must be a list.")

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
# 9. REGISTER NEW DATASET
# ============================================================

def register_dataset(
    dataset_name,
    source_type,
    source_name,
    description=None
):
    """
    Register a new dataset.

    If the source already exists, reuse its existing registration.
    """

    if (
        not isinstance(dataset_name, str)
        or not dataset_name.strip()
    ):
        raise ValueError("Dataset name is required.")

    if (
        not isinstance(source_name, str)
        or not source_name.strip()
    ):
        raise ValueError("Source name is required.")

    source_type = str(source_type).strip().upper()

    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(
            f"Unsupported source type: {source_type}"
        )

    dataset_name = dataset_name.strip()

    # Store Databricks sources in canonical form.
    if source_type == "DATABRICKS_TABLE":

        source_name = normalize_databricks_source_name(
            source_name
        )

    else:

        source_name = source_name.strip()

    # Check for an existing registration.

    existing_dataset = get_dataset_by_source(
        source_type,
        source_name
    )

    if existing_dataset:

        return {
            "status": "ALREADY_REGISTERED",
            "dataset": existing_dataset
        }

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

    save_registry([record])

    return {
        "status": "SUCCESS",
        "dataset": record
    }


# ============================================================
# 10. GET DATASET BY ID
# ============================================================

def get_dataset(dataset_id):

    if not dataset_id:
        raise ValueError("Dataset ID is required.")

    registry = load_registry()

    for item in registry:

        if item["dataset_id"] == dataset_id:
            return item

    return None


# ============================================================
# 11. GET DATASET BY SOURCE
# ============================================================

def get_dataset_by_source(
    source_type,
    source_name
):
    """
    Find a registered dataset by normalized source identity.

    If duplicate registrations already exist, return the oldest
    registration to preserve its existing snapshot history.
    """

    if not source_name:
        raise ValueError("Source name is required.")

    source_type = str(source_type).strip().upper()

    normalized_source = normalize_source_name(
        source_type,
        source_name
    )

    registry = load_registry()

    matching_datasets = []

    for item in registry:

        item_source_type = str(
            item.get("source_type", "")
        ).strip().upper()

        if item_source_type != source_type:
            continue

        if str(item.get("status", "")).upper() != "REGISTERED":
            continue

        try:

            registered_source = normalize_source_name(
                item_source_type,
                item.get("source_name", "")
            )

        except ValueError:

            continue

        if registered_source == normalized_source:

            matching_datasets.append(item)

    if not matching_datasets:

        # Fall back to sources the analyst assigned to an
        # existing dataset (see assign_source_to_dataset).
        return get_dataset_by_assigned_source(
            source_type,
            normalized_source
        )

    # Preserve the oldest registration and its snapshot history.
    matching_datasets.sort(
        key=lambda item: item.get("created_at") or ""
    )

    return matching_datasets[0]


# ============================================================
# 12. GET ALL REGISTERED DATASETS
# ============================================================

def get_all_datasets():

    registry = load_registry()

    return [
        item
        for item in registry
        if str(item.get("status", "")).upper() == "REGISTERED"
    ]


# ============================================================
# 13. CHECK DATASET REGISTRATION
# ============================================================

def is_dataset_registered(dataset_id):

    return get_dataset(dataset_id) is not None


# ============================================================
# 14. ADDITIONAL SOURCES ASSIGNED TO AN EXISTING DATASET
# ============================================================
# A dataset registered from one table can later receive new
# versions from other tables or files. When the analyst approves
# such an assignment, the new source is stored here so the next
# run identifies it exactly (no repeat approval needed).

def get_sources_table():

    return get_full_table_name(dataset_sources_table)


def create_sources_table():

    execute_query(f"""
        CREATE TABLE IF NOT EXISTS {get_sources_table()} (

            dataset_id STRING,
            source_type STRING,
            source_name STRING,
            assigned_by STRING,
            similarity_score DOUBLE,
            assigned_at STRING

        )
        USING DELTA
    """)

    return {"status": "SUCCESS", "table_name": get_sources_table()}


def assign_source_to_dataset(
    dataset_id,
    source_type,
    source_name,
    assigned_by,
    similarity_score=None
):
    """
    Link a new source to an existing dataset.

    Call this ONLY after explicit analyst approval.
    """

    if not assigned_by or not str(assigned_by).strip():
        raise ValueError(
            "Analyst name is required to assign a dataset."
        )

    if get_dataset(dataset_id) is None:
        raise ValueError(
            f"Dataset does not exist: {dataset_id}"
        )

    source_type = str(source_type).strip().upper()

    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(
            f"Unsupported source type: {source_type}"
        )

    normalized_source = normalize_source_name(
        source_type,
        source_name
    )

    create_sources_table()

    score = (
        "NULL"
        if similarity_score is None
        else str(float(similarity_score))
    )

    execute_query(f"""
        MERGE INTO {get_sources_table()} AS target
        USING (
            SELECT
                '{escape_sql_string(dataset_id)}' AS dataset_id,
                '{escape_sql_string(source_type)}' AS source_type,
                '{escape_sql_string(normalized_source)}' AS source_name,
                '{escape_sql_string(assigned_by)}' AS assigned_by,
                CAST({score} AS DOUBLE) AS similarity_score,
                '{datetime.now(timezone.utc).isoformat()}' AS assigned_at
        ) AS source
        ON target.source_type = source.source_type
           AND target.source_name = source.source_name
        WHEN MATCHED THEN UPDATE SET
            target.dataset_id = source.dataset_id,
            target.assigned_by = source.assigned_by,
            target.similarity_score = source.similarity_score,
            target.assigned_at = source.assigned_at
        WHEN NOT MATCHED THEN INSERT *
    """)

    return {
        "status": "SUCCESS",
        "dataset_id": dataset_id,
        "source_type": source_type,
        "source_name": normalized_source
    }


def get_dataset_by_assigned_source(source_type, normalized_source):

    create_sources_table()

    rows = execute_query(f"""
        SELECT dataset_id
        FROM {get_sources_table()}
        WHERE source_type = '{escape_sql_string(source_type)}'
          AND source_name = '{escape_sql_string(normalized_source)}'
        LIMIT 1
    """)

    if not rows:
        return None

    return get_dataset(rows[0][0])
