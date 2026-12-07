
import json
import uuid

from pathlib import Path
from datetime import datetime, timezone


# ------------------------------------------------
# 1. REGISTRY CONFIGURATION
# ------------------------------------------------

REGISTRY_PATH = Path("data/dataset_registry.json")

SUPPORTED_SOURCE_TYPES = {
    "FILE_UPLOAD",
    "DATABRICKS_TABLE"
}


# ------------------------------------------------
# 2. LOAD REGISTRY
# ------------------------------------------------

def load_registry():
    """
    Load all registered datasets.
    """

    if not REGISTRY_PATH.exists():
        return []

    try:
        with open(REGISTRY_PATH, "r", encoding="utf-8") as file:
            data = json.load(file)

        if not isinstance(data, list):
            raise ValueError(
                "Dataset registry must contain a list."
            )

        return data

    except (json.JSONDecodeError, OSError) as error:
        raise RuntimeError(
            f"Could not read dataset registry: {error}"
        ) from error


# ------------------------------------------------
# 3. SAVE REGISTRY
# ------------------------------------------------

def save_registry(registry):
    """
    Save registered datasets safely.
    """

    REGISTRY_PATH.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_path = REGISTRY_PATH.with_suffix(".tmp")

    with open(temporary_path, "w", encoding="utf-8") as file:
        json.dump(
            registry,
            file,
            indent=4,
            ensure_ascii=False
        )

    temporary_path.replace(REGISTRY_PATH)


# ------------------------------------------------
# 4. REGISTER NEW DATASET
# ------------------------------------------------

def register_dataset(
    dataset_name,
    source_type,
    source_name,
    description=None
):
    """
    Register a new dataset.

    Supported sources:
        FILE_UPLOAD
        DATABRICKS_TABLE
    """

    if not dataset_name or not isinstance(dataset_name, str):
        raise ValueError("Dataset name is required.")

    if not source_name or not isinstance(source_name, str):
        raise ValueError("Source name is required.")

    source_type = str(source_type).strip().upper()

    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(
            f"Unsupported source type: {source_type}"
        )

    registry = load_registry()

    normalized_source = source_name.strip().lower()

    # Prevent registering the same source twice
    for item in registry:

        if (
            item["source_type"] == source_type
            and item["source_name"].strip().lower()
            == normalized_source
            and item["status"] == "REGISTERED"
        ):
            return {
                "status": "ALREADY_REGISTERED",
                "dataset": item
            }

    dataset_id = str(uuid.uuid4())

    record = {
        "dataset_id": dataset_id,
        "dataset_name": dataset_name.strip(),
        "description": description,
        "source_type": source_type,
        "source_name": source_name.strip(),
        "status": "REGISTERED",
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    registry.append(record)

    save_registry(registry)

    return {
        "status": "SUCCESS",
        "dataset": record
    }


# ------------------------------------------------
# 5. GET DATASET BY ID
# ------------------------------------------------

def get_dataset(dataset_id):
    """
    Retrieve one dataset using its ID.
    """

    if not dataset_id:
        raise ValueError("Dataset ID is required.")

    registry = load_registry()

    for item in registry:

        if item["dataset_id"] == dataset_id:
            return item

    return None


# ------------------------------------------------
# 6. GET DATASET BY SOURCE
# ------------------------------------------------

def get_dataset_by_source(
    source_type,
    source_name
):
    """
    Find a registered dataset using its source.
    """

    source_type = str(source_type).strip().upper()
    normalized_source = source_name.strip().lower()

    registry = load_registry()

    for item in registry:

        if (
            item["source_type"] == source_type
            and item["source_name"].strip().lower()
            == normalized_source
            and item["status"] == "REGISTERED"
        ):
            return item

    return None


# ------------------------------------------------
# 7. GET ALL REGISTERED DATASETS
# ------------------------------------------------

def get_all_datasets():
    """
    Return all registered datasets.
    """

    registry = load_registry()

    return [
        item
        for item in registry
        if item["status"] == "REGISTERED"
    ]


# ------------------------------------------------
# 8. CHECK DATASET REGISTRATION
# ------------------------------------------------

def is_dataset_registered(dataset_id):
    """
    Check whether a dataset is registered.
    """

    return get_dataset(dataset_id) is not None
