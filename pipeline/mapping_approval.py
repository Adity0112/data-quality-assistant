
import json
from pathlib import Path
from datetime import datetime


# Local registry for development.
# Later, we can replace this with a Databricks Delta table.
REGISTRY_PATH = Path("data/mapping_registry.json")


def load_registry():
    """
    Load previously approved column mappings.
    """

    if not REGISTRY_PATH.exists():
        return []

    try:
        with open(REGISTRY_PATH, "r", encoding="utf-8") as file:
            data = json.load(file)

        if not isinstance(data, list):
            raise ValueError("Mapping registry must contain a list")

        return data

    except (json.JSONDecodeError, OSError) as error:
        raise RuntimeError(
            f"Could not read mapping registry: {error}"
        ) from error


def save_registry(registry):
    """
    Save mapping decisions to the local registry.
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


def approve_mapping(
    dataset_id,
    incoming_column,
    previous_column,
    analyst,
    confidence=None
):
    """
    Save an analyst-approved mapping.

    The dataset_id keeps mappings separate
    for different datasets.
    """

    if not dataset_id:
        raise ValueError("Dataset ID is required")

    if not incoming_column or not previous_column:
        raise ValueError("Both column names are required")

    if not analyst:
        raise ValueError("Analyst name is required")

    if confidence is not None and not 0 <= confidence <= 1:
        raise ValueError("Confidence must be between 0 and 1")

    registry = load_registry()

    # Do not allow two active mappings for the same incoming
    # column within one dataset.
    for item in registry:

        if (
            item["dataset_id"] == dataset_id
            and item["incoming_column"] == incoming_column
            and item["decision"] == "APPROVED"
        ):
            if item["previous_column"] == previous_column:
                return {
                    "status": "ALREADY_APPROVED",
                    "message": "This mapping is already approved"
                }

            raise ValueError(
                "This incoming column already has an approved mapping. "
                "A separate correction workflow is required."
            )

        # Do not allow multiple incoming columns to map
        # to the same previous column.
        if (
            item["dataset_id"] == dataset_id
            and item["previous_column"] == previous_column
            and item["decision"] == "APPROVED"
        ):
            raise ValueError(
                "This previous column already has an approved mapping"
            )

    record = {
        "dataset_id": dataset_id,
        "incoming_column": incoming_column,
        "previous_column": previous_column,
        "confidence": confidence,
        "decision": "APPROVED",
        "analyst": analyst,
        "approved_at": datetime.now().isoformat()
    }

    registry.append(record)
    save_registry(registry)

    return {
        "status": "SUCCESS",
        "mapping": record
    }


def reject_mapping(
    dataset_id,
    incoming_column,
    previous_column,
    analyst,
    reason
):
    """
    Save an analyst rejection.

    Rejected suggestions are retained for audit purposes.
    """

    if not all([
        dataset_id,
        incoming_column,
        previous_column,
        analyst,
        reason
    ]):
        raise ValueError(
            "Dataset, columns, analyst and rejection reason are required"
        )

    registry = load_registry()

    record = {
        "dataset_id": dataset_id,
        "incoming_column": incoming_column,
        "previous_column": previous_column,
        "decision": "REJECTED",
        "analyst": analyst,
        "reason": reason,
        "rejected_at": datetime.now().isoformat()
    }

    registry.append(record)
    save_registry(registry)

    return {
        "status": "SUCCESS",
        "mapping": record
    }


def get_approved_mappings(dataset_id):
    """
    Retrieve approved mappings for a dataset.
    """

    registry = load_registry()

    return [
        item
        for item in registry
        if (
            item["dataset_id"] == dataset_id
            and item["decision"] == "APPROVED"
        )
    ]


def get_mapping_history(dataset_id):
    """
    Retrieve all approval and rejection decisions.
    """

    registry = load_registry()

    return [
        item
        for item in registry
        if item["dataset_id"] == dataset_id
    ]
