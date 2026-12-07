
import re
from difflib import SequenceMatcher

from pipeline.mapping_approval import get_approved_mappings


AUTO_MATCH_THRESHOLD = 0.90
REVIEW_THRESHOLD = 0.65


def normalize_name(name):
    name = str(name).strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name)
    return name.strip("_")


def get_type_group(data_type):
    dtype = str(data_type).lower()

    if any(x in dtype for x in ["int", "float", "double", "decimal"]):
        return "numeric"

    if any(x in dtype for x in ["str", "object", "string"]):
        return "string"

    if any(x in dtype for x in ["datetime", "date", "timestamp"]):
        return "datetime"

    if "bool" in dtype:
        return "boolean"

    return "other"


def calculate_name_similarity(incoming_name, previous_name):
    incoming = normalize_name(incoming_name)
    previous = normalize_name(previous_name)

    if incoming == previous:
        return 1.0

    sequence_score = SequenceMatcher(
        None, incoming, previous
    ).ratio()

    incoming_tokens = set(incoming.split("_"))
    previous_tokens = set(previous.split("_"))

    union = incoming_tokens | previous_tokens
    intersection = incoming_tokens & previous_tokens

    token_score = (
        len(intersection) / len(union)
        if union else 0
    )

    containment_score = (
        len(intersection) / min(
            len(incoming_tokens),
            len(previous_tokens)
        )
        if incoming_tokens and previous_tokens else 0
    )

    return max(
        sequence_score,
        token_score,
        containment_score * 0.85
    )


def calculate_type_similarity(incoming_type, previous_type):
    incoming_group = get_type_group(incoming_type)
    previous_group = get_type_group(previous_type)

    if incoming_group == "unknown" or previous_group == "unknown":
        return 0.5

    return 1.0 if incoming_group == previous_group else 0.0


def calculate_sample_similarity(incoming_samples, previous_samples):
    if not incoming_samples or not previous_samples:
        return None

    incoming_values = {
        str(value).strip().lower()
        for value in incoming_samples
        if value is not None
    }

    previous_values = {
        str(value).strip().lower()
        for value in previous_samples
        if value is not None
    }

    if not incoming_values or not previous_values:
        return None

    union = incoming_values | previous_values
    intersection = incoming_values & previous_values

    return len(intersection) / len(union)


def calculate_confidence(
    name_score,
    type_score,
    sample_score=None
):
    if sample_score is None:
        score = name_score * 0.80 + type_score * 0.20
    else:
        score = (
            name_score * 0.70
            + type_score * 0.20
            + sample_score * 0.10
        )

    return round(score, 4)


def prepare_schema(schema):
    prepared = []

    for item in schema:

        if isinstance(item, str):
            prepared.append({
                "original_name": item,
                "data_type": "unknown",
                "sample_values": []
            })

        elif isinstance(item, dict):

            name = item.get(
                "original_name",
                item.get("column_name", item.get("name"))
            )

            if name is None:
                raise ValueError("Schema column is missing its name")

            prepared.append({
                "original_name": str(name),
                "data_type": item.get(
                    "data_type",
                    item.get("dtype", "unknown")
                ),
                "sample_values": item.get("sample_values", [])
            })

        else:
            raise TypeError(
                "Schema must contain strings or dictionaries"
            )

    return prepared


def validate_schema(schema, schema_name):
    names = [item["original_name"] for item in schema]

    if len(names) != len(set(names)):
        raise ValueError(
            f"{schema_name} contains duplicate column names"
        )

    normalized = [normalize_name(name) for name in names]

    if len(normalized) != len(set(normalized)):
        raise ValueError(
            f"{schema_name} contains columns with duplicate "
            "normalized names"
        )


def map_columns(
    incoming_metadata,
    approved_schema,
    dataset_id,
    use_saved_mappings=True
):
    """
    Match incoming columns against a previous approved schema.

    Previously approved mappings are reused first.
    Remaining columns are matched using deterministic scoring.

    This function does not modify the incoming DataFrame.
    """

    if not isinstance(incoming_metadata, dict):
        raise TypeError("incoming_metadata must be a dictionary")

    if not dataset_id:
        raise ValueError("Dataset ID is required")

    incoming_columns = incoming_metadata.get(
        "columns_metadata", []
    )

    if not incoming_columns:
        raise ValueError("Incoming column metadata is empty")

    previous_columns = prepare_schema(approved_schema)

    if not previous_columns:
        raise ValueError("Previous approved schema is empty")

    validate_schema(previous_columns, "Previous approved schema")

    incoming_names = [
        str(item["original_name"])
        for item in incoming_columns
    ]

    if len(incoming_names) != len(set(incoming_names)):
        raise ValueError("Incoming schema has duplicate column names")

    incoming_by_name = {
        str(item["original_name"]): item
        for item in incoming_columns
    }

    previous_by_name = {
        item["original_name"]: item
        for item in previous_columns
    }

    mappings = []
    used_incoming = set()
    used_previous = set()

    # STEP 1: Reuse approved mappings
    if use_saved_mappings:

        saved_mappings = get_approved_mappings(dataset_id)

        for saved in saved_mappings:

            incoming_name = saved["incoming_column"]
            previous_name = saved["previous_column"]

            # Ignore mappings whose source column is absent today.
            if incoming_name not in incoming_by_name:
                continue

            # Ignore mappings whose target no longer exists.
            if previous_name not in previous_by_name:
                continue

            if incoming_name in used_incoming:
                raise ValueError(
                    f"Conflicting saved mapping for {incoming_name}"
                )

            if previous_name in used_previous:
                raise ValueError(
                    f"Conflicting saved mapping for {previous_name}"
                )

            incoming_type = incoming_by_name[incoming_name]["data_type"]
            previous_type = previous_by_name[previous_name]["data_type"]

            type_score = calculate_type_similarity(
                incoming_type,
                previous_type
            )

            mappings.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "name_similarity": calculate_name_similarity(
                    incoming_name, previous_name
                ),
                "type_compatibility": type_score,
                "sample_similarity": None,
                "confidence": saved.get("confidence"),
                "status": "PREVIOUSLY_APPROVED",
                "approval_source": saved.get("analyst")
            })

            used_incoming.add(incoming_name)
            used_previous.add(previous_name)

    # STEP 2: Generate candidates for remaining columns
    candidates = []

    for incoming in incoming_columns:

        incoming_name = str(incoming["original_name"])

        if incoming_name in used_incoming:
            continue

        for previous in previous_columns:

            previous_name = previous["original_name"]

            if previous_name in used_previous:
                continue

            name_score = calculate_name_similarity(
                incoming_name, previous_name
            )

            type_score = calculate_type_similarity(
                incoming["data_type"],
                previous["data_type"]
            )

            sample_score = calculate_sample_similarity(
                incoming.get("sample_values", []),
                previous.get("sample_values", [])
            )

            confidence = calculate_confidence(
                name_score,
                type_score,
                sample_score
            )

            candidates.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "name_similarity": round(name_score, 4),
                "type_compatibility": type_score,
                "sample_similarity": (
                    round(sample_score, 4)
                    if sample_score is not None else None
                ),
                "confidence": confidence
            })

    # STEP 3: Select the best available candidates
    candidates.sort(
        key=lambda item: item["confidence"],
        reverse=True
    )

    for candidate in candidates:

        incoming_name = candidate["incoming_column"]
        previous_name = candidate["previous_column"]

        if incoming_name in used_incoming:
            continue

        if previous_name in used_previous:
            continue

        confidence = candidate["confidence"]

        if confidence >= AUTO_MATCH_THRESHOLD:
            status = "AUTO_MATCH"

        elif confidence >= REVIEW_THRESHOLD:
            status = "REVIEW_REQUIRED"

        else:
            continue

        mappings.append({
            **candidate,
            "status": status,
            "approval_source": None
        })

        used_incoming.add(incoming_name)
        used_previous.add(previous_name)

    # STEP 4: Add unmatched incoming columns
    for incoming in incoming_columns:

        name = str(incoming["original_name"])

        if name not in used_incoming:

            mappings.append({
                "incoming_column": name,
                "previous_column": None,
                "name_similarity": None,
                "type_compatibility": None,
                "sample_similarity": None,
                "confidence": 0.0,
                "status": "UNMAPPED",
                "approval_source": None
            })

    # STEP 5: Identify missing previous columns
    missing_previous_columns = [
        item["original_name"]
        for item in previous_columns
        if item["original_name"] not in used_previous
    ]

    return {
        "dataset_id": dataset_id,
        "mappings": mappings,
        "missing_previous_columns": missing_previous_columns,
        "total_incoming_columns": len(incoming_columns),
        "total_previous_columns": len(previous_columns),
        "auto_match_count": sum(
            item["status"] == "AUTO_MATCH"
            for item in mappings
        ),
        "previously_approved_count": sum(
            item["status"] == "PREVIOUSLY_APPROVED"
            for item in mappings
        ),
        "review_required_count": sum(
            item["status"] == "REVIEW_REQUIRED"
            for item in mappings
        ),
        "unmapped_count": sum(
            item["status"] == "UNMAPPED"
            for item in mappings
        ),
        "status": "SUCCESS"
    }
