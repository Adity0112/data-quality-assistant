
import re
from difflib import SequenceMatcher

from pipeline.mapping_approval import (
    get_approved_mappings,
    get_mapping_history
)


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

AUTO_MATCH_THRESHOLD = 0.90
REVIEW_THRESHOLD = 0.65


# --------------------------------------------------
# 1. NORMALIZE COLUMN NAMES
# --------------------------------------------------

def normalize_name(name):
    name = str(name).strip().lower()
    name = re.sub(r"[^a-z0-9]+", "_", name)

    return name.strip("_")


# --------------------------------------------------
# 2. GROUP DATA TYPES
# --------------------------------------------------

def get_type_group(data_type):

    dtype = str(data_type).lower()

    if any(x in dtype for x in [
        "int", "float", "double", "decimal", "numeric"
    ]):
        return "numeric"

    if any(x in dtype for x in [
        "str", "object", "string"
    ]):
        return "string"

    if any(x in dtype for x in [
        "datetime", "date", "timestamp"
    ]):
        return "datetime"

    if "bool" in dtype:
        return "boolean"

    return "other"


# --------------------------------------------------
# 3. CALCULATE NAME SIMILARITY
# --------------------------------------------------

def calculate_name_similarity(incoming_name, previous_name):

    incoming = normalize_name(incoming_name)
    previous = normalize_name(previous_name)

    if incoming == previous:
        return 1.0

    sequence_score = SequenceMatcher(
        None,
        incoming,
        previous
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


# --------------------------------------------------
# 4. COMPARE DATA TYPE COMPATIBILITY
# --------------------------------------------------

def calculate_type_similarity(incoming_type, previous_type):

    incoming_group = get_type_group(incoming_type)
    previous_group = get_type_group(previous_type)

    if incoming_group == "other" or previous_group == "other":
        return 0.5

    if incoming_group == previous_group:
        return 1.0

    return 0.0


# --------------------------------------------------
# 5. COMPARE SAMPLE VALUES
# --------------------------------------------------

def calculate_sample_similarity(
    incoming_samples,
    previous_samples
):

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


# --------------------------------------------------
# 6. CALCULATE CONFIDENCE
# --------------------------------------------------

def calculate_confidence(
    name_score,
    type_score,
    sample_score=None
):

    if sample_score is None:

        score = (
            name_score * 0.80
            + type_score * 0.20
        )

    else:

        score = (
            name_score * 0.70
            + type_score * 0.20
            + sample_score * 0.10
        )

    return round(score, 4)


# --------------------------------------------------
# 7. PREPARE SCHEMA
# --------------------------------------------------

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
                item.get(
                    "column_name",
                    item.get("name")
                )
            )

            if name is None:
                raise ValueError(
                    "Schema column is missing its name"
                )

            prepared.append({
                "original_name": str(name),
                "data_type": str(
                    item.get(
                        "data_type",
                        item.get("dtype", "unknown")
                    )
                ),
                "sample_values": item.get(
                    "sample_values",
                    []
                )
            })

        else:

            raise TypeError(
                "Schema must contain strings or dictionaries"
            )

    return prepared


# --------------------------------------------------
# 8. VALIDATE SCHEMA NAMES
# --------------------------------------------------

def validate_schema(schema, schema_name):

    names = [
        item["original_name"]
        for item in schema
    ]

    if len(names) != len(set(names)):
        raise ValueError(
            f"{schema_name} contains duplicate column names"
        )

    normalized = [
        normalize_name(name)
        for name in names
    ]

    if len(normalized) != len(set(normalized)):
        raise ValueError(
            f"{schema_name} contains columns with duplicate "
            "normalized names"
        )


# --------------------------------------------------
# 9. MAIN COLUMN MAPPING FUNCTION
# --------------------------------------------------

def map_columns(
    incoming_metadata,
    approved_schema,
    dataset_id,
    use_saved_mappings=True
):
    """
    Match incoming columns against the previous approved schema.

    Matching priority:

    1. Previously approved analyst mappings.
    2. Exact normalized column-name matches.
    3. Similarity-based candidate matching.
    4. Identify new and missing columns.

    Rejected mappings are not suggested again.

    DataFrame values and data types are never modified.
    """

    if not isinstance(incoming_metadata, dict):
        raise TypeError(
            "incoming_metadata must be a dictionary"
        )

    if not dataset_id:
        raise ValueError(
            "Dataset ID is required"
        )

    incoming_columns = incoming_metadata.get(
        "columns_metadata",
        []
    )

    if not incoming_columns:
        raise ValueError(
            "Incoming column metadata is empty"
        )

    incoming_columns = prepare_schema(incoming_columns)
    previous_columns = prepare_schema(approved_schema)

    if not previous_columns:
        raise ValueError(
            "Previous approved schema is empty"
        )

    validate_schema(
        incoming_columns,
        "Incoming schema"
    )

    validate_schema(
        previous_columns,
        "Previous approved schema"
    )

    incoming_by_name = {
        item["original_name"]: item
        for item in incoming_columns
    }

    previous_by_name = {
        item["original_name"]: item
        for item in previous_columns
    }

    mappings = []

    used_incoming = set()
    used_previous = set()

    rejected_pairs = set()

    # ==============================================
    # STEP 1: LOAD SAVED MAPPING HISTORY
    # ==============================================

    mapping_history = get_mapping_history(dataset_id)

    for item in mapping_history:

        if item.get("decision") == "REJECTED":

            rejected_pairs.add((
                item["incoming_column"],
                item["previous_column"]
            ))

    # ==============================================
    # STEP 2: REUSE APPROVED MAPPINGS
    # ==============================================

    if use_saved_mappings:

        saved_mappings = get_approved_mappings(dataset_id)

        for saved in saved_mappings:

            incoming_name = saved["incoming_column"]
            previous_name = saved["previous_column"]

            if incoming_name not in incoming_by_name:
                continue

            if previous_name not in previous_by_name:
                continue

            if (
                incoming_name in used_incoming
                or previous_name in used_previous
            ):
                raise ValueError(
                    "Conflicting saved mappings detected"
                )

            incoming_type = incoming_by_name[
                incoming_name
            ]["data_type"]

            previous_type = previous_by_name[
                previous_name
            ]["data_type"]

            type_score = calculate_type_similarity(
                incoming_type,
                previous_type
            )

            mappings.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "name_similarity": calculate_name_similarity(
                    incoming_name,
                    previous_name
                ),
                "type_compatibility": type_score,
                "sample_similarity": None,
                "confidence": saved.get("confidence"),
                "status": "PREVIOUSLY_APPROVED",
                "approval_source": saved.get("analyst")
            })

            used_incoming.add(incoming_name)
            used_previous.add(previous_name)

    # ==============================================
    # STEP 3: EXACT NORMALIZED NAME MATCHING
    # ==============================================

    for incoming in incoming_columns:

        incoming_name = incoming["original_name"]

        if incoming_name in used_incoming:
            continue

        normalized_incoming = normalize_name(
            incoming_name
        )

        for previous in previous_columns:

            previous_name = previous["original_name"]

            if previous_name in used_previous:
                continue

            if (
                incoming_name,
                previous_name
            ) in rejected_pairs:
                continue

            normalized_previous = normalize_name(
                previous_name
            )

            if normalized_incoming != normalized_previous:
                continue

            type_score = calculate_type_similarity(
                incoming["data_type"],
                previous["data_type"]
            )

            mappings.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "name_similarity": 1.0,
                "type_compatibility": type_score,
                "sample_similarity": None,
                "confidence": 1.0,
                "status": "AUTO_MATCH",
                "approval_source": "EXACT_NORMALIZED_NAME"
            })

            used_incoming.add(incoming_name)
            used_previous.add(previous_name)

            break

    # ==============================================
    # STEP 4: GENERATE SIMILARITY CANDIDATES
    # ==============================================

    candidates = []

    for incoming in incoming_columns:

        incoming_name = incoming["original_name"]

        if incoming_name in used_incoming:
            continue

        for previous in previous_columns:

            previous_name = previous["original_name"]

            if previous_name in used_previous:
                continue

            if (
                incoming_name,
                previous_name
            ) in rejected_pairs:
                continue

            name_score = calculate_name_similarity(
                incoming_name,
                previous_name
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
                    if sample_score is not None
                    else None
                ),
                "confidence": confidence
            })

    # ==============================================
    # STEP 5: SELECT BEST CANDIDATES
    # ==============================================

    candidates.sort(
        key=lambda item: (
            item["confidence"],
            item["name_similarity"]
        ),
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

    # ==============================================
    # STEP 6: IDENTIFY NEW INCOMING COLUMNS
    # ==============================================

    new_columns = []

    for incoming in incoming_columns:

        name = incoming["original_name"]

        if name not in used_incoming:

            new_columns.append(name)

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

    # ==============================================
    # STEP 7: IDENTIFY REMOVED PREVIOUS COLUMNS
    # ==============================================

    missing_previous_columns = [
        item["original_name"]
        for item in previous_columns
        if item["original_name"] not in used_previous
    ]

    # ==============================================
    # STEP 8: IDENTIFY TYPE CHANGES
    # ==============================================

    type_changes = []

    for mapping in mappings:

        previous_name = mapping.get("previous_column")
        incoming_name = mapping.get("incoming_column")

        if not previous_name or not incoming_name:
            continue

        previous_type = previous_by_name[
            previous_name
        ]["data_type"]

        incoming_type = incoming_by_name[
            incoming_name
        ]["data_type"]

        if str(previous_type).strip().lower() != str(
            incoming_type
        ).strip().lower():

            type_changes.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "previous_type": previous_type,
                "incoming_type": incoming_type,
                "compatible": (
                    get_type_group(previous_type)
                    == get_type_group(incoming_type)
                    and get_type_group(previous_type) != "other"
                )
            })

    # ==============================================
    # STEP 9: RETURN RESULTS
    # ==============================================

    return {
        "dataset_id": dataset_id,
        "mappings": mappings,

        "new_columns": new_columns,
        "missing_previous_columns": missing_previous_columns,

        "type_changes": type_changes,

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
