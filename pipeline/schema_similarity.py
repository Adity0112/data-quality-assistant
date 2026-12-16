
"""
Schema similarity scoring.

Supports:
1. Exact normalized column-name matching.
2. Fuzzy column-name matching.
3. Data-type compatibility.
4. Sample-value similarity for renamed columns.

No Databricks access.
"""

import re
from difflib import SequenceMatcher


# ============================================================
# 1. NORMALIZE COLUMN NAMES
# ============================================================

def normalize_column_name(name):

    text = str(name).strip().lower()

    text = re.sub(r"[\s\-\.]+", "_", text)
    text = re.sub(r"_+", "_", text)

    return text.strip("_")


# ============================================================
# 2. NORMALIZE DATA TYPES
# ============================================================

def normalize_data_type(data_type):

    text = str(data_type or "").lower().strip()

    if any(x in text for x in [
        "int", "long", "short", "bigint"
    ]):
        return "integer"

    if any(x in text for x in [
        "float", "double", "decimal", "numeric"
    ]):
        return "float"

    if any(x in text for x in [
        "string", "varchar", "char", "text"
    ]):
        return "string"

    if any(x in text for x in [
        "date", "timestamp"
    ]):
        return "date"

    if "bool" in text:
        return "boolean"

    return "unknown"


def calculate_type_similarity(left, right):

    left_type = normalize_data_type(left)
    right_type = normalize_data_type(right)

    if left_type == "unknown" or right_type == "unknown":
        return None

    return 1.0 if left_type == right_type else 0.0


# ============================================================
# 3. CONVERT SCHEMA INTO STANDARD FORMAT
# ============================================================

def _schema_to_dict(schema):

    if not schema:
        return {}

    result = {}

    if isinstance(schema, dict):

        for name, value in schema.items():

            if isinstance(value, dict):

                result[str(name)] = {
                    "data_type": value.get(
                        "data_type",
                        value.get("dtype", "")
                    ),
                    "sample_values": value.get(
                        "sample_values",
                        value.get("samples", [])
                    )
                }

            else:

                result[str(name)] = {
                    "data_type": str(value),
                    "sample_values": []
                }

        return result

    for item in schema:

        if isinstance(item, str):

            result[item] = {
                "data_type": "",
                "sample_values": []
            }

            continue

        if not isinstance(item, dict):
            continue

        name = (
            item.get("column_name")
            or item.get("original_name")
            or item.get("name")
        )

        if name is None:
            continue

        result[str(name)] = {
            "data_type": item.get(
                "data_type",
                item.get("dtype", "")
            ),
            "sample_values": item.get(
                "sample_values",
                item.get(
                    "samples",
                    item.get("distinct_values", [])
                )
            )
        }

    return result


# ============================================================
# 4. COLUMN NAME SIMILARITY
# ============================================================

def _name_ratio(left, right):

    return SequenceMatcher(
        None,
        normalize_column_name(left),
        normalize_column_name(right)
    ).ratio()


# ============================================================
# 5. SAMPLE VALUE SIMILARITY
# ============================================================

def calculate_sample_similarity(
    incoming_samples,
    approved_samples
):

    if not incoming_samples or not approved_samples:
        return None

    incoming_values = {
        str(value).strip().lower()
        for value in incoming_samples
        if value is not None
    }

    approved_values = {
        str(value).strip().lower()
        for value in approved_samples
        if value is not None
    }

    if not incoming_values or not approved_values:
        return None

    union = incoming_values | approved_values
    intersection = incoming_values & approved_values

    return len(intersection) / len(union)


# ============================================================
# 6. CALCULATE COLUMN MATCH CONFIDENCE
# ============================================================

def calculate_column_confidence(
    name_score,
    type_score,
    sample_score
):

    if sample_score is not None:

        # Sample values are especially useful for renamed columns.
        return (
            name_score * 0.45
            + (type_score if type_score is not None else 0.5) * 0.15
            + sample_score * 0.40
        )

    return (
        name_score * 0.80
        + (type_score if type_score is not None else 0.5) * 0.20
    )


# ============================================================
# 7. DETERMINE WHETHER TWO COLUMNS CAN MATCH
# ============================================================

def is_possible_column_match(
    name_score,
    type_score,
    sample_score,
    cutoff
):

    # Strong name similarity.
    if name_score >= cutoff:
        return True

    # Different names, but matching values and compatible types.
    if (
        sample_score is not None
        and sample_score >= 0.50
        and type_score == 1.0
    ):
        return True

    # Strong value evidence even if type metadata is unavailable.
    if (
        sample_score is not None
        and sample_score >= 0.80
        and type_score is None
    ):
        return True

    return False


# ============================================================
# 8. MAIN SCHEMA COMPARISON
# ============================================================

def compare_schemas(
    incoming_schema,
    approved_schema,
    cutoff=0.80
):

    incoming = _schema_to_dict(incoming_schema)
    approved = _schema_to_dict(approved_schema)

    used_approved = set()

    matches = []

    remaining = []

    # --------------------------------------------------------
    # PASS 1: EXACT NORMALIZED NAME MATCHING
    # --------------------------------------------------------

    approved_by_norm = {}

    for name in approved:

        normalized = normalize_column_name(name)

        approved_by_norm.setdefault(
            normalized,
            name
        )

    for name, metadata in incoming.items():

        normalized = normalize_column_name(name)

        target = approved_by_norm.get(normalized)

        if target is not None and target not in used_approved:

            used_approved.add(target)

            type_score = calculate_type_similarity(
                metadata["data_type"],
                approved[target]["data_type"]
            )

            matches.append({

                "incoming_column": name,

                "approved_column": target,

                "match_type": "EXACT",

                "name_similarity": 1.0,

                "type_matches": type_score == 1.0,

                "type_similarity": type_score,

                "sample_similarity": None,

                "confidence": 1.0
            })

        else:

            remaining.append(name)

    # --------------------------------------------------------
    # PASS 2: FUZZY + DATA TYPE + SAMPLE VALUE MATCHING
    # --------------------------------------------------------

    pairs = []

    for incoming_name in remaining:

        incoming_metadata = incoming[incoming_name]

        for approved_name, approved_metadata in approved.items():

            if approved_name in used_approved:
                continue

            name_score = _name_ratio(
                incoming_name,
                approved_name
            )

            type_score = calculate_type_similarity(
                incoming_metadata["data_type"],
                approved_metadata["data_type"]
            )

            sample_score = calculate_sample_similarity(
                incoming_metadata["sample_values"],
                approved_metadata["sample_values"]
            )

            if not is_possible_column_match(
                name_score,
                type_score,
                sample_score,
                cutoff
            ):
                continue

            confidence = calculate_column_confidence(
                name_score,
                type_score,
                sample_score
            )

            pairs.append({

                "incoming_column": incoming_name,

                "approved_column": approved_name,

                "name_similarity": round(name_score, 4),

                "type_similarity": type_score,

                "type_matches": type_score == 1.0,

                "sample_similarity": (
                    round(sample_score, 4)
                    if sample_score is not None
                    else None
                ),

                "confidence": round(confidence, 4)
            })

    # Highest-confidence matches first.
    pairs.sort(
        key=lambda x: (
            x["confidence"],
            x["name_similarity"]
        ),
        reverse=True
    )

    matched_incoming = set()

    for pair in pairs:

        incoming_name = pair["incoming_column"]
        approved_name = pair["approved_column"]

        if incoming_name in matched_incoming:
            continue

        if approved_name in used_approved:
            continue

        matched_incoming.add(incoming_name)
        used_approved.add(approved_name)

        pair["match_type"] = "POSSIBLE_RENAME"

        matches.append(pair)

    # --------------------------------------------------------
    # PASS 3: FIND UNMATCHED COLUMNS
    # --------------------------------------------------------

    unmatched_incoming = [
        name
        for name in incoming
        if name not in {
            item["incoming_column"]
            for item in matches
        }
    ]

    unmatched_approved = [
        name
        for name in approved
        if name not in used_approved
    ]

    # --------------------------------------------------------
    # PASS 4: CALCULATE DATASET SIMILARITY
    # --------------------------------------------------------

    distinct_total = (
        len(matches)
        + len(unmatched_incoming)
        + len(unmatched_approved)
    )

    score = (
        len(matches) / distinct_total
        if distinct_total
        else 0.0
    )

    return {

        "score": round(score, 4),

        "matched_columns": len(matches),

        "incoming_only_columns": unmatched_incoming,

        "approved_only_columns": unmatched_approved,

        "matches": matches,

        "possible_renames": [
            item
            for item in matches
            if item["match_type"] == "POSSIBLE_RENAME"
        ],

        "renamed_column_count": sum(
            item["match_type"] == "POSSIBLE_RENAME"
            for item in matches
        )
    }


# ============================================================
# 9. CANDIDATE VALIDATION
# ============================================================

def is_candidate(score, threshold):

    return score >= threshold
