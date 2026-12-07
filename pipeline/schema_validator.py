
from collections import Counter


CONFIRMED_MAPPING_STATUSES = {
    "AUTO_MATCH",
    "PREVIOUSLY_APPROVED"
}

REVIEW_MAPPING_STATUS = "REVIEW_REQUIRED"


def prepare_schema(schema):
    """
    Convert the previous approved schema into a
    consistent list of column metadata.
    """

    prepared = []

    for item in schema:

        if isinstance(item, str):
            prepared.append({
                "original_name": item,
                "data_type": "unknown"
            })

        elif isinstance(item, dict):

            name = item.get(
                "original_name",
                item.get("column_name", item.get("name"))
            )

            if name is None:
                raise ValueError(
                    "Schema column is missing its name"
                )

            prepared.append({
                "original_name": str(name),
                "data_type": str(
                    item.get("data_type", item.get("dtype", "unknown"))
                )
            })

        else:
            raise TypeError(
                "Schema must contain strings or dictionaries"
            )

    return prepared


def get_type_group(data_type):
    """
    Group data types to identify broad compatibility.
    """

    dtype = str(data_type).lower()

    if any(x in dtype for x in [
        "int", "float", "double", "decimal"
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

    return "unknown"


def compare_data_types(previous_type, incoming_type):
    """
    Compare exact data types and broad type groups.

    Different exact types are reported even when
    their broad groups are compatible.
    """

    previous = str(previous_type).strip().lower()
    incoming = str(incoming_type).strip().lower()

    if previous == incoming:
        return {
            "status": "UNCHANGED",
            "previous_type": previous_type,
            "incoming_type": incoming_type,
            "compatible": True
        }

    previous_group = get_type_group(previous_type)
    incoming_group = get_type_group(incoming_type)

    if (
        previous_group != "unknown"
        and previous_group == incoming_group
    ):
        return {
            "status": "TYPE_CHANGED_COMPATIBLE",
            "previous_type": previous_type,
            "incoming_type": incoming_type,
            "compatible": True
        }

    return {
        "status": "TYPE_CHANGED_INCOMPATIBLE",
        "previous_type": previous_type,
        "incoming_type": incoming_type,
        "compatible": False
    }


def find_duplicate_names(names):
    """
    Find exact duplicate column names.
    """

    counts = Counter(names)

    return [
        name
        for name, count in counts.items()
        if count > 1
    ]


def validate_schema(
    incoming_metadata,
    approved_schema,
    mapping_result
):
    """
    Validate today's incoming schema against the
    previous approved schema using Column Mapper output.

    Confirmed mappings:
        AUTO_MATCH
        PREVIOUSLY_APPROVED

    REVIEW_REQUIRED suggestions are not treated as
    confirmed mappings.
    """

    if not isinstance(incoming_metadata, dict):
        raise TypeError(
            "incoming_metadata must be a dictionary"
        )

    if not isinstance(mapping_result, dict):
        raise TypeError(
            "mapping_result must be a dictionary"
        )

    incoming_columns = incoming_metadata.get(
        "columns_metadata", []
    )

    if not incoming_columns:
        raise ValueError(
            "Incoming column metadata is empty"
        )

    previous_columns = prepare_schema(approved_schema)

    if not previous_columns:
        raise ValueError(
            "Previous approved schema is empty"
        )

    # Check duplicate names
    incoming_names = [
        str(item["original_name"])
        for item in incoming_columns
    ]

    previous_names = [
        item["original_name"]
        for item in previous_columns
    ]

    duplicate_incoming = find_duplicate_names(incoming_names)
    duplicate_previous = find_duplicate_names(previous_names)

    if duplicate_incoming or duplicate_previous:
        return {
            "status": "FAILED",
            "message": "Duplicate column names must be resolved first",
            "duplicate_incoming_columns": duplicate_incoming,
            "duplicate_previous_columns": duplicate_previous
        }

    incoming_by_name = {
        str(item["original_name"]): item
        for item in incoming_columns
    }

    previous_by_name = {
        item["original_name"]: item
        for item in previous_columns
    }

    confirmed_mappings = []
    review_mappings = []
    unmapped_columns = []

    used_incoming = set()
    used_previous = set()

    # Process mapper results
    for mapping in mapping_result.get("mappings", []):

        incoming_name = mapping.get("incoming_column")
        previous_name = mapping.get("previous_column")
        mapping_status = mapping.get("status")

        if mapping_status == REVIEW_MAPPING_STATUS:

            review_mappings.append({
                "incoming_column": incoming_name,
                "previous_column": previous_name,
                "confidence": mapping.get("confidence"),
                "status": "REVIEW_REQUIRED"
            })

            continue

        if mapping_status == "UNMAPPED":

            if incoming_name in incoming_by_name:
                unmapped_columns.append(incoming_name)

            continue

        if mapping_status not in CONFIRMED_MAPPING_STATUSES:
            continue

        # Confirm that both columns exist
        if incoming_name not in incoming_by_name:
            raise ValueError(
                f"Mapped incoming column does not exist: {incoming_name}"
            )

        if previous_name not in previous_by_name:
            raise ValueError(
                f"Mapped previous column does not exist: {previous_name}"
            )

        # Enforce one-to-one mappings
        if (
            incoming_name in used_incoming
            or previous_name in used_previous
        ):
            raise ValueError(
                "Conflicting or duplicate column mappings detected"
            )

        used_incoming.add(incoming_name)
        used_previous.add(previous_name)

        type_result = compare_data_types(
            previous_by_name[previous_name]["data_type"],
            incoming_by_name[incoming_name]["data_type"]
        )

        confirmed_mappings.append({
            "incoming_column": incoming_name,
            "previous_column": previous_name,
            "mapping_status": mapping_status,
            "type_comparison": type_result
        })

    # Detect columns without a confirmed mapping.
    # These are structural change candidates, not proof
    # that the business field is genuinely new or removed.
    added_columns = [
        name
        for name in unmapped_columns
        if name not in used_incoming
    ]

    missing_columns = [
        name
        for name in previous_by_name
        if name not in used_previous
    ]

    renamed_columns = [
        {
            "previous_column": item["previous_column"],
            "incoming_column": item["incoming_column"]
        }
        for item in confirmed_mappings
        if item["previous_column"] != item["incoming_column"]
    ]

    unchanged_columns = [
        item["incoming_column"]
        for item in confirmed_mappings
        if (
            item["previous_column"] == item["incoming_column"]
            and item["type_comparison"]["status"] == "UNCHANGED"
        )
    ]

    type_changes = [
        {
            "incoming_column": item["incoming_column"],
            "previous_column": item["previous_column"],
            **item["type_comparison"]
        }
        for item in confirmed_mappings
        if item["type_comparison"]["status"] != "UNCHANGED"
    ]

    incompatible_type_changes = [
        item
        for item in type_changes
        if not item["compatible"]
    ]

    compatible_type_changes = [
        item
        for item in type_changes
        if item["compatible"]
    ]

    # Determine overall validation status
    has_schema_changes = bool(
        added_columns
        or missing_columns
        or type_changes
    )

    if review_mappings:
        status = "REVIEW_REQUIRED"

    elif has_schema_changes:
        status = "ISSUES_FOUND"

    else:
        status = "PASSED"

    return {
        "status": status,
        "dataset_id": mapping_result.get("dataset_id"),
        "total_incoming_columns": len(incoming_columns),
        "total_previous_columns": len(previous_columns),
        "confirmed_mapping_count": len(confirmed_mappings),
        "renamed_column_count": len(renamed_columns),
        "unchanged_column_count": len(unchanged_columns),
        "added_column_count": len(added_columns),
        "missing_column_count": len(missing_columns),
        "type_change_count": len(type_changes),
        "incompatible_type_change_count": len(
            incompatible_type_changes
        ),
        "review_required_count": len(review_mappings),
        "renamed_columns": renamed_columns,
        "unchanged_columns": unchanged_columns,
        "added_columns": added_columns,
        "missing_columns": missing_columns,
        "type_changes": type_changes,
        "incompatible_type_changes": incompatible_type_changes,
        "compatible_type_changes": compatible_type_changes,
        "review_mappings": review_mappings,
        "confirmed_mappings": confirmed_mappings,
        "duplicate_incoming_columns": [],
        "duplicate_previous_columns": [],
        "message": (
            "Schema validation completed"
            if status == "PASSED"
            else "Schema changes or mapping decisions require attention"
        )
    }
