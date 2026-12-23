
"""
NEXUS AI - BUSINESS KEY DISCOVERY

Discovers possible single-column and composite business keys
from previous and current Databricks snapshot schemas.

Only schema metadata is read.
No full dataset is downloaded.
"""

from itertools import combinations

from pipeline.ingestion import get_table_schema


METADATA_COLUMNS = {
    "row_id",
    "snapshot_id",
    "snapshot_timestamp",
    "source_table",
    "dataset_id"
}

IDENTIFIER_HINTS = {
    "id",
    "key",
    "code",
    "number",
    "no",
    "uuid",
    "reference",
    "ref"
}

MAX_COMBINATION_COLUMNS = 12
MAX_CANDIDATES = 80


def normalize_name(value):
    return str(value).strip().lower()


def is_metadata_column(column_name):
    return normalize_name(column_name) in METADATA_COLUMNS


def get_column_map(table_name):
    """
    Read schema metadata and return normalized column information.
    """

    schema = get_table_schema(table_name)

    result = {}

    for column in schema:

        name = column.get("column_name")
        data_type = column.get("data_type", "")

        if not name or is_metadata_column(name):
            continue

        result[normalize_name(name)] = {
            "column_name": name,
            "data_type": str(data_type).strip()
        }

    return result


def normalize_data_type(data_type):
    return " ".join(str(data_type).strip().lower().split())


def identifier_priority(column_name):
    """
    Name-based ranking only.
    This does not prove that a column is a valid business key.
    """

    name = normalize_name(column_name)

    tokens = name.replace("-", "_").split("_")

    score = 0

    for token in tokens:
        if token in IDENTIFIER_HINTS:
            score += 10

    if name.endswith("id"):
        score += 15

    if name.endswith("_id"):
        score += 15

    if name in {
        "id",
        "uuid",
        "record_id",
        "business_key"
    }:
        score += 25

    return score


def is_supported_type(data_type):
    """
    Allow ordinary scalar columns.
    Exclude complex and unsupported data types.
    """

    data_type = normalize_data_type(data_type)

    unsupported = (
        "array",
        "map",
        "struct",
        "binary",
        "variant",
        "void",
        "null"
    )

    return not any(
        data_type.startswith(item)
        for item in unsupported
    )


def discover_business_key_candidates(
    previous_snapshot_table,
    current_snapshot_table,
    max_candidates=MAX_CANDIDATES
):
    """
    Discover possible business keys from two snapshots.

    Returns:
        [
            {
                "key_columns": ["Tyre_ID"],
                "candidate_type": "SINGLE",
                "priority": 25,
                "reason": "Identifier-like column name."
            }
        ]
    """

    if not previous_snapshot_table or not current_snapshot_table:
        raise ValueError(
            "Both snapshot table names are required."
        )

    if (
        not isinstance(max_candidates, int)
        or isinstance(max_candidates, bool)
        or max_candidates < 1
    ):
        raise ValueError(
            "max_candidates must be a positive integer."
        )

    # -----------------------------------------------------
    # 1. READ BOTH SCHEMAS
    # -----------------------------------------------------

    previous_map = get_column_map(previous_snapshot_table)
    current_map = get_column_map(current_snapshot_table)

    common_names = sorted(
        set(previous_map) & set(current_map)
    )

    common_columns = []

    # -----------------------------------------------------
    # 2. FIND COMPATIBLE COMMON COLUMNS
    # -----------------------------------------------------

    for normalized_name in common_names:

        previous_column = previous_map[normalized_name]
        current_column = current_map[normalized_name]

        previous_type = normalize_data_type(
            previous_column["data_type"]
        )

        current_type = normalize_data_type(
            current_column["data_type"]
        )

        if previous_type != current_type:
            continue

        if not is_supported_type(current_type):
            continue

        column_name = current_column["column_name"]

        common_columns.append({
            "column_name": column_name,
            "data_type": current_column["data_type"],
            "priority": identifier_priority(column_name)
        })

    # -----------------------------------------------------
    # 3. RANK COLUMNS
    # -----------------------------------------------------

    common_columns.sort(
        key=lambda item: (
            item["priority"],
            normalize_name(item["column_name"])
        ),
        reverse=True
    )

    if not common_columns:
        return []

    candidates = []
    seen = set()

    def add_candidate(columns, candidate_type):

        normalized = tuple(
            normalize_name(column)
            for column in columns
        )

        if normalized in seen:
            return

        seen.add(normalized)

        priority = sum(
            identifier_priority(column)
            for column in columns
        )

        candidates.append({
            "key_columns": list(columns),
            "candidate_type": candidate_type,
            "priority": priority,
            "reason": (
                "Identifier-like column name."
                if priority > 0
                else "Generated from common snapshot columns."
            )
        })

    # -----------------------------------------------------
    # 4. SINGLE-COLUMN CANDIDATES
    # -----------------------------------------------------

    for column in common_columns:

        add_candidate(
            [column["column_name"]],
            "SINGLE"
        )

        if len(candidates) >= max_candidates:
            return candidates

    # -----------------------------------------------------
    # 5. COMPOSITE CANDIDATES
    # -----------------------------------------------------

    combination_columns = common_columns[
        :MAX_COMBINATION_COLUMNS
    ]

    for size in (2, 3):

        for group in combinations(
            combination_columns,
            size
        ):

            names = [
                item["column_name"]
                for item in group
            ]

            add_candidate(
                names,
                "COMPOSITE"
            )

            if len(candidates) >= max_candidates:
                return candidates

    return candidates


def discover_business_keys_from_snapshots(
    previous_snapshot_table,
    current_snapshot_table,
    max_candidates=MAX_CANDIDATES
):
    """
    Compatibility wrapper for Business Key Agent.
    """

    return discover_business_key_candidates(
        previous_snapshot_table=previous_snapshot_table,
        current_snapshot_table=current_snapshot_table,
        max_candidates=max_candidates
    )
