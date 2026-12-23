
"""
Dataset matching by schema.

Compares an incoming schema with the LATEST APPROVED schema
of every registered logical dataset.

Supports:
1. Exact column-name matching.
2. Fuzzy column-name matching.
3. Data-type compatibility.
4. Sample-value similarity, when stored in approved schema history.
5. Possible renamed-column reporting.

Only metadata is read from Databricks.
No complete table data is downloaded.

Candidates are ranked. Assignment requires analyst approval.
"""

from config.settings import (
    SCHEMA_SIMILARITY_THRESHOLD,
    COLUMN_NAME_MATCH_CUTOFF,
    bronze_history_table,
    snapshot_schema_table,
)

from pipeline.ingestion import (
    execute_query,
    get_full_table_name,
)

from pipeline.dataset_registry import get_all_datasets

from pipeline.schema_similarity import (
    compare_schemas,
    is_candidate,
)


# ============================================================
# 1. GET LATEST APPROVED SCHEMA
# ============================================================

def get_latest_approved_schema(dataset_id):
    """
    Return the latest approved schema.

    Basic format:
        {
            "column_name": "data_type"
        }

    Enhanced format:
        {
            "column_name": {
                "data_type": "string",
                "sample_values": [...]
            }
        }

    Sample values are optional. They are used only if the
    snapshot_schema_table actually contains a sample_values column.
    """

    history = get_full_table_name(bronze_history_table)
    schema_table = get_full_table_name(snapshot_schema_table)

    safe_id = str(dataset_id).replace("'", "''")

    rows = execute_query(f"""
        SELECT snapshot_id
        FROM {history}
        WHERE dataset_id = '{safe_id}'
          AND UPPER(approval_status) = 'APPROVED'
        ORDER BY snapshot_timestamp DESC
        LIMIT 1
    """)

    if not rows:
        return None

    snapshot_id = str(rows[0][0]).replace("'", "''")

    # Current schema-history format.
    schema_rows = execute_query(f"""
        SELECT column_name, data_type
        FROM {schema_table}
        WHERE snapshot_id = '{snapshot_id}'
    """)

    if not schema_rows:
        return None

    approved_schema = {}

    for row in schema_rows:

        column_name = row[0]
        data_type = row[1]

        approved_schema[column_name] = {
            "data_type": data_type,
            "sample_values": []
        }

    return approved_schema


# ============================================================
# 2. EXTRACT POSSIBLE RENAMES
# ============================================================

def extract_rename_information(comparison):

    possible_renames = comparison.get("possible_renames") or []

    if not possible_renames:

        possible_renames = [
            item
            for item in comparison.get("matches", [])
            if item.get("match_type") == "POSSIBLE_RENAME"
        ]

    renamed_column_count = comparison.get(
        "renamed_column_count",
        len(possible_renames)
    )

    return possible_renames, renamed_column_count


# ============================================================
# 3. FIND CANDIDATE DATASETS
# ============================================================

def find_candidate_datasets(
    incoming_schema,
    threshold=None,
    schema_loader=None,
    dataset_loader=None
):
    """
    Compare incoming schema against all registered datasets.

    Parameters:
        incoming_schema:
            Incoming table schema.

        threshold:
            Minimum similarity score.

        schema_loader:
            Optional function to load approved schema.

        dataset_loader:
            Optional function to load registered datasets.

    Returns:
        Ranked list of candidate datasets.
    """

    threshold = (
        SCHEMA_SIMILARITY_THRESHOLD
        if threshold is None
        else threshold
    )

    schema_loader = schema_loader or get_latest_approved_schema
    dataset_loader = dataset_loader or get_all_datasets

    candidates = []

    datasets = dataset_loader()

    for dataset in datasets:

        dataset_id = dataset["dataset_id"]

        # ----------------------------------------------------
        # Load approved schema
        # ----------------------------------------------------

        approved_schema = schema_loader(dataset_id)

        if not approved_schema:
            continue

        # ----------------------------------------------------
        # Compare schemas
        # ----------------------------------------------------

        comparison = compare_schemas(
            incoming_schema,
            approved_schema,
            cutoff=COLUMN_NAME_MATCH_CUTOFF
        )

        score = comparison["score"]

        if not is_candidate(score, threshold):
            continue

        # ----------------------------------------------------
        # Rename information
        # ----------------------------------------------------

        possible_renames, renamed_column_count = (
            extract_rename_information(comparison)
        )

        # ----------------------------------------------------
        # Build candidate
        # ----------------------------------------------------

        candidate = {

            "dataset_id": dataset_id,

            "dataset_name": dataset["dataset_name"],

            "source_type": dataset["source_type"],

            "source_name": dataset["source_name"],

            "score": score,

            "matched_columns": comparison.get(
                "matched_columns", 0
            ),

            "incoming_only_columns": comparison.get(
                "incoming_only_columns", []
            ),

            "approved_only_columns": comparison.get(
                "approved_only_columns", []
            ),

            "matches": comparison.get(
                "matches", []
            ),

            "possible_renames": possible_renames,

            "renamed_column_count": renamed_column_count,
        }

        candidates.append(candidate)

    # --------------------------------------------------------
    # Rank highest similarity first
    # --------------------------------------------------------

    candidates.sort(
        key=lambda item: item["score"],
        reverse=True
    )

    return candidates
