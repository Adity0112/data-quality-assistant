
import pandas as pd
import traceback

from pipeline.dataset_registry import (
    register_dataset,
    get_dataset,
    get_dataset_by_source,
    get_all_datasets,
    assign_source_to_dataset
)

from pipeline.dataset_matcher import find_candidate_datasets
from pipeline.data_standardizer import standardize_dataset
from pipeline.data_profiler import profile_dataset

from pipeline.snapshot_manager import (
    get_latest_snapshots,
    get_snapshot_schema
)

from config.settings import SCHEMA_SIMILARITY_THRESHOLD

from agent.state import (
    WorkflowState,
    DatasetCandidate,
    ApprovalRequest
)


# ============================================================
# 1. PREPARE FILE DATASET INFORMATION
# ============================================================

def prepare_file_dataset_information(df, source_name):

    if not isinstance(df, pd.DataFrame):
        raise TypeError(
            "File upload data must be a Pandas DataFrame."
        )

    if df.empty:
        raise ValueError(
            "Incoming file dataset contains no rows."
        )

    standardization_result = standardize_dataset(
        df=df,
        file_name=source_name
    )

    standardized_df = standardization_result["data"]

    profile_result = profile_dataset(
        standardized_df,
        file_name=source_name
    )

    incoming_schema = [
        {
            "column_name": str(column),
            "data_type": str(dtype)
        }
        for column, dtype in standardized_df.dtypes.items()
    ]

    return {
        "data": standardized_df,
        "schema": incoming_schema,
        "data_ref": None,
        "normalization_result": standardization_result["metadata"],
        "profile_result": profile_result
    }


# ============================================================
# 2. RESOLVE DATABRICKS TABLE REFERENCE
# ============================================================

def resolve_databricks_data_ref(state):

    profile_result = state.get("profile_result") or {}

    data_ref = (
        state.get("data_ref")
        or profile_result.get("table_name")
        or profile_result.get("full_table_name")
        or state.get("full_table_name")
    )

    catalog = state.get("catalog")
    schema_name = state.get("schema_name")

    table_name = (
        state.get("table_name")
        or state.get("source_name")
    )

    if (
        not data_ref
        and catalog
        and schema_name
        and table_name
    ):

        data_ref = (
            f"`{catalog}`."
            f"`{schema_name}`."
            f"`{table_name}`"
        )

    if not data_ref and table_name:
        data_ref = table_name

    return data_ref


# ============================================================
# 3. PREPARE DATABRICKS DATASET INFORMATION
# ============================================================

def prepare_databricks_dataset_information(state):

    print("[DATASET] Resolving Databricks table reference...")

    profile_result = state.get("profile_result") or {}

    total_rows = state.get("total_rows", 0)
    total_columns = state.get("total_columns", 0)

    data_ref = resolve_databricks_data_ref(state)

    incoming_schema = (
        state.get("incoming_schema")
        or profile_result.get("columns")
        or []
    )

    if not incoming_schema:
        raise ValueError(
            "Databricks table schema is missing. "
            "Check the Ingestion Agent output."
        )

    if isinstance(incoming_schema, dict):

        normalized_schema = []

        for column_name, column_info in incoming_schema.items():

            if isinstance(column_info, dict):

                item = dict(column_info)
                item.setdefault("column_name", column_name)
                normalized_schema.append(item)

            else:

                normalized_schema.append({
                    "column_name": str(column_name),
                    "data_type": str(column_info)
                })

        incoming_schema = normalized_schema

    elif isinstance(incoming_schema, list):

        normalized_schema = []

        for column in incoming_schema:

            if isinstance(column, dict):
                normalized_schema.append(dict(column))

            elif isinstance(column, str):
                normalized_schema.append({
                    "column_name": column,
                    "data_type": "unknown"
                })

        incoming_schema = normalized_schema

    else:

        raise ValueError(
            "Unsupported Databricks schema format."
        )

    if not data_ref:
        raise ValueError(
            "Could not resolve Databricks table reference. "
            "Expected data_ref, full_table_name, or "
            "catalog/schema/table_name in workflow state."
        )

    print(
        "[DATASET] Resolved Databricks reference:",
        data_ref
    )

    print(
        "[DATASET] Databricks schema columns:",
        len(incoming_schema)
    )

    normalization_result = {
        "status": "DEFERRED_TO_SQL",
        "message": (
            "Databricks dataset remains in Databricks. "
            "Transformations will be performed using SQL "
            "by downstream agents."
        ),
        "execution_location": "DATABRICKS"
    }

    if not profile_result:

        profile_result = {
            "table_name": data_ref,
            "full_table_name": data_ref,
            "total_rows": total_rows,
            "total_columns": total_columns,
            "columns": incoming_schema,
            "sample_records": state.get(
                "preview_records", []
            )
        }

    else:

        profile_result = dict(profile_result)

        profile_result.setdefault("table_name", data_ref)
        profile_result.setdefault("full_table_name", data_ref)
        profile_result.setdefault("total_rows", total_rows)
        profile_result.setdefault("total_columns", total_columns)
        profile_result.setdefault("columns", incoming_schema)

    return {
        "data": None,
        "schema": incoming_schema,
        "data_ref": data_ref,
        "normalization_result": normalization_result,
        "profile_result": profile_result
    }


# ============================================================
# 4. ENRICH SCHEMA WITH SAMPLE VALUES
# ============================================================

def enrich_schema_with_samples(schema, preview_records):

    if not schema:
        return []

    preview_records = preview_records or []

    if isinstance(schema, dict):

        schema_columns = []

        for column_name, column_info in schema.items():

            if isinstance(column_info, dict):

                metadata = dict(column_info)
                metadata.setdefault("column_name", column_name)
                schema_columns.append(metadata)

            else:

                schema_columns.append({
                    "column_name": column_name,
                    "data_type": column_info
                })

    elif isinstance(schema, list):

        schema_columns = []

        for column in schema:

            if isinstance(column, dict):
                schema_columns.append(dict(column))

            elif isinstance(column, str):
                schema_columns.append({
                    "column_name": column,
                    "data_type": "unknown"
                })

    else:
        return []

    samples_by_column = {}

    for record in preview_records:

        if isinstance(record, dict):
            record_data = record

        elif hasattr(record, "asDict"):
            record_data = record.asDict(recursive=True)

        else:
            continue

        for column_name, value in record_data.items():

            if value is None:
                continue

            samples = samples_by_column.setdefault(
                column_name, []
            )

            if len(samples) < 10:
                samples.append(value)

    enriched_schema = []

    for column in schema_columns:

        column_name = (
            column.get("column_name")
            or column.get("original_name")
            or column.get("name")
        )

        if not column_name:
            enriched_schema.append(column)
            continue

        existing_samples = column.get(
            "sample_values",
            column.get("samples", [])
        )

        if not existing_samples:
            existing_samples = samples_by_column.get(
                column_name, []
            )

        column["sample_values"] = list(
            existing_samples
        )[:10]

        enriched_schema.append(column)

    return enriched_schema


# ============================================================
# 5. GET REGISTERED DATASET CANDIDATES
# ============================================================

def get_dataset_candidates():

    registered_datasets = get_all_datasets()

    candidates = []

    for dataset in registered_datasets:

        candidates.append(
            DatasetCandidate(
                dataset_id=dataset["dataset_id"],
                dataset_name=dataset["dataset_name"],
                source_type=dataset["source_type"],
                source_name=dataset["source_name"],
                confidence=0.0,
                reason=(
                    "Existing registered dataset. "
                    "Analyst confirmation is required."
                )
            )
        )

    return candidates


# ============================================================
# 6. GET SCORED DATASET CANDIDATES
# ============================================================

def get_scored_dataset_candidates(
    incoming_schema,
    preview_records=None
):

    enriched_schema = enrich_schema_with_samples(
        schema=incoming_schema,
        preview_records=preview_records
    )

    matches = find_candidate_datasets(
        enriched_schema,
        threshold=SCHEMA_SIMILARITY_THRESHOLD
    )

    candidates = []

    for match in matches:

        possible_renames = match.get(
            "possible_renames", []
        )

        rename_count = (
            len(possible_renames)
            if isinstance(possible_renames, list)
            else 0
        )

        if rename_count == 0:

            column_matches = match.get("matches", [])

            rename_count = sum(
                1
                for item in column_matches
                if isinstance(item, dict)
                and item.get("match_type") == "POSSIBLE_RENAME"
            )

        score = float(match["score"])

        reason = (
            f"Schema similarity {score:.0%}: "
            f"{match['matched_columns']} matching column(s); "
            f"{len(match['incoming_only_columns'])} new, "
            f"{len(match['approved_only_columns'])} missing."
        )

        if rename_count:
            reason += (
                f" {rename_count} possible renamed column(s) detected."
            )

        reason += " Analyst approval is required."

        candidates.append(
            DatasetCandidate(
                dataset_id=match["dataset_id"],
                dataset_name=match["dataset_name"],
                source_type=match["source_type"],
                source_name=match["source_name"],
                confidence=score,
                reason=reason
            )
        )

    return candidates, matches


# ============================================================
# 7. IDENTIFY DATASET USING EXACT SOURCE
# ============================================================

def identify_dataset_by_source(source_type, source_name):

    print(
        f"[DATASET] Looking up source: "
        f"{source_type} / {source_name}"
    )

    dataset = get_dataset_by_source(
        source_type=source_type,
        source_name=source_name
    )

    if dataset:

        print(
            "[DATASET] Exact source registration found: "
            f"{dataset.get('dataset_id')}"
        )

        return {
            "status": "IDENTIFIED",
            "dataset": dataset,
            "reason": "Registered source match."
        }

    print(
        "[DATASET] No exact source registration found."
    )

    return {
        "status": "NOT_FOUND",
        "dataset": None,
        "reason": "Source is not registered."
    }


# ============================================================
# 8. IDENTIFY DATASET USING ANALYST SELECTION
# ============================================================

def identify_dataset_by_selection(dataset_id):

    if not dataset_id:
        return None

    dataset = get_dataset(dataset_id)

    if dataset is None:
        raise ValueError(
            f"Selected dataset ID does not exist in registry: "
            f"{dataset_id}"
        )

    return dataset


# ============================================================
# 9. REGISTER NEW DATASET AFTER APPROVAL
# ============================================================

def register_new_dataset_after_approval(
    dataset_name,
    source_type,
    source_name,
    description=None
):

    if not dataset_name or not dataset_name.strip():
        raise ValueError(
            "Dataset name is required for registration."
        )

    result = register_dataset(
        dataset_name=dataset_name.strip(),
        source_type=source_type,
        source_name=source_name,
        description=description
    )

    if not isinstance(result, dict):
        raise RuntimeError(
            "Unexpected response from dataset registry."
        )

    if result.get("status") not in [
        "SUCCESS",
        "ALREADY_REGISTERED"
    ]:
        raise RuntimeError(
            f"Dataset registration failed: {result}"
        )

    dataset = result.get("dataset")

    if not dataset:
        raise RuntimeError(
            "Registration response does not contain dataset details."
        )

    return dataset


# ============================================================
# 10. REQUEST ANALYST CONFIRMATION
# ============================================================

def request_dataset_confirmation(
    source_type,
    source_name,
    candidates
):

    options = [
        (
            f"{candidate.dataset_name} "
            f"({candidate.dataset_id})"
        )
        for candidate in candidates
    ]

    options.append("REGISTER_NEW_DATASET")

    approval_request = ApprovalRequest(
        required=True,
        approval_type="DATASET_IDENTIFICATION",
        message=(
            f"The incoming source '{source_name}' is not registered. "
            + (
                f"{len(candidates)} registered dataset(s) have a "
                "similar schema. Choose an existing dataset or "
                "approve registration as a new dataset."
                if candidates
                else
                "No registered dataset has a similar schema. "
                "Approve registration as a new dataset or reject."
            )
        ),
        options=options,
        status="PENDING"
    )

    return {
        "dataset_id": None,
        "dataset_name": None,
        "dataset_identification_status": "REVIEW_REQUIRED",
        "dataset_candidates": candidates,
        "approval_required": True,
        "approval_type": "DATASET_IDENTIFICATION",
        "approval_status": "PENDING",
        "approval_message": approval_request.message,
        "approval_requests": [approval_request],
        "current_agent": "DATASET_AGENT",
        "next_agent": "",
        "workflow_status": "WAITING_FOR_APPROVAL"
    }


# ============================================================
# 11. PREPARE INCOMING DATASET
# ============================================================

def prepare_incoming_dataset(state):

    source_type = state.get("source_type")

    if source_type == "FILE_UPLOAD":

        df = state.get("incoming_data")

        if not isinstance(df, pd.DataFrame):
            raise ValueError(
                "File upload DataFrame is missing. "
                "Run the Ingestion Agent first."
            )

        return prepare_file_dataset_information(
            df=df,
            source_name=state.get("source_name")
        )

    if source_type == "DATABRICKS_TABLE":

        return prepare_databricks_dataset_information(state)

    raise ValueError(
        f"Unsupported source type: {source_type}"
    )


# ============================================================
# 12. FIND LATEST APPROVED BASELINE
# ============================================================

def get_dataset_approved_baseline(dataset):

    dataset_id = dataset["dataset_id"]
    source_type = dataset.get("source_type")

    if source_type != "DATABRICKS_TABLE":

        return {
            "has_approved_baseline": False,
            "baseline_snapshot": None,
            "baseline_schema": [],
            "baseline_message": (
                "Baseline lookup is currently supported "
                "for registered Databricks datasets."
            )
        }

    print(
        f"[DATASET] Searching approved baseline for {dataset_id}"
    )

    history_result = get_latest_snapshots(
        dataset_id=dataset_id
    )

    baseline = history_result.get("baseline_snapshot")

    if baseline is None:

        print("[DATASET] No approved baseline found.")

        return {
            "has_approved_baseline": False,
            "baseline_snapshot": None,
            "baseline_schema": [],
            "baseline_message": history_result.get(
                "message",
                "No approved baseline exists."
            )
        }

    if baseline.get("dataset_id") != dataset_id:
        raise ValueError(
            "BASELINE IDENTITY MISMATCH: "
            "The selected snapshot belongs to another dataset."
        )

    if str(
        baseline.get("approval_status", "")
    ).upper() != "APPROVED":

        raise ValueError(
            "Invalid baseline: selected snapshot is not APPROVED."
        )

    print(
        f"[DATASET] Approved snapshot found: "
        f"{baseline['snapshot_id']}"
    )

    baseline_schema = get_snapshot_schema(
        snapshot_id=baseline["snapshot_id"],
        dataset_id=dataset_id
    )

    if not baseline_schema:
        raise ValueError(
            "Approved snapshot exists, but its schema is missing."
        )

    print(
        f"[DATASET] Baseline schema columns: "
        f"{len(baseline_schema)}"
    )

    return {
        "has_approved_baseline": True,
        "baseline_snapshot": baseline,
        "baseline_schema": baseline_schema,
        "baseline_message": (
            "Latest approved baseline and schema retrieved successfully."
        )
    }


# ============================================================
# 13. BUILD SUCCESSFUL IDENTIFICATION RESPONSE
# ============================================================

def build_identification_response(
    dataset,
    preparation,
    state,
    is_new_dataset=False
):

    if not dataset:
        raise ValueError(
            "Cannot build identification response without a dataset."
        )

    if not dataset.get("dataset_id"):
        raise ValueError(
            "Identified dataset does not contain a dataset ID."
        )

    if not dataset.get("dataset_name"):
        raise ValueError(
            "Identified dataset does not contain a dataset name."
        )

    source_type = state.get("source_type")

    is_databricks = source_type == "DATABRICKS_TABLE"

    baseline_result = get_dataset_approved_baseline(dataset)

    print("[DATASET] Baseline lookup completed.")

    if baseline_result["has_approved_baseline"]:
        print("[DATASET] Existing approved baseline is available.")
    else:
        print("[DATASET] First approved baseline is not available.")

    if is_databricks:

        resolved_data_ref = (
            preparation.get("data_ref")
            or state.get("data_ref")
            or resolve_databricks_data_ref(state)
        )

        if not resolved_data_ref:
            raise ValueError(
                "Databricks table reference is missing "
                "from the identification response."
            )

    else:
        resolved_data_ref = None

    print(
        "[DATASET] Final data reference:",
        resolved_data_ref
    )

    return {
        "dataset_id": dataset["dataset_id"],
        "dataset_name": dataset["dataset_name"],
        "dataset_identification_status": "IDENTIFIED",
        "is_new_dataset": is_new_dataset,

        "standardized_data": preparation["data"],

        "data_ref": resolved_data_ref,

        "normalization_result": preparation[
            "normalization_result"
        ],

        "profile_result": preparation["profile_result"],

        "standardized_schema": preparation["schema"],

        "has_approved_baseline": baseline_result[
            "has_approved_baseline"
        ],

        "baseline_snapshot": baseline_result[
            "baseline_snapshot"
        ],

        "baseline_schema": baseline_result[
            "baseline_schema"
        ],

        "baseline_message": baseline_result[
            "baseline_message"
        ],

        "dataset_candidates": [],
        "approval_required": False,
        "approval_type": None,
        "approval_status": "NOT_REQUIRED",
        "approval_message": "",
        "approval_requests": [],

        "current_agent": "DATASET_AGENT",
        "next_agent": "SCHEMA_MAPPING_AGENT",
        "workflow_status": "IN_PROGRESS",

        "errors": state.get("errors", [])
    }


# ============================================================
# 14. MAIN DATASET IDENTIFICATION AGENT
# ============================================================

def dataset_agent(state: WorkflowState) -> dict:

    print("\n========================================")
    print("DATASET IDENTIFICATION AGENT STARTED")
    print("========================================")

    try:

        # ----------------------------------------------------
        # A. INPUT DEBUGGING
        # ----------------------------------------------------

        source_type = state.get("source_type")
        source_name = state.get("source_name")

        incoming_dataset_id = state.get("dataset_id")

        print("[DATASET DEBUG] Incoming state:")
        print("  Dataset ID:", incoming_dataset_id)
        print("  Dataset name:", state.get("dataset_name"))
        print("  Source type:", source_type)
        print("  Source name:", source_name)
        print("  Table name:", state.get("table_name"))
        print("  Data reference:", state.get("data_ref"))
        print("  Full table name:", state.get("full_table_name"))
        print("  Catalog:", state.get("catalog"))
        print("  Schema name:", state.get("schema_name"))
        print("  Ingestion status:", state.get("ingestion_status"))
        print(
            "  Incoming schema columns:",
            len(state.get("incoming_schema") or [])
        )

        if not source_name:
            raise ValueError("Source name is missing.")

        if source_type not in [
            "FILE_UPLOAD",
            "DATABRICKS_TABLE"
        ]:
            raise ValueError(
                f"Unsupported source type: {source_type}"
            )

        # ----------------------------------------------------
        # B. PREPARE INCOMING DATASET
        # ----------------------------------------------------

        print("[DATASET] Preparing incoming dataset...")

        preparation = prepare_incoming_dataset(state)

        standardized_data = preparation["data"]
        normalization_result = preparation["normalization_result"]
        profile_result = preparation["profile_result"]
        incoming_schema = preparation["schema"]

        resolved_data_ref = (
            preparation.get("data_ref")
            or state.get("data_ref")
        )

        print("[DATASET] Dataset preparation completed.")

        print(
            f"[DATASET] Incoming schema columns: "
            f"{len(incoming_schema)}"
        )

        if source_type == "DATABRICKS_TABLE":

            print(
                "[DATASET] Prepared Databricks reference:",
                resolved_data_ref
            )

        # ----------------------------------------------------
        # C. READ APPROVAL INFORMATION
        # ----------------------------------------------------

        approval_type = state.get("approval_type")

        approval_status = str(
            state.get("approval_status") or ""
        ).upper()

        selected_option = state.get("selected_option")

        # ----------------------------------------------------
        # D. CHECK EXACT SOURCE REGISTRATION
        # ----------------------------------------------------

        print("[DATASET] Checking exact source registration...")

        identification = identify_dataset_by_source(
            source_type=source_type,
            source_name=source_name
        )

        registered_dataset = identification.get("dataset")

        # ----------------------------------------------------
        # E. HANDLE APPROVED ASSIGNMENT
        # ----------------------------------------------------

        if (
            approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "APPROVED"
            and selected_option == "ASSIGN_TO_EXISTING_DATASET"
        ):

            target_id = state.get("assigned_dataset_id")

            if not target_id:
                raise ValueError(
                    "Assignment approved but no dataset was chosen."
                )

            target = identify_dataset_by_selection(target_id)

            assigned_source_type = (
                "DATABRICKS_TABLE"
                if state.get("staged_table_name")
                else source_type
            )

            assigned_source_name = (
                state.get("staged_table_name")
                or source_name
            )

            assign_source_to_dataset(
                dataset_id=target_id,
                source_type=assigned_source_type,
                source_name=assigned_source_name,
                assigned_by=state.get("approved_by"),
                similarity_score=state.get("selected_similarity")
            )

            print(
                "[DATASET] Source assigned to existing dataset."
            )

            return build_identification_response(
                dataset=target,
                preparation=preparation,
                state=state,
                is_new_dataset=False
            )

        # ----------------------------------------------------
        # F. VALIDATE DATASET ID FROM INGESTION
        # ----------------------------------------------------

        incoming_dataset = None

        if incoming_dataset_id:

            print(
                f"[DATASET] Validating incoming ID: "
                f"{incoming_dataset_id}"
            )

            try:

                incoming_dataset = get_dataset(
                    incoming_dataset_id
                )

            except Exception as lookup_error:

                print(
                    "[DATASET WARNING] Could not resolve incoming "
                    f"dataset ID: {type(lookup_error).__name__}: "
                    f"{lookup_error}"
                )

                incoming_dataset = None

            if incoming_dataset is None:

                print(
                    "[DATASET WARNING] Incoming dataset ID is not "
                    "present in the registry."
                )

                print(
                    "[DATASET WARNING] Treating it as an unregistered "
                    "or stale ID. Continuing identification."
                )

                incoming_dataset_id = None

            else:

                print(
                    "[DATASET] Incoming dataset exists in registry: "
                    f"{incoming_dataset.get('dataset_name')}"
                )

                if registered_dataset:

                    registered_dataset_id = (
                        registered_dataset["dataset_id"]
                    )

                    if (
                        incoming_dataset_id
                        != registered_dataset_id
                    ):

                        raise ValueError(
                            "DATASET IDENTITY MISMATCH: "
                            f"Ingestion supplied {incoming_dataset_id}, "
                            f"but source registry identifies "
                            f"{registered_dataset_id}."
                        )

                    return build_identification_response(
                        dataset=registered_dataset,
                        preparation=preparation,
                        state=state,
                        is_new_dataset=False
                    )

                print(
                    "[DATASET WARNING] Dataset ID exists, but no "
                    "exact source registration was found."
                )

                if (
                    approval_type == "DATASET_IDENTIFICATION"
                    and approval_status == "APPROVED"
                ):

                    return build_identification_response(
                        dataset=incoming_dataset,
                        preparation=preparation,
                        state=state,
                        is_new_dataset=False
                    )

        # ----------------------------------------------------
        # G. HANDLE NEW DATASET REGISTRATION APPROVAL
        # ----------------------------------------------------

        is_new_dataset = state.get("is_new_dataset", False)

        if (
            approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "APPROVED"
            and (
                selected_option == "REGISTER_NEW_DATASET"
                or is_new_dataset is True
            )
        ):

            existing = identify_dataset_by_source(
                source_type=source_type,
                source_name=source_name
            )

            if existing["status"] == "IDENTIFIED":

                return build_identification_response(
                    dataset=existing["dataset"],
                    preparation=preparation,
                    state=state,
                    is_new_dataset=False
                )

            dataset = register_new_dataset_after_approval(
                dataset_name=state.get("dataset_name"),
                source_type=source_type,
                source_name=source_name,
                description=state.get("dataset_description")
            )

            print(
                "[DATASET] New dataset registered successfully: "
                f"{dataset.get('dataset_id')}"
            )

            return build_identification_response(
                dataset=dataset,
                preparation=preparation,
                state=state,
                is_new_dataset=True
            )

        # ----------------------------------------------------
        # H. USE EXISTING REGISTERED SOURCE
        # ----------------------------------------------------

        if registered_dataset:

            print(
                "[DATASET] Exact registered source identified."
            )

            return build_identification_response(
                dataset=registered_dataset,
                preparation=preparation,
                state=state,
                is_new_dataset=False
            )

        # ----------------------------------------------------
        # I. HANDLE ANALYST DATASET SELECTION
        # ----------------------------------------------------

        selected_dataset_id = state.get(
            "assigned_dataset_id"
        )

        if (
            selected_dataset_id
            and approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "APPROVED"
        ):

            selected_dataset = identify_dataset_by_selection(
                selected_dataset_id
            )

            print(
                "[DATASET] Analyst approved existing dataset."
            )

            return build_identification_response(
                dataset=selected_dataset,
                preparation=preparation,
                state=state,
                is_new_dataset=False
            )

        # ----------------------------------------------------
        # J. HANDLE REJECTED APPROVAL
        # ----------------------------------------------------

        if (
            approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "REJECTED"
        ):

            return {
                "dataset_id": None,
                "dataset_name": None,
                "dataset_identification_status": "REJECTED",
                "approval_required": False,
                "approval_type": "DATASET_IDENTIFICATION",
                "approval_status": "REJECTED",
                "approval_message": (
                    "Analyst rejected dataset identification."
                ),
                "current_agent": "DATASET_AGENT",
                "next_agent": "",
                "workflow_status": "FAILED",
                "errors": state.get("errors", [])
            }

        # ----------------------------------------------------
        # K. FIND SIMILAR REGISTERED DATASETS
        # ----------------------------------------------------

        search_error = None

        try:

            preview_records = state.get(
                "preview_records", []
            )

            candidates, schema_matches = (
                get_scored_dataset_candidates(
                    incoming_schema=incoming_schema,
                    preview_records=preview_records
                )
            )

        except Exception as search_failure:

            search_error = (
                f"{type(search_failure).__name__}: "
                f"{str(search_failure)}"
            )

            candidates = []
            schema_matches = []

            print(
                "[DATASET] Candidate search unavailable: "
                f"{search_error}"
            )

            traceback.print_exc()

        print(
            f"[DATASET] {len(candidates)} candidate dataset(s) "
            f"found at or above "
            f"{SCHEMA_SIMILARITY_THRESHOLD:.0%} similarity."
        )

        # ----------------------------------------------------
        # L. REQUEST ANALYST CONFIRMATION
        # ----------------------------------------------------

        print(
            "[DATASET] Requesting analyst confirmation."
        )

        review_result = request_dataset_confirmation(
            source_type=source_type,
            source_name=source_name,
            candidates=candidates
        )

        return {
            **review_result,

            "schema_candidates": schema_matches,
            "candidate_search_error": search_error,
            "similarity_threshold": SCHEMA_SIMILARITY_THRESHOLD,

            "standardized_data": standardized_data,
            "data_ref": resolved_data_ref,
            "normalization_result": normalization_result,
            "profile_result": profile_result,
            "standardized_schema": incoming_schema,

            "errors": state.get("errors", [])
        }

    except Exception as error:

        errors = list(state.get("errors", []))

        error_message = (
            f"Dataset Agent Error: "
            f"{type(error).__name__}: {str(error)}"
        )

        errors.append(error_message)

        print("\n========================================")
        print("[DATASET ERROR]")
        print("========================================")

        print("Error type:", type(error).__name__)
        print("Error message:", str(error))
        print("Dataset ID:", state.get("dataset_id"))
        print("Source type:", state.get("source_type"))
        print("Source name:", state.get("source_name"))
        print("Data reference:", state.get("data_ref"))

        print("\nFull traceback:")
        traceback.print_exc()

        print("========================================\n")

        return {
            "dataset_id": None,
            "dataset_name": None,
            "dataset_identification_status": "FAILED",
            "dataset_candidates": [],
            "is_new_dataset": None,

            "approval_required": False,
            "current_agent": "DATASET_AGENT",
            "next_agent": "",
            "workflow_status": "FAILED",

            "errors": errors
        }
