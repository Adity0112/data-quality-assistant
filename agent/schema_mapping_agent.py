
from pipeline.column_mapper import map_columns

from pipeline.schema_validator import (
    validate_schema as validate_mapped_schema
)

from pipeline.mapping_approval import (
    approve_mapping,
    reject_mapping
)


# ============================================================
# 1. DETECT INPUT SOURCE
# ============================================================

def is_databricks_source(state):
    """
    Identify whether the incoming dataset is a Databricks table.

    Databricks datasets use data_ref.
    Full records are never downloaded into Pandas here.
    """

    source_type = str(
        state.get("source_type", "")
    ).upper()

    return (
        bool(state.get("data_ref"))
        or source_type in {
            "DATABRICKS",
            "DATABRICKS_TABLE"
        }
    )


# ============================================================
# 2. GET APPROVED BASELINE
# ============================================================

def get_approved_baseline(state):
    """
    Get the latest approved snapshot and its schema.

    New fields:
        baseline_snapshot
        baseline_schema
        has_approved_baseline

    Backward compatibility:
        previous_approved_schema
        previous_approved_snapshot_id
    """

    baseline_snapshot = (
        state.get("baseline_snapshot") or {}
    )

    baseline_schema = (
        state.get("baseline_schema")
        or state.get("previous_approved_schema")
        or []
    )

    baseline_snapshot_id = (
        baseline_snapshot.get("snapshot_id")
        or state.get("previous_approved_snapshot_id")
        or state.get("previous_snapshot_id")
    )

    has_approved_baseline = (
        state.get("has_approved_baseline") is True
        or bool(baseline_schema)
    )

    # An approved baseline must have an ID and a schema.
    if not baseline_snapshot_id or not baseline_schema:
        has_approved_baseline = False

    return {
        "has_approved_baseline": has_approved_baseline,
        "baseline_snapshot_id": baseline_snapshot_id,
        "baseline_snapshot": baseline_snapshot,
        "baseline_schema": baseline_schema
    }


# ============================================================
# 3. PREPARE INCOMING COLUMN METADATA
# ============================================================

def prepare_incoming_metadata(state):

    incoming_schema = state.get("incoming_schema") or []

    incoming_data = state.get("incoming_data")

    if incoming_data is None:
        incoming_data = state.get("standardized_data")

    preview_records = state.get("preview_records") or []

    # --------------------------------------------------------
    # CASE 1: SCHEMA METADATA EXISTS
    # --------------------------------------------------------

    if incoming_schema:

        columns_metadata = []

        for column in incoming_schema:

            if isinstance(column, str):

                column_name = column
                data_type = "unknown"
                sample_values = []

            elif isinstance(column, dict):

                column_name = column.get(
                    "original_name",
                    column.get(
                        "column_name",
                        column.get("name")
                    )
                )

                data_type = column.get(
                    "data_type",
                    column.get("dtype", "unknown")
                )

                sample_values = column.get(
                    "sample_values",
                    []
                ) or []

            else:

                raise TypeError(
                    "Incoming schema must contain strings or dictionaries."
                )

            if column_name is None:

                raise ValueError(
                    "Incoming schema contains a column without a name."
                )

            # Use the small preview to enrich missing samples.
            if not sample_values and preview_records:

                sample_values = [
                    record.get(str(column_name))
                    for record in preview_records
                    if (
                        isinstance(record, dict)
                        and record.get(str(column_name)) is not None
                    )
                ][:5]

            # For file uploads, use a small DataFrame sample.
            if (
                not sample_values
                and incoming_data is not None
                and hasattr(incoming_data, "columns")
                and column_name in incoming_data.columns
            ):

                sample_values = (
                    incoming_data[column_name]
                    .dropna()
                    .head(5)
                    .tolist()
                )

            columns_metadata.append({
                "original_name": str(column_name),
                "data_type": str(data_type),
                "sample_values": sample_values[:5]
            })

        return {
            "columns_metadata": columns_metadata
        }

    # --------------------------------------------------------
    # CASE 2: FILE UPLOAD WITH DATAFRAME
    # --------------------------------------------------------

    if (
        incoming_data is not None
        and hasattr(incoming_data, "columns")
    ):

        columns_metadata = []

        for column_name in incoming_data.columns:

            sample_values = (
                incoming_data[column_name]
                .dropna()
                .head(5)
                .tolist()
            )

            columns_metadata.append({
                "original_name": str(column_name),
                "data_type": str(
                    incoming_data[column_name].dtype
                ),
                "sample_values": sample_values
            })

        return {
            "columns_metadata": columns_metadata
        }

    raise ValueError(
        "Incoming schema or file DataFrame is required."
    )


# ============================================================
# 4. APPLY ANALYST MAPPING DECISIONS
# ============================================================

def apply_mapping_decisions(dataset_id, decisions):

    results = []

    for decision in decisions:

        incoming_column = decision.get(
            "incoming_column"
        )

        previous_column = decision.get(
            "previous_column"
        )

        action = str(
            decision.get("decision", "")
        ).upper()

        analyst = decision.get("analyst")

        if not analyst:

            raise ValueError(
                "Analyst name is required for mapping decisions."
            )

        if action == "APPROVED":

            result = approve_mapping(
                dataset_id=dataset_id,
                incoming_column=incoming_column,
                previous_column=previous_column,
                analyst=analyst,
                confidence=decision.get("confidence")
            )

        elif action == "REJECTED":

            result = reject_mapping(
                dataset_id=dataset_id,
                incoming_column=incoming_column,
                previous_column=previous_column,
                analyst=analyst,
                reason=decision.get(
                    "reason",
                    "Rejected by analyst"
                )
            )

        else:

            raise ValueError(
                f"Unsupported mapping decision: {action}"
            )

        results.append({
            "incoming_column": incoming_column,
            "previous_column": previous_column,
            "decision": action,
            "result": result
        })

    return results


# ============================================================
# 5. BUILD MAPPING REVIEW REQUEST
# ============================================================

def build_mapping_review_request(mapping_result):

    review_items = []

    for mapping in mapping_result.get("mappings", []):

        if mapping.get("status") == "REVIEW_REQUIRED":

            review_items.append({
                "incoming_column": mapping.get(
                    "incoming_column"
                ),

                "suggested_previous_column": mapping.get(
                    "previous_column"
                ),

                "confidence": mapping.get(
                    "confidence"
                ),

                "name_similarity": mapping.get(
                    "name_similarity"
                ),

                "type_compatibility": mapping.get(
                    "type_compatibility"
                ),

                "sample_similarity": mapping.get(
                    "sample_similarity"
                ),

                "decision_required": True
            })

    return review_items


# ============================================================
# 6. PREPARE SCHEMA FOR STORAGE
# ============================================================

def prepare_standardized_schema(incoming_metadata):

    standardized_schema = []

    for item in incoming_metadata["columns_metadata"]:

        standardized_schema.append({
            "column_name": item["original_name"],
            "data_type": item["data_type"],
            "sample_values": item.get(
                "sample_values",
                []
            )
        })

    return standardized_schema


# ============================================================
# 7. PREPARE DATA REFERENCES
# ============================================================

def prepare_data_outputs(state):

    """
    Keep Databricks data as a table reference.
    Never load the full Databricks table into Pandas.
    """

    if is_databricks_source(state):

        return {
            "standardized_data": None,
            "data_ref": state.get("data_ref"),
            "standardized_schema": None
        }

    incoming_data = state.get("incoming_data")

    if incoming_data is None:
        incoming_data = state.get("standardized_data")

    return {
        "standardized_data": incoming_data,
        "data_ref": state.get("data_ref"),
        "standardized_schema": None
    }


# ============================================================
# 8. PREPARE SCHEMA CHANGE SUMMARY
# ============================================================

def prepare_schema_change_summary(
    mapping_result,
    schema_result
):

    type_changes = schema_result.get(
        "type_changes",
        []
    )

    renamed_columns = schema_result.get(
        "renamed_columns",
        []
    )

    new_columns = schema_result.get(
        "added_columns",
        mapping_result.get("new_columns", [])
    )

    removed_columns = schema_result.get(
        "missing_columns",
        mapping_result.get(
            "missing_previous_columns",
            []
        )
    )

    return {
        "new_columns": new_columns,
        "removed_columns": removed_columns,
        "renamed_columns": renamed_columns,
        "type_changes": type_changes,

        "total_new_columns": len(new_columns),
        "total_removed_columns": len(removed_columns),
        "total_renamed_columns": len(renamed_columns),
        "total_type_changes": len(type_changes)
    }


# ============================================================
# 9. MAIN SCHEMA MAPPING AGENT
# ============================================================

def schema_mapping_agent(state):

    try:

        dataset_id = state.get("dataset_id")

        if not dataset_id:

            raise ValueError(
                "Dataset ID is required before schema mapping."
            )

        databricks_source = is_databricks_source(state)

        print("\n" + "=" * 65)
        print("             NEXUS AI - SCHEMA MAPPING")
        print("=" * 65)

        # ----------------------------------------------------
        # STEP 1: PREPARE INCOMING METADATA
        # ----------------------------------------------------

        incoming_metadata = prepare_incoming_metadata(state)

        incoming_schema = prepare_standardized_schema(
            incoming_metadata
        )

        data_outputs = prepare_data_outputs(state)

        # ----------------------------------------------------
        # STEP 2: GET APPROVED BASELINE
        # ----------------------------------------------------

        baseline = get_approved_baseline(state)

        approved_schema = baseline["baseline_schema"]

        baseline_snapshot_id = baseline[
            "baseline_snapshot_id"
        ]

        has_approved_baseline = baseline[
            "has_approved_baseline"
        ]

        print("\nDataset ID:", dataset_id)

        print(
            "Incoming columns:",
            len(incoming_schema)
        )

        if has_approved_baseline:

            print("\n[BASELINE] Approved baseline found.")

            print(
                "Baseline snapshot ID:",
                baseline_snapshot_id
            )

            print(
                "Approved schema columns:",
                len(approved_schema)
            )

        else:

            print("\n[BASELINE] No approved baseline available.")

        # ----------------------------------------------------
        # STEP 3: KEEP BASELINE FIELDS IN STATE
        # ----------------------------------------------------

        baseline_state = {
            "has_approved_baseline": has_approved_baseline,
            "baseline_snapshot": baseline["baseline_snapshot"],
            "baseline_schema": approved_schema,
            "previous_approved_schema": approved_schema,
            "previous_approved_snapshot_id": baseline_snapshot_id
        }

        # ====================================================
        # CASE 1: NO APPROVED BASELINE
        # ====================================================

        if not has_approved_baseline:

            initial_columns = [
                item["column_name"]
                for item in incoming_schema
            ]

            initial_mapping_result = {
                "dataset_id": dataset_id,
                "status": "FIRST_SNAPSHOT",
                "mappings": [],
                "new_columns": initial_columns,
                "missing_previous_columns": [],
                "type_changes": [],

                "total_incoming_columns": len(
                    incoming_schema
                ),

                "total_previous_columns": 0
            }

            return {
                "mapping_result": initial_mapping_result,

                "normalization_result": {
                    "status": "FIRST_SNAPSHOT",
                    "message": (
                        "No previous approved schema exists. "
                        "Incoming schema is prepared as the initial baseline."
                    )
                },

                **data_outputs,
                **baseline_state,

                "standardized_schema": incoming_schema,

                "schema_change_detected": False,

                "schema_change_summary": {
                    "new_columns": initial_columns,
                    "removed_columns": [],
                    "renamed_columns": [],
                    "type_changes": [],

                    "total_new_columns": len(initial_columns),
                    "total_removed_columns": 0,
                    "total_renamed_columns": 0,
                    "total_type_changes": 0
                },

                "new_dataset_schema": True,

                "mapping_approval_required": False,
                "mapping_approval_status": "NOT_REQUIRED",

                "approval_required": True,
                "approval_type": "INITIAL_SCHEMA_APPROVAL",
                "approval_status": "PENDING",

                "approval_message": (
                    "No approved baseline exists. "
                    "Analyst approval is required for the initial schema."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # ====================================================
        # CASE 2: EXISTING APPROVED DATASET
        # ====================================================

        print("\n[SCHEMA MAPPING] Comparing incoming schema with approved schema.")

        mapping_result = map_columns(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            dataset_id=dataset_id,
            use_saved_mappings=True
        )

        # ----------------------------------------------------
        # STEP 4: APPLY ANALYST DECISIONS
        # ----------------------------------------------------

        decisions = state.get(
            "mapping_approval_decisions",
            []
        )

        decision_results = []

        if decisions:

            decision_results = apply_mapping_decisions(
                dataset_id,
                decisions
            )

            mapping_result = map_columns(
                incoming_metadata=incoming_metadata,
                approved_schema=approved_schema,
                dataset_id=dataset_id,
                use_saved_mappings=True
            )

        # ----------------------------------------------------
        # STEP 5: VALIDATE SCHEMA
        # ----------------------------------------------------

        schema_result = validate_mapped_schema(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            mapping_result=mapping_result
        )

        if schema_result.get("status") == "FAILED":

            return {
                "mapping_result": mapping_result,
                "normalization_result": schema_result,

                **data_outputs,
                **baseline_state,

                "standardized_schema": incoming_schema,

                "schema_change_detected": True,

                "mapping_approval_required": False,
                "mapping_approval_status": "FAILED",

                "approval_required": False,
                "approval_type": None,
                "approval_status": "NOT_REQUIRED",

                "workflow_status": "FAILED",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": None,

                "errors": [
                    schema_result.get(
                        "message",
                        "Schema validation failed"
                    )
                ]
            }

        # ----------------------------------------------------
        # STEP 6: CHECK AMBIGUOUS MAPPINGS
        # ----------------------------------------------------

        review_items = build_mapping_review_request(
            mapping_result
        )

        # ----------------------------------------------------
        # STEP 7: PREPARE CHANGE SUMMARY
        # ----------------------------------------------------

        change_summary = prepare_schema_change_summary(
            mapping_result,
            schema_result
        )

        schema_changed = bool(
            change_summary["new_columns"]
            or change_summary["removed_columns"]
            or change_summary["renamed_columns"]
            or change_summary["type_changes"]
        )

        # ----------------------------------------------------
        # STEP 8: REQUEST ANALYST REVIEW
        # ----------------------------------------------------

        if review_items:

            return {
                "mapping_result": mapping_result,
                "normalization_result": schema_result,

                **data_outputs,
                **baseline_state,

                "standardized_schema": incoming_schema,

                "schema_change_detected": True,
                "schema_change_summary": change_summary,

                "new_columns": change_summary["new_columns"],
                "removed_columns": change_summary["removed_columns"],
                "renamed_columns": change_summary["renamed_columns"],
                "type_changes": change_summary["type_changes"],

                "mapping_approval_required": True,
                "mapping_approval_status": "PENDING",
                "mapping_review_items": review_items,
                "mapping_decision_results": decision_results,

                "approval_required": True,
                "approval_type": "COLUMN_MAPPING",
                "approval_status": "PENDING",

                "approval_message": (
                    "Ambiguous column mappings require analyst review. "
                    "No incoming data has been converted or modified."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # ----------------------------------------------------
        # STEP 9: SCHEMA ACCEPTED
        # ----------------------------------------------------

        print("\n[SCHEMA MAPPING] Mapping completed successfully.")

        print(
            "Baseline snapshot:",
            baseline_snapshot_id
        )

        print(
            "Schema changes detected:",
            schema_changed
        )

        return {
            "mapping_result": mapping_result,
            "normalization_result": schema_result,

            **data_outputs,
            **baseline_state,

            "standardized_schema": incoming_schema,

            "schema_change_detected": schema_changed,
            "schema_change_summary": change_summary,

            "new_columns": change_summary["new_columns"],
            "removed_columns": change_summary["removed_columns"],
            "renamed_columns": change_summary["renamed_columns"],
            "type_changes": change_summary["type_changes"],

            "mapping_approval_required": False,
            "mapping_approval_status": "COMPLETED",
            "mapping_review_items": [],
            "mapping_decision_results": decision_results,

            "approval_required": False,
            "approval_type": None,
            "approval_status": "NOT_REQUIRED",

            "approval_message": (
                "Incoming schema mapping completed. "
                "Structural changes are recorded. "
                "Original data and data types are preserved."
            ),

            "workflow_status": "IN_PROGRESS",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "next_agent": "QUALITY_AGENT"
        }

    except Exception as error:

        print("\n[SCHEMA MAPPING ERROR]", str(error))

        return {
            "mapping_approval_status": "FAILED",
            "workflow_status": "FAILED",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "next_agent": None,
            "errors": [
                str(error)
            ]
        }
