
from pipeline.column_mapper import map_columns

from pipeline.schema_validator import (
    validate_schema as validate_mapped_schema
)

from pipeline.mapping_approval import (
    approve_mapping,
    reject_mapping
)


# ============================================================
# 1. PREPARE INCOMING COLUMN METADATA
# ============================================================

def prepare_incoming_metadata(state):

    incoming_schema = state.get("incoming_schema", [])
    incoming_data = state.get("incoming_data")

    if incoming_schema:

        columns_metadata = []

        for column in incoming_schema:

            column_name = column.get(
                "original_name",
                column.get(
                    "column_name",
                    column.get("name")
                )
            )

            if column_name is None:
                raise ValueError(
                    "Incoming schema contains a column without a name"
                )

            columns_metadata.append({
                "original_name": str(column_name),
                "data_type": str(
                    column.get(
                        "data_type",
                        column.get("dtype", "unknown")
                    )
                ),
                "sample_values": column.get(
                    "sample_values",
                    []
                )
            })

        return {
            "columns_metadata": columns_metadata
        }

    if incoming_data is not None and hasattr(
        incoming_data,
        "columns"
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
        "Incoming schema or DataFrame is required"
    )


# ============================================================
# 2. APPLY ANALYST MAPPING DECISIONS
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
                "Analyst name is required for mapping decisions"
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
# 3. BUILD MAPPING REVIEW REQUEST
# ============================================================

def build_mapping_review_request(mapping_result):

    review_items = []

    for mapping in mapping_result.get(
        "mappings",
        []
    ):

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
# 4. PREPARE SCHEMA FOR STORAGE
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
# 5. PREPARE SCHEMA CHANGE SUMMARY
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
# 6. MAIN SCHEMA MAPPING AGENT
# ============================================================

def schema_mapping_agent(state):

    try:

        dataset_id = state.get("dataset_id")

        if not dataset_id:
            raise ValueError(
                "Dataset ID is required before schema mapping"
            )

        incoming_metadata = prepare_incoming_metadata(
            state
        )

        incoming_schema = prepare_standardized_schema(
            incoming_metadata
        )

        incoming_data = state.get("incoming_data")

        if incoming_data is None:
            incoming_data = state.get("standardized_data")

        approved_schema = state.get(
            "previous_approved_schema"
        )

        # ====================================================
        # CASE 1: FIRST SNAPSHOT
        # ====================================================

        if not approved_schema:

            initial_mapping_result = {
                "dataset_id": dataset_id,
                "status": "FIRST_SNAPSHOT",
                "mappings": [],
                "new_columns": [
                    item["column_name"]
                    for item in incoming_schema
                ],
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

                "standardized_data": incoming_data,
                "standardized_schema": incoming_schema,

                "schema_change_detected": False,

                "schema_change_summary": {
                    "new_columns": [
                        item["column_name"]
                        for item in incoming_schema
                    ],
                    "removed_columns": [],
                    "renamed_columns": [],
                    "type_changes": [],
                    "total_new_columns": len(incoming_schema),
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
                    "Initial schema is prepared. "
                    "Analyst approval is required before "
                    "it becomes the approved baseline."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # ====================================================
        # CASE 2: MAP EXISTING DATASET
        # ====================================================

        mapping_result = map_columns(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            dataset_id=dataset_id,
            use_saved_mappings=True
        )

        # ====================================================
        # CASE 3: APPLY ANALYST DECISIONS
        # ====================================================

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

            # Re-run mapping after saving analyst decisions.
            mapping_result = map_columns(
                incoming_metadata=incoming_metadata,
                approved_schema=approved_schema,
                dataset_id=dataset_id,
                use_saved_mappings=True
            )

        # ====================================================
        # CASE 4: VALIDATE SCHEMA
        # ====================================================

        schema_result = validate_mapped_schema(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            mapping_result=mapping_result
        )

        if schema_result.get("status") == "FAILED":

            return {
                "mapping_result": mapping_result,
                "normalization_result": schema_result,

                "standardized_data": incoming_data,
                "standardized_schema": incoming_schema,

                "schema_change_detected": True,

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

        # ====================================================
        # CASE 5: CHECK AMBIGUOUS MAPPINGS
        # ====================================================

        review_items = build_mapping_review_request(
            mapping_result
        )

        # ====================================================
        # CASE 6: PREPARE CHANGE SUMMARY
        # ====================================================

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

        # ====================================================
        # CASE 7: REQUEST ANALYST REVIEW
        # ====================================================

        if review_items:

            return {
                "mapping_result": mapping_result,
                "normalization_result": schema_result,

                "standardized_data": incoming_data,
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
                    "Schema changes were detected. "
                    "Ambiguous column mappings require analyst review. "
                    "No incoming data has been converted."
                ),

                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # ====================================================
        # CASE 8: SCHEMA ACCEPTED
        # ====================================================

        return {
            "mapping_result": mapping_result,
            "normalization_result": schema_result,

            "standardized_data": incoming_data,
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
                "Incoming schema accepted. "
                "Structural changes are recorded. "
                "Original data and data types are preserved."
            ),

            "workflow_status": "IN_PROGRESS",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "next_agent": "QUALITY_AGENT"
        }

    except Exception as error:

        return {
            "mapping_approval_status": "FAILED",
            "workflow_status": "FAILED",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "next_agent": None,
            "errors": [
                str(error)
            ]
        }
