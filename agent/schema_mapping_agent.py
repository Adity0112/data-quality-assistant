
from pipeline.column_mapper import map_columns
from pipeline.schema_validator import (
    validate_schema as validate_mapped_schema
)

from pipeline.mapping_approval import (
    approve_mapping,
    reject_mapping
)


# ------------------------------------------------
# 1. PREPARE INCOMING COLUMN METADATA
# ------------------------------------------------

def prepare_incoming_metadata(state):
    """
    Convert the ingestion agent's schema into the
    metadata format expected by column_mapper.py.

    No data values are converted or modified.
    """

    incoming_schema = state.get("incoming_schema", [])
    incoming_data = state.get("incoming_data")

    if incoming_schema:

        columns_metadata = []

        for column in incoming_schema:

            column_name = column.get(
                "original_name",
                column.get("column_name", column.get("name"))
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

    # Fallback: build metadata directly from the DataFrame.
    if incoming_data is not None and hasattr(incoming_data, "columns"):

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


# ------------------------------------------------
# 2. APPLY ANALYST MAPPING DECISIONS
# ------------------------------------------------

def apply_mapping_decisions(dataset_id, decisions):
    """
    Save analyst approvals and rejections.

    Expected decision format:

    {
        "incoming_column": "customer",
        "previous_column": "customer_name",
        "decision": "APPROVED",
        "analyst": "Analyst Name",
        "confidence": 0.85
    }
    """

    results = []

    for decision in decisions:

        incoming_column = decision.get("incoming_column")
        previous_column = decision.get("previous_column")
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


# ------------------------------------------------
# 3. BUILD MAPPING REVIEW REQUEST
# ------------------------------------------------

def build_mapping_review_request(mapping_result):
    """
    Prepare ambiguous mapping suggestions for analyst review.
    """

    review_items = []

    for mapping in mapping_result.get("mappings", []):

        if mapping.get("status") == "REVIEW_REQUIRED":

            review_items.append({
                "incoming_column": mapping.get("incoming_column"),
                "suggested_previous_column": mapping.get(
                    "previous_column"
                ),
                "confidence": mapping.get("confidence"),
                "name_similarity": mapping.get("name_similarity"),
                "type_compatibility": mapping.get(
                    "type_compatibility"
                ),
                "sample_similarity": mapping.get(
                    "sample_similarity"
                ),
                "decision_required": True
            })

    return review_items


# ------------------------------------------------
# 4. MAIN SCHEMA MAPPING AGENT
# ------------------------------------------------

def schema_mapping_agent(state):
    """
    Schema Mapping Agent.

    Workflow:
        1. Read incoming schema.
        2. Read previous approved schema.
        3. Generate column mappings.
        4. Apply analyst decisions if provided.
        5. Validate schema.
        6. Wait for analyst when mappings are ambiguous.

    This agent does not automatically convert data.
    """

    try:

        dataset_id = state.get("dataset_id")

        if not dataset_id:
            raise ValueError(
                "Dataset ID is required before schema mapping"
            )

        # The supervisor must load this schema from the
        # latest approved snapshot for the same dataset.
        approved_schema = state.get(
            "previous_approved_schema"
        )

        if not approved_schema:

            return {
                "mapping_approval_required": True,
                "mapping_approval_status": "PENDING",
                "approval_required": True,
                "approval_type": "FIRST_SNAPSHOT_BASELINE",
                "approval_status": "PENDING",
                "approval_message": (
                    "No previous approved schema was supplied. "
                    "An analyst must approve the initial schema "
                    "before version comparison can proceed."
                ),
                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        incoming_metadata = prepare_incoming_metadata(state)

        # STEP 1: Generate mappings against approved schema.
        mapping_result = map_columns(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            dataset_id=dataset_id,
            use_saved_mappings=True
        )

        # STEP 2: Apply any decisions submitted by the analyst.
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

            # Re-run mapper so newly approved mappings
            # are loaded from the approval registry.
            mapping_result = map_columns(
                incoming_metadata=incoming_metadata,
                approved_schema=approved_schema,
                dataset_id=dataset_id,
                use_saved_mappings=True
            )

            # Keep rejected suggestions out of the review list.
            rejected_pairs = {
                (
                    item["incoming_column"],
                    item["previous_column"]
                )
                for item in decisions
                if str(item.get("decision", "")).upper() == "REJECTED"
            }

            for mapping in mapping_result.get("mappings", []):

                pair = (
                    mapping.get("incoming_column"),
                    mapping.get("previous_column")
                )

                if pair in rejected_pairs:
                    mapping["status"] = "REJECTED"

        # STEP 3: Validate schema using confirmed mappings.
        schema_result = validate_mapped_schema(
            incoming_metadata=incoming_metadata,
            approved_schema=approved_schema,
            mapping_result=mapping_result
        )

        # STEP 4: Identify remaining analyst reviews.
        review_items = build_mapping_review_request(
            mapping_result
        )

        # Preserve original incoming data.
        incoming_data = state.get("incoming_data")

        # Build standardized schema metadata without
        # renaming or converting the original DataFrame.
        standardized_schema = []

        for item in incoming_metadata["columns_metadata"]:

            standardized_schema.append({
                "column_name": item["original_name"],
                "data_type": item["data_type"],
                "sample_values": item["sample_values"]
            })

        # STEP 5: Pause if ambiguous mappings remain.
        if review_items:

            return {
                "mapping_result": mapping_result,
                "normalization_result": schema_result,
                "standardized_data": incoming_data,
                "standardized_schema": standardized_schema,
                "mapping_approval_required": True,
                "mapping_approval_status": "PENDING",
                "mapping_review_items": review_items,
                "mapping_decision_results": decision_results,
                "approval_required": True,
                "approval_type": "COLUMN_MAPPING",
                "approval_status": "PENDING",
                "approval_message": (
                    "Some columns have ambiguous matches. "
                    "Please approve or reject the suggested mappings."
                ),
                "workflow_status": "WAITING_FOR_APPROVAL",
                "current_agent": "SCHEMA_MAPPING_AGENT",
                "next_agent": "HUMAN_REVIEW"
            }

        # STEP 6: Mapping is complete.
        return {
            "mapping_result": mapping_result,
            "normalization_result": schema_result,
            "standardized_data": incoming_data,
            "standardized_schema": standardized_schema,
            "mapping_approval_required": False,
            "mapping_approval_status": "COMPLETED",
            "mapping_review_items": [],
            "mapping_decision_results": decision_results,
            "approval_required": False,
            "approval_type": None,
            "approval_status": "NOT_REQUIRED",
            "approval_message": "",
            "workflow_status": "IN_PROGRESS",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "next_agent": "QUALITY_AGENT"
        }

    except Exception as error:

        return {
            "mapping_approval_required": False,
            "mapping_approval_status": "FAILED",
            "workflow_status": "FAILED",
            "current_agent": "SCHEMA_MAPPING_AGENT",
            "errors": [
                str(error)
            ]
        }
