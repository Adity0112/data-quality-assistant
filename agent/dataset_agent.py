
from typing import Any

import pandas as pd

from pipeline.dataset_registry import (
    register_dataset,
    get_dataset,
    get_dataset_by_source,
    get_all_datasets
)

from pipeline.data_standardizer import (
    standardize_dataset
)

from pipeline.data_profiler import (
    profile_dataset
)

from agent.state import (
    WorkflowState,
    DatasetCandidate,
    ApprovalRequest
)


# ============================================================
# 1. PREPARE DATASET INFORMATION
# ============================================================

def prepare_dataset_information(df, source_name):
    """
    Standardize and profile the incoming dataset.

    Original column names and data are preserved.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError(
            "Incoming data must be a Pandas DataFrame."
        )

    if df.empty:
        raise ValueError(
            "Incoming dataset contains no rows."
        )

    # Standardize dataset
    standardization_result = standardize_dataset(
        df=df,
        file_name=source_name
    )

    standardized_df = standardization_result["data"]

    # Generate dataset profile
    profile_result = profile_dataset(
        standardized_df,
        file_name=source_name
    )

    return {
        "data": standardized_df,
        "normalization_result": standardization_result["metadata"],
        "profile_result": profile_result
    }


# ============================================================
# 2. GET REGISTERED DATASET CANDIDATES
# ============================================================

def get_dataset_candidates():
    """
    Retrieve all registered logical datasets.

    These are presented to the analyst when an incoming
    source cannot be matched automatically.
    """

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
# 3. IDENTIFY DATASET USING EXACT SOURCE
# ============================================================

def identify_dataset_by_source(
    source_type,
    source_name
):
    """
    Identify a dataset using its exact registered source.

    This is a safe match because it uses the existing
    registry's source identification mechanism.
    """

    dataset = get_dataset_by_source(
        source_type=source_type,
        source_name=source_name
    )

    if dataset:
        return {
            "status": "IDENTIFIED",
            "dataset": dataset,
            "reason": "Exact registered source match."
        }

    return {
        "status": "NOT_FOUND",
        "dataset": None,
        "reason": "Source is not registered."
    }


# ============================================================
# 4. IDENTIFY DATASET USING ANALYST SELECTION
# ============================================================

def identify_dataset_by_selection(dataset_id):
    """
    Validate an existing dataset selected by the analyst.
    """

    if not dataset_id:
        return None

    dataset = get_dataset(dataset_id)

    if dataset is None:
        raise ValueError(
            f"Selected dataset ID does not exist: {dataset_id}"
        )

    return dataset


# ============================================================
# 5. REGISTER NEW DATASET AFTER APPROVAL
# ============================================================

def register_new_dataset_after_approval(
    dataset_name,
    source_type,
    source_name,
    description=None
):
    """
    Register a new logical dataset only after
    explicit analyst approval.
    """

    if not dataset_name:
        raise ValueError(
            "Dataset name is required for registration."
        )

    result = register_dataset(
        dataset_name=dataset_name,
        source_type=source_type,
        source_name=source_name,
        description=description
    )

    if result["status"] not in [
        "SUCCESS",
        "ALREADY_REGISTERED"
    ]:
        raise RuntimeError(
            "Dataset registration failed."
        )

    return result["dataset"]


# ============================================================
# 6. REQUEST ANALYST CONFIRMATION
# ============================================================

def request_dataset_confirmation(
    source_type,
    source_name,
    candidates
):
    """
    Ask the analyst to identify the logical dataset
    or approve creation of a new dataset.
    """

    options = [
        (
            f"{candidate.dataset_name} "
            f"({candidate.dataset_id})"
        )
        for candidate in candidates
    ]

    options.append(
        "REGISTER_NEW_DATASET"
    )

    approval_request = ApprovalRequest(
        required=True,
        approval_type="DATASET_IDENTIFICATION",
        message=(
            f"The incoming source '{source_name}' "
            "could not be matched to an existing dataset. "
            "Please select an existing dataset or approve "
            "registration as a new dataset."
        ),
        options=options,
        status="PENDING"
    )

    return {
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
# 7. MAIN DATASET IDENTIFICATION AGENT
# ============================================================

def dataset_agent(state: WorkflowState) -> dict:
    """
    Main Dataset Identification Agent.

    Responsibilities:

    1. Read incoming data from workflow state.
    2. Standardize and profile the dataset.
    3. Identify exact registered sources.
    4. Validate analyst selections.
    5. Register new datasets only after approval.
    6. Request analyst confirmation when identification
       is ambiguous.

    """

    try:

        # ----------------------------------------------------
        # A. GET INPUT INFORMATION
        # ----------------------------------------------------

        df = state.get("incoming_data")

        source_type = state.get("source_type")

        source_name = state.get("source_name")

        if not isinstance(df, pd.DataFrame):
            raise ValueError(
                "Incoming DataFrame is missing. "
                "Run the Ingestion Agent first."
            )

        if not source_name:
            raise ValueError(
                "Source name is missing."
            )

        if source_type not in [
            "FILE_UPLOAD",
            "DATABRICKS_TABLE"
        ]:
            raise ValueError(
                f"Unsupported source type: {source_type}"
            )

        # ----------------------------------------------------
        # B. STANDARDIZE AND PROFILE
        # ----------------------------------------------------

        preparation = prepare_dataset_information(
            df=df,
            source_name=source_name
        )

        standardized_df = preparation["data"]

        normalization_result = (
            preparation["normalization_result"]
        )

        profile_result = preparation["profile_result"]

        # ----------------------------------------------------
        # C. CHECK EXPLICIT ANALYST SELECTION
        # ----------------------------------------------------

        selected_dataset_id = state.get("dataset_id")

        if selected_dataset_id:

            selected_dataset = identify_dataset_by_selection(
                selected_dataset_id
            )

            return {
                "dataset_id": selected_dataset["dataset_id"],
                "dataset_name": selected_dataset["dataset_name"],

                "dataset_identification_status": "IDENTIFIED",

                "is_new_dataset": False,

                "standardized_data": standardized_df,

                "normalization_result": normalization_result,

                "profile_result": profile_result,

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

        # ----------------------------------------------------
        # D. CHECK EXACT REGISTERED SOURCE
        # ----------------------------------------------------

        identification = identify_dataset_by_source(
            source_type=source_type,
            source_name=source_name
        )

        if identification["status"] == "IDENTIFIED":

            dataset = identification["dataset"]

            return {
                "dataset_id": dataset["dataset_id"],

                "dataset_name": dataset["dataset_name"],

                "dataset_identification_status": "IDENTIFIED",

                "is_new_dataset": False,

                "standardized_data": standardized_df,

                "normalization_result": normalization_result,

                "profile_result": profile_result,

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

        # ----------------------------------------------------
        # E. CHECK NEW DATASET APPROVAL
        # ----------------------------------------------------

        approval_type = state.get("approval_type")

        approval_status = state.get("approval_status")

        is_new_dataset = state.get("is_new_dataset", False)

        if (
            approval_type == "NEW_DATASET_REGISTRATION"
            and approval_status == "APPROVED"
            and is_new_dataset is True
        ):

            dataset_name = state.get("dataset_name")

            description = state.get("dataset_description")

            dataset = register_new_dataset_after_approval(
                dataset_name=dataset_name,
                source_type=source_type,
                source_name=source_name,
                description=description
            )

            return {
                "dataset_id": dataset["dataset_id"],

                "dataset_name": dataset["dataset_name"],

                "dataset_identification_status": "IDENTIFIED",

                "is_new_dataset": True,

                "standardized_data": standardized_df,

                "normalization_result": normalization_result,

                "profile_result": profile_result,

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

        # ----------------------------------------------------
        # F. REQUEST ANALYST CONFIRMATION
        # ----------------------------------------------------

        candidates = get_dataset_candidates()

        review_result = request_dataset_confirmation(
            source_type=source_type,
            source_name=source_name,
            candidates=candidates
        )

        return {
            **review_result,

            "standardized_data": standardized_df,

            "normalization_result": normalization_result,

            "profile_result": profile_result,

            "errors": state.get("errors", [])
        }

    except Exception as error:

        errors = list(state.get("errors", []))

        errors.append(
            f"Dataset Agent Error: {str(error)}"
        )

        return {
            "dataset_identification_status": "FAILED",

            "approval_required": False,

            "current_agent": "DATASET_AGENT",

            "next_agent": "",

            "workflow_status": "FAILED",

            "errors": errors
        }
