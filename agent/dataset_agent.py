
from typing import Any

import pandas as pd

from pipeline.dataset_registry import (
    register_dataset,
    get_dataset,
    get_dataset_by_source,
    get_all_datasets
)

from pipeline.data_standardizer import standardize_dataset
from pipeline.data_profiler import profile_dataset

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

    standardization_result = standardize_dataset(
        df=df,
        file_name=source_name
    )

    standardized_df = standardization_result["data"]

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

def identify_dataset_by_source(source_type, source_name):
    """
    Identify a dataset using its exact registered source.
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

    options.append("REGISTER_NEW_DATASET")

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

    1. Read incoming data.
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

        normalization_result = preparation[
            "normalization_result"
        ]

        profile_result = preparation["profile_result"]

        # ----------------------------------------------------
        # C. READ APPROVAL INFORMATION
        # ----------------------------------------------------

        approval_type = state.get("approval_type")

        approval_status = state.get("approval_status")

        selected_option = state.get("selected_option")

        # ----------------------------------------------------
        # D. CHECK NEW DATASET REGISTRATION APPROVAL
        # ----------------------------------------------------

        is_new_dataset = state.get(
            "is_new_dataset",
            False
        )

        if (
            approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "APPROVED"
            and (
                selected_option == "REGISTER_NEW_DATASET"
                or is_new_dataset is True
            )
        ):

            dataset_name = state.get("dataset_name")

            description = state.get("dataset_description")

            # Check again before registering.
            # This prevents unnecessary duplicate registration
            # if the same source was registered in the meantime.

            existing = identify_dataset_by_source(
                source_type=source_type,
                source_name=source_name
            )

            if existing["status"] == "IDENTIFIED":

                dataset = existing["dataset"]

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
        # E. CHECK EXISTING DATASET SELECTION
        # ----------------------------------------------------

        selected_dataset_id = state.get("dataset_id")

        if selected_dataset_id:

            # A selection made during a pending approval
            # must not be accepted without approval.

            if (
                approval_type == "DATASET_IDENTIFICATION"
                and approval_status != "APPROVED"
            ):
                raise ValueError(
                    "Dataset selection requires analyst approval."
                )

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
        # F. CHECK EXACT REGISTERED SOURCE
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
        # G. HANDLE PENDING OR REJECTED APPROVAL
        # ----------------------------------------------------

        if (
            approval_type == "DATASET_IDENTIFICATION"
            and approval_status == "REJECTED"
        ):

            return {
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
        # H. REQUEST ANALYST CONFIRMATION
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
