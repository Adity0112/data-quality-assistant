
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
# 1. PREPARE FILE DATASET INFORMATION
# ============================================================

def prepare_file_dataset_information(df, source_name):
    """
    Standardize and profile a locally uploaded file.

    This function is used only for FILE_UPLOAD.
    """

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

    return {
        "data": standardized_df,
        "schema": [],
        "normalization_result": standardization_result["metadata"],
        "profile_result": profile_result
    }


# ============================================================
# 2. PREPARE DATABRICKS DATASET INFORMATION
# ============================================================

def prepare_databricks_dataset_information(state):
    """
    Prepare dataset information using Databricks metadata.

    Does NOT download the complete table.
    Does NOT use Pandas standardization.

    Actual transformations and profiling must be performed
    using Databricks SQL in downstream agents.
    """

    data_ref = state.get("data_ref")

    incoming_schema = state.get("incoming_schema", [])

    profile_result = state.get("profile_result", {})

    total_rows = state.get("total_rows", 0)

    total_columns = state.get("total_columns", 0)

    if not data_ref:
        raise ValueError(
            "Databricks data reference is missing."
        )

    if not incoming_schema:
        raise ValueError(
            "Databricks table schema is missing."
        )

    normalization_result = {
        "status": "DEFERRED_TO_SQL",
        "message": (
            "Databricks dataset is retained in Databricks. "
            "Standardization will be handled by the "
            "Schema Mapping Agent using SQL."
        ),
        "execution_location": "DATABRICKS"
    }

    if not profile_result:

        profile_result = {
            "table_name": data_ref,
            "total_rows": total_rows,
            "total_columns": total_columns,
            "columns": incoming_schema,
            "sample_records": state.get(
                "preview_records", []
            )
        }

    return {
        "data": None,
        "schema": incoming_schema,
        "normalization_result": normalization_result,
        "profile_result": profile_result
    }


# ============================================================
# 3. GET REGISTERED DATASET CANDIDATES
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
# 4. IDENTIFY DATASET USING EXACT SOURCE
# ============================================================

def identify_dataset_by_source(source_type, source_name):
    """
    Identify a dataset using its normalized registered source.

    Databricks source normalization is handled by
    pipeline.dataset_registry.
    """

    dataset = get_dataset_by_source(
        source_type=source_type,
        source_name=source_name
    )

    if dataset:

        return {
            "status": "IDENTIFIED",
            "dataset": dataset,
            "reason": "Registered source match."
        }

    return {
        "status": "NOT_FOUND",
        "dataset": None,
        "reason": "Source is not registered."
    }


# ============================================================
# 5. IDENTIFY DATASET USING ANALYST SELECTION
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
# 6. REGISTER NEW DATASET AFTER APPROVAL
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
# 7. REQUEST ANALYST CONFIRMATION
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
# 8. PREPARE INPUT BASED ON SOURCE TYPE
# ============================================================

def prepare_incoming_dataset(state):
    """
    Select the correct processing method.

    FILE_UPLOAD:
        Pandas standardization and profiling.

    DATABRICKS_TABLE:
        Metadata-only processing.
    """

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

    elif source_type == "DATABRICKS_TABLE":

        return prepare_databricks_dataset_information(
            state
        )

    else:

        raise ValueError(
            f"Unsupported source type: {source_type}"
        )


# ============================================================
# 9. BUILD SUCCESSFUL IDENTIFICATION RESPONSE
# ============================================================

def build_identification_response(
    dataset,
    preparation,
    state,
    is_new_dataset=False
):
    """
    Create a consistent state update after dataset
    identification succeeds.
    """

    source_type = state.get("source_type")

    is_databricks = (
        source_type == "DATABRICKS_TABLE"
    )

    return {

        # Always use the verified registry dataset ID.
        "dataset_id": dataset["dataset_id"],

        "dataset_name": dataset["dataset_name"],

        "dataset_identification_status": "IDENTIFIED",

        "is_new_dataset": is_new_dataset,

        "standardized_data": preparation["data"],

        "data_ref": (
            state.get("data_ref")
            if is_databricks
            else None
        ),

        "normalization_result": preparation[
            "normalization_result"
        ],

        "profile_result": preparation["profile_result"],

        "standardized_schema": preparation["schema"],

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
# 10. MAIN DATASET IDENTIFICATION AGENT
# ============================================================

def dataset_agent(state: WorkflowState) -> dict:
    """
    Main Dataset Identification Agent.

    Responsibilities:

    1. Prepare incoming dataset information.
    2. Support file and Databricks sources.
    3. Identify exact registered sources.
    4. Preserve the dataset ID from Ingestion Agent.
    5. Validate analyst dataset selections.
    6. Register new datasets only after approval.
    7. Request analyst confirmation when necessary.

    Databricks data is never downloaded into Pandas here.
    """

    print("\n========================================")
    print("DATASET IDENTIFICATION AGENT STARTED")
    print("========================================")

    try:

        # ----------------------------------------------------
        # A. GET INPUT INFORMATION
        # ----------------------------------------------------

        source_type = state.get("source_type")

        source_name = state.get("source_name")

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

        print(
            f"[DATASET] Source type: {source_type}"
        )

        print(
            f"[DATASET] Source: {source_name}"
        )

        incoming_dataset_id = state.get("dataset_id")

        if incoming_dataset_id:

            print(
                f"[DATASET] Received dataset ID: "
                f"{incoming_dataset_id}"
            )

        # ----------------------------------------------------
        # B. PREPARE DATASET INFORMATION
        # ----------------------------------------------------

        preparation = prepare_incoming_dataset(state)

        standardized_data = preparation["data"]

        normalization_result = preparation[
            "normalization_result"
        ]

        profile_result = preparation["profile_result"]

        print(
            "[DATASET] Dataset preparation completed."
        )

        if source_type == "DATABRICKS_TABLE":

            print(
                "[DATASET] Complete dataset remains in Databricks."
            )

        # ----------------------------------------------------
        # C. READ APPROVAL INFORMATION
        # ----------------------------------------------------

        approval_type = state.get("approval_type")

        approval_status = state.get("approval_status")

        selected_option = state.get("selected_option")

        # ----------------------------------------------------
        # D. CHECK SOURCE REGISTRATION FIRST
        # ----------------------------------------------------

        identification = identify_dataset_by_source(
            source_type=source_type,
            source_name=source_name
        )

        registered_dataset = identification.get("dataset")

        # ----------------------------------------------------
        # E. VALIDATE ID RECEIVED FROM INGESTION
        # ----------------------------------------------------

        if incoming_dataset_id:

            incoming_dataset = identify_dataset_by_selection(
                incoming_dataset_id
            )

            if registered_dataset:

                registered_dataset_id = (
                    registered_dataset["dataset_id"]
                )

                if incoming_dataset_id != registered_dataset_id:

                    raise ValueError(
                        "DATASET IDENTITY MISMATCH: "
                        f"Ingestion Agent supplied "
                        f"{incoming_dataset_id}, but the "
                        f"source registry identifies this "
                        f"source as {registered_dataset_id}. "
                        "Workflow stopped to prevent snapshots "
                        "from being associated with the wrong dataset."
                    )

                print(
                    "[DATASET] Ingestion dataset ID matches "
                    "the registered source."
                )

                return build_identification_response(
                    dataset=registered_dataset,
                    preparation=preparation,
                    state=state,
                    is_new_dataset=False
                )

            # An ID supplied by ingestion should correspond
            # to a registered source. Do not silently accept
            # an ID that cannot be matched to this source.
            if source_type == "DATABRICKS_TABLE":

                raise ValueError(
                    "The Ingestion Agent supplied dataset ID "
                    f"{incoming_dataset_id}, but no registered "
                    "source was found for '{source_name}'. "
                    "Please investigate the registry before "
                    "continuing."
                )

        # ----------------------------------------------------
        # F. CHECK NEW DATASET REGISTRATION APPROVAL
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

            # Recheck the source before registration.
            existing = identify_dataset_by_source(
                source_type=source_type,
                source_name=source_name
            )

            if existing["status"] == "IDENTIFIED":

                print(
                    "[DATASET] Source was already registered."
                )

                return build_identification_response(
                    dataset=existing["dataset"],
                    preparation=preparation,
                    state=state,
                    is_new_dataset=False
                )

            dataset_name = state.get("dataset_name")

            description = state.get("dataset_description")

            dataset = register_new_dataset_after_approval(

                dataset_name=dataset_name,

                source_type=source_type,

                source_name=source_name,

                description=description
            )

            print(
                "[DATASET] New dataset registered successfully."
            )

            return build_identification_response(
                dataset=dataset,
                preparation=preparation,
                state=state,
                is_new_dataset=True
            )

        # ----------------------------------------------------
        # G. USE EXISTING REGISTERED SOURCE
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
        # H. CHECK ANALYST SELECTION
        # ----------------------------------------------------

        selected_dataset_id = state.get("dataset_id")

        if selected_dataset_id:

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

            print(
                "[DATASET] Existing dataset selected by analyst."
            )

            return build_identification_response(
                dataset=selected_dataset,
                preparation=preparation,
                state=state,
                is_new_dataset=False
            )

        # ----------------------------------------------------
        # I. HANDLE REJECTED APPROVAL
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
        # J. REQUEST ANALYST CONFIRMATION
        # ----------------------------------------------------

        candidates = get_dataset_candidates()

        review_result = request_dataset_confirmation(
            source_type=source_type,
            source_name=source_name,
            candidates=candidates
        )

        print(
            "[DATASET] Analyst confirmation required."
        )

        return {

            **review_result,

            "standardized_data": standardized_data,

            "data_ref": state.get("data_ref"),

            "normalization_result": normalization_result,

            "profile_result": profile_result,

            "standardized_schema": preparation["schema"],

            "errors": state.get("errors", [])
        }

    except Exception as error:

        errors = list(state.get("errors", []))

        errors.append(
            f"Dataset Agent Error: {str(error)}"
        )

        print(
            f"\n[DATASET ERROR] {str(error)}"
        )

        return {

            "dataset_identification_status": "FAILED",

            "approval_required": False,

            "current_agent": "DATASET_AGENT",

            "next_agent": "",

            "workflow_status": "FAILED",

            "errors": errors
        }
