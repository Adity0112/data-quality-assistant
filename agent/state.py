
from typing import Any, Annotated, Literal, Optional, TypedDict

from pydantic import BaseModel, Field
from langchain_core.messages import AnyMessage
from langgraph.graph.message import add_messages


# ============================================================
# 1. DATASET IDENTIFICATION MODEL
# ============================================================

class DatasetCandidate(BaseModel):

    dataset_id: str
    dataset_name: str
    source_type: str
    source_name: str

    confidence: float = 0.0
    reason: str = ""


# ============================================================
# 2. SCHEMA MODEL
# ============================================================

class SchemaColumn(BaseModel):

    column_name: str

    data_type: str = "unknown"

    nullable: Optional[bool] = None

    sample_values: list[Any] = Field(
        default_factory=list
    )


# ============================================================
# 3. QUALITY FINDING MODEL
# ============================================================

class AgentFinding(BaseModel):

    check_name: str

    status: Literal[
        "PASSED",
        "FAILED",
        "WARNING",
        "REVIEW_REQUIRED"
    ]

    message: str = ""

    details: dict[str, Any] = Field(
        default_factory=dict
    )


# ============================================================
# 4. HUMAN APPROVAL MODEL
# ============================================================

class ApprovalRequest(BaseModel):

    required: bool = False

    approval_type: Optional[str] = None

    reason_code: Optional[str] = None

    message: str = ""

    options: list[Any] = Field(
        default_factory=list
    )

    selected_option: Optional[Any] = None

    candidate_columns: list[str] = Field(
        default_factory=list
    )

    recommended_key: list[str] = Field(
        default_factory=list
    )

    approved_key: list[str] = Field(
        default_factory=list
    )

    analyst_approval_required: bool = False

    llm_recommendation_required: bool = False

    details: dict[str, Any] = Field(
        default_factory=dict
    )

    status: Literal[
        "PENDING",
        "APPROVED",
        "REJECTED",
        "NOT_REQUIRED"
    ] = "NOT_REQUIRED"


# ============================================================
# 5. MAIN LANGGRAPH WORKFLOW STATE
# ============================================================

class WorkflowState(TypedDict, total=False):

    # --------------------------------------------------------
    # MESSAGES
    # --------------------------------------------------------

    messages: Annotated[
        list[AnyMessage],
        add_messages
    ]


    # --------------------------------------------------------
    # INGESTION
    # --------------------------------------------------------

    source_type: Literal[
        "FILE_UPLOAD",
        "DATABRICKS_TABLE"
    ]

    source_name: str

    file_path: Optional[str]

    assigned_dataset_id: Optional[str]

    schema_candidates: list[dict[str, Any]]

    candidate_search_error: Optional[str]

    similarity_threshold: float

    staged_table_name: Optional[str]

    selected_option: Optional[str]

    selected_similarity: Optional[float]

    catalog: Optional[str]

    schema_name: Optional[str]

    table_name: Optional[str]

    data_ref: Optional[str]

    full_table_name: Optional[str]

    incoming_data: Any

    incoming_schema: list[dict[str, Any]]

    total_rows: int

    total_columns: int

    ingestion_status: str

    file_format: Optional[str]


    # --------------------------------------------------------
    # DATASET IDENTIFICATION
    # --------------------------------------------------------

    dataset_id: Optional[str]

    dataset_name: Optional[str]

    dataset_identification_status: str

    dataset_candidates: list[DatasetCandidate]

    is_new_dataset: bool

    dataset_description: Optional[str]


    # --------------------------------------------------------
    # APPROVED BASELINE INFORMATION
    # --------------------------------------------------------

    has_approved_baseline: bool

    baseline_snapshot: dict[str, Any]

    baseline_schema: list[dict[str, Any]]

    baseline_message: str

    baseline_approved: bool

    previous_approved_schema: list[dict[str, Any]]


    # --------------------------------------------------------
    # DATA PROFILING
    # --------------------------------------------------------

    profile_result: dict[str, Any]


    # --------------------------------------------------------
    # SCHEMA MAPPING AND NORMALIZATION
    # --------------------------------------------------------

    mapping_result: dict[str, Any]

    normalization_result: dict[str, Any]

    mapping_approval_decisions: list[dict[str, Any]]

    mapping_review_items: list[dict[str, Any]]

    mapping_decision_results: list[dict[str, Any]]

    mapping_approval_required: bool

    mapping_approval_status: str

    standardized_data: Any

    standardized_schema: list[dict[str, Any]]

    schema_change_detected: bool

    schema_change_summary: dict[str, Any]

    new_columns: list[Any]

    removed_columns: list[Any]

    renamed_columns: list[Any]

    type_changes: list[Any]


    # --------------------------------------------------------
    # SNAPSHOT MANAGEMENT
    # --------------------------------------------------------

    snapshot_id: Optional[str]

    current_snapshot_id: Optional[str]

    previous_snapshot_id: Optional[str]

    previous_approved_snapshot_id: Optional[str]

    snapshot_status: str

    current_snapshot_status: Optional[str]

    snapshot_metadata: dict[str, Any]

    current_snapshot_table: Optional[str]

    previous_snapshot_table: Optional[str]


    # --------------------------------------------------------
    # DATA QUALITY VALIDATION
    # --------------------------------------------------------

    quality_findings: list[AgentFinding]

    quality_status: str

    quality_results: dict[str, Any]

    findings: list[AgentFinding]

    validation_status: str


    # --------------------------------------------------------
    # BUSINESS KEY DISCOVERY AND VALIDATION
    # --------------------------------------------------------

    approved_business_key: list[str]

    business_key_columns: list[str]

    business_key_candidates: list[Any]

    business_key_candidate_combinations: list[dict[str, Any]]

    business_key_candidate_validation_results: list[dict[str, Any]]

    valid_business_key_candidates: list[dict[str, Any]]

    business_key_recommendation: dict[str, Any]

    business_key_approval_decision: dict[str, Any]

    business_key_status: str

    business_key_validation_results: dict[str, Any]

    business_key_rejection_reason: Optional[str]

    business_key_approved: bool


    # --------------------------------------------------------
    # VERSION COMPARISON
    # --------------------------------------------------------

    comparison_results: dict[str, Any]

    comparison_status: str


    # --------------------------------------------------------
    # IMPACT ANALYSIS
    # --------------------------------------------------------

    report_dependencies: dict[str, list[str]]

    impact_results: dict[str, Any]

    affected_reports: list[dict[str, Any]]

    impact_status: str


    # --------------------------------------------------------
    # HUMAN APPROVAL WORKFLOW
    # --------------------------------------------------------

    approval_required: bool

    approval_type: Optional[str]

    approval_status: Literal[
        "PENDING",
        "APPROVED",
        "REJECTED",
        "NOT_REQUIRED"
    ]

    approval_message: str

    approval_request: dict[str, Any]

    approval_requests: list[ApprovalRequest]

    approved_by: Optional[str]


    # --------------------------------------------------------
    # FINDINGS REPORT
    # --------------------------------------------------------

    report_result: dict[str, Any]

    report_status: str


    # --------------------------------------------------------
    # ISSUE TABLE INSERTION
    # --------------------------------------------------------

    issue_records: list[dict[str, Any]]

    issue_records_fingerprint: Optional[str]

    issue_insertion_approved: bool

    issue_insertion_status: str

    issue_insertion_result: dict[str, Any]


    # --------------------------------------------------------
    # INVESTIGATION MEMORY
    # --------------------------------------------------------

    investigation_history: list[dict[str, Any]]

    previous_findings: list[dict[str, Any]]

    analyst_feedback: list[dict[str, Any]]


    # --------------------------------------------------------
    # SUPERVISOR / WORKFLOW CONTROL
    # --------------------------------------------------------

    current_agent: str

    next_agent: str

    workflow_status: Literal[
        "STARTED",
        "IN_PROGRESS",
        "WAITING_FOR_APPROVAL",
        "COMPLETED",
        "FAILED"
    ]

    errors: list[str]
