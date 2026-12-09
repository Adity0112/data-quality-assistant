
import re
import json
import uuid
import hashlib

from datetime import datetime, timezone

from pipeline.ingestion import get_connection

from config.settings import (
    catalog_name,
    schema_name,
    issue_table
)


# ============================================================
# 1. BUILD AND VALIDATE TABLE NAME
# ============================================================

def get_issue_table_name():

    identifiers = [
        catalog_name,
        schema_name,
        issue_table
    ]

    for identifier in identifiers:

        if not re.fullmatch(r"[A-Za-z0-9_]+", identifier):

            raise ValueError(
                f"Invalid Databricks identifier: {identifier}"
            )

    return (
        f"`{catalog_name}`."
        f"`{schema_name}`."
        f"`{issue_table}`"
    )


# ============================================================
# 2. SQL STRING ESCAPING
# ============================================================

def escape_sql_string(value):

    if value is None:
        return "NULL"

    value = str(value).replace("'", "''")

    return f"'{value}'"


# ============================================================
# 3. CREATE ISSUE TABLE
# ============================================================

def create_issue_table():

    table_name = get_issue_table_name()

    connection = get_connection()
    cursor = connection.cursor()

    try:

        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (

            issue_id STRING,

            dataset_id STRING,
            dataset_name STRING,

            snapshot_id STRING,
            previous_snapshot_id STRING,

            issue_type STRING,
            severity STRING,

            issue_status STRING,

            description STRING,
            recommendation STRING,

            impacted_columns STRING,
            affected_reports STRING,

            approval_status STRING,
            approved_by STRING,
            approved_at TIMESTAMP,

            created_at TIMESTAMP

        )
        USING DELTA
        """

        cursor.execute(create_sql)

        return {
            "status": "SUCCESS",
            "message": "Issue table created or already exists.",
            "table_name": table_name
        }

    finally:

        cursor.close()
        connection.close()


# ============================================================
# 4. VALIDATE ISSUE RECORD
# ============================================================

def validate_issue_record(issue):

    if not isinstance(issue, dict):

        raise TypeError(
            "Each issue record must be a dictionary."
        )

    required_fields = [
        "dataset_id",
        "snapshot_id",
        "issue_type",
        "description"
    ]

    for field in required_fields:

        value = issue.get(field)

        if value is None or not str(value).strip():

            raise ValueError(
                f"Required issue field is missing: {field}"
            )

    severity = str(
        issue.get("severity", "MEDIUM")
    ).upper()

    allowed_severities = {
        "CRITICAL",
        "HIGH",
        "MEDIUM",
        "LOW"
    }

    if severity not in allowed_severities:

        raise ValueError(
            f"Invalid issue severity: {severity}"
        )

    return severity


# ============================================================
# 5. GENERATE DETERMINISTIC ISSUE ID
# ============================================================

def generate_issue_id(issue, severity):
    """
    Generates the same issue ID for the same issue content.

    If the same approved issue is submitted again,
    its ID remains unchanged.

    This helps prevent duplicate issue records.
    """

    fingerprint_data = {

        "dataset_id": issue.get("dataset_id"),

        "snapshot_id": issue.get("snapshot_id"),

        "previous_snapshot_id": issue.get(
            "previous_snapshot_id"
        ),

        "issue_type": issue.get("issue_type"),

        "severity": severity,

        "description": issue.get("description"),

        "recommendation": issue.get("recommendation"),

        "impacted_columns": issue.get(
            "impacted_columns", []
        ),

        "affected_reports": issue.get(
            "affected_reports", []
        )
    }

    fingerprint_json = json.dumps(
        fingerprint_data,
        sort_keys=True,
        default=str
    )

    fingerprint = hashlib.sha256(
        fingerprint_json.encode("utf-8")
    ).hexdigest()

    return str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            fingerprint
        )
    )


# ============================================================
# 6. PREPARE SQL SOURCE ROW
# ============================================================

def prepare_issue_source_row(
    issue,
    approved_by,
    timestamp
):

    severity = validate_issue_record(issue)

    issue_id = generate_issue_id(
        issue,
        severity
    )

    impacted_columns = json.dumps(
        issue.get("impacted_columns", []),
        default=str
    )

    affected_reports = json.dumps(
        issue.get("affected_reports", []),
        default=str
    )

    values = [

        escape_sql_string(issue_id),

        escape_sql_string(issue.get("dataset_id")),

        escape_sql_string(issue.get("dataset_name")),

        escape_sql_string(issue.get("snapshot_id")),

        escape_sql_string(
            issue.get("previous_snapshot_id")
        ),

        escape_sql_string(issue.get("issue_type")),

        escape_sql_string(severity),

        escape_sql_string("OPEN"),

        escape_sql_string(issue.get("description")),

        escape_sql_string(issue.get("recommendation")),

        escape_sql_string(impacted_columns),

        escape_sql_string(affected_reports),

        escape_sql_string("APPROVED"),

        escape_sql_string(approved_by),

        f"TIMESTAMP'{timestamp}'",

        f"TIMESTAMP'{timestamp}'"
    ]

    columns = [

        "issue_id",
        "dataset_id",
        "dataset_name",
        "snapshot_id",
        "previous_snapshot_id",
        "issue_type",
        "severity",
        "issue_status",
        "description",
        "recommendation",
        "impacted_columns",
        "affected_reports",
        "approval_status",
        "approved_by",
        "approved_at",
        "created_at"
    ]

    return issue_id, columns, values


# ============================================================
# 7. INSERT APPROVED ISSUES USING MERGE
# ============================================================

def insert_approved_issues(
    issue_records,
    analyst_approved=False,
    approved_by=None
):
    """
    Inserts analyst-approved issues into Databricks.

    Safety features:

    1. Explicit analyst approval is mandatory.
    2. Analyst identity is mandatory.
    3. All records are validated before database insertion.
    4. Deterministic IDs prevent duplicate issue records.
    5. MERGE inserts only records whose IDs do not exist.
    6. Repeating the same request does not insert duplicates.

    Note:
        The database operation is one MERGE statement.
        Existing matching issue records are not overwritten.
    """

    # --------------------------------------------------------
    # STEP 1: VERIFY ANALYST APPROVAL
    # --------------------------------------------------------

    if analyst_approved is not True:

        raise PermissionError(
            "Analyst approval is required before inserting issues."
        )

    if not approved_by or not str(approved_by).strip():

        raise ValueError(
            "Analyst name is required for issue approval."
        )

    approved_by = str(approved_by).strip()

    # --------------------------------------------------------
    # STEP 2: VALIDATE INPUT
    # --------------------------------------------------------

    if not isinstance(issue_records, list) or not issue_records:

        raise ValueError(
            "At least one issue record is required."
        )

    # --------------------------------------------------------
    # STEP 3: PREPARE ALL RECORDS BEFORE DATABASE ACCESS
    # --------------------------------------------------------

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d %H:%M:%S")

    prepared_records = {}

    for issue in issue_records:

        issue_id, columns, values = prepare_issue_source_row(
            issue,
            approved_by,
            timestamp
        )

        # Deduplicate identical issues within this batch.
        prepared_records[issue_id] = (
            columns,
            values
        )

    if not prepared_records:

        raise ValueError(
            "No valid issue records were prepared."
        )

    # --------------------------------------------------------
    # STEP 4: BUILD MERGE SOURCE
    # --------------------------------------------------------

    source_queries = []

    for columns, values in prepared_records.values():

        selected_columns = []

        for column, value in zip(columns, values):

            selected_columns.append(
                f"{value} AS `{column}`"
            )

        source_queries.append(
            "SELECT " + ", ".join(selected_columns)
        )

    source_sql = "\nUNION ALL\n".join(
        source_queries
    )

    table_name = get_issue_table_name()

    # --------------------------------------------------------
    # STEP 5: CREATE TABLE IF REQUIRED
    # --------------------------------------------------------

    create_issue_table()

    # --------------------------------------------------------
    # STEP 6: EXECUTE SINGLE MERGE
    # --------------------------------------------------------

    connection = get_connection()
    cursor = connection.cursor()

    try:

        merge_sql = f"""
        MERGE INTO {table_name} AS target

        USING (
            {source_sql}
        ) AS source

        ON target.issue_id = source.issue_id

        WHEN NOT MATCHED THEN

            INSERT (
                issue_id,
                dataset_id,
                dataset_name,
                snapshot_id,
                previous_snapshot_id,
                issue_type,
                severity,
                issue_status,
                description,
                recommendation,
                impacted_columns,
                affected_reports,
                approval_status,
                approved_by,
                approved_at,
                created_at
            )

            VALUES (
                source.issue_id,
                source.dataset_id,
                source.dataset_name,
                source.snapshot_id,
                source.previous_snapshot_id,
                source.issue_type,
                source.severity,
                source.issue_status,
                source.description,
                source.recommendation,
                source.impacted_columns,
                source.affected_reports,
                source.approval_status,
                source.approved_by,
                source.approved_at,
                source.created_at
            )
        """

        cursor.execute(merge_sql)

        return {

            "status": "SUCCESS",

            "processed_count": len(issue_records),

            "unique_issue_count": len(prepared_records),

            "duplicate_input_count": (
                len(issue_records) - len(prepared_records)
            ),

            "message": (
                "Issue records processed successfully. "
                "Existing matching issue IDs were skipped."
            ),

            "table_name": table_name
        }

    finally:

        cursor.close()
        connection.close()
