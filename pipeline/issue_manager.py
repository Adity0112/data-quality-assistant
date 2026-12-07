
import re
import json
import uuid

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
# 4. INSERT APPROVED ISSUES ONLY
# ============================================================

def insert_approved_issues(
    issue_records,
    analyst_approved=False,
    approved_by=None
):
    """
    Insert issue records only after explicit analyst approval.

    This function rejects insertion if analyst_approved
    is not True.
    """

    if analyst_approved is not True:
        raise PermissionError(
            "Analyst approval is required before inserting issues."
        )

    if not approved_by or not str(approved_by).strip():
        raise ValueError(
            "Analyst name is required for issue approval."
        )

    if not isinstance(issue_records, list) or not issue_records:
        raise ValueError(
            "At least one issue record is required."
        )

    table_name = get_issue_table_name()

    connection = get_connection()
    cursor = connection.cursor()

    inserted_count = 0

    try:

        for issue in issue_records:

            if not isinstance(issue, dict):
                raise TypeError(
                    "Each issue record must be a dictionary."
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

            issue_id = str(uuid.uuid4())

            now = datetime.now(timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S"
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
                escape_sql_string(issue.get("previous_snapshot_id")),
                escape_sql_string(issue.get("issue_type")),
                escape_sql_string(severity),
                escape_sql_string("OPEN"),
                escape_sql_string(issue.get("description")),
                escape_sql_string(issue.get("recommendation")),
                escape_sql_string(impacted_columns),
                escape_sql_string(affected_reports),
                escape_sql_string("APPROVED"),
                escape_sql_string(approved_by),
                f"TIMESTAMP'{now}'",
                f"TIMESTAMP'{now}'"
            ]

            insert_sql = f"""
            INSERT INTO {table_name} (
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
            VALUES ({", ".join(values)})
            """

            cursor.execute(insert_sql)

            inserted_count += 1

        return {
            "status": "SUCCESS",
            "inserted_count": inserted_count,
            "message": (
                f"{inserted_count} approved issue(s) inserted."
            )
        }

    finally:

        cursor.close()
        connection.close()
