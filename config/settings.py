
import os
from pathlib import Path
from dotenv import load_dotenv


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env", override=True)


# ==================================================
# 2. DATABRICKS CREDENTIALS
# ==================================================

databricks_host = os.getenv("DATABRICKS_HOST")
databricks_http_path = os.getenv("DATABRICKS_HTTP_PATH")
databricks_token = os.getenv("DATABRICKS_TOKEN")


# ==================================================
# 3. DATABASE CONFIGURATION
# ==================================================

catalog_name = os.getenv("CATALOG_NAME", "aditya")
schema_name = os.getenv("SCHEMA_NAME", "newfile")

DATABASE_NAMESPACE = f"{catalog_name}.{schema_name}"


# ==================================================
# 4. METADATA TABLE CONFIGURATION
# ==================================================

dataset_registry_table = os.getenv(
    "DATASET_REGISTRY_TABLE", "dataset_registry"
)

bronze_history_table = os.getenv(
    "BRONZE_HISTORY_TABLE", "snapshot_history"
)

snapshot_schema_table = os.getenv(
    "SNAPSHOT_SCHEMA_TABLE", "schema_history"
)

issue_table = os.getenv(
    "ISSUE_TABLE", "issue_records"
)

report_dependency_table = os.getenv(
    "REPORT_DEPENDENCY_TABLE", "report_dependencies"
)


# ==================================================
# 5. APPLICATION CONFIGURATION
# ==================================================

APP_TITLE = "Data Quality & Impact Analysis Assistant"

DEBUG = True


# ==================================================
# 6. DYNAMIC TABLE NAME HELPER
# ==================================================

def get_table_name(table_name: str) -> str:

    if not table_name or not table_name.strip():
        raise ValueError("Table name cannot be empty")

    if not table_name.replace("_", "").isalnum():
        raise ValueError("Invalid table name")

    return f"{DATABASE_NAMESPACE}.{table_name}"


print(f"Databricks location: {DATABASE_NAMESPACE}")
