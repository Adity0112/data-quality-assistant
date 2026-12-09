
import os
from pathlib import Path
from dotenv import load_dotenv


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env", override=True)


# ============================================================
# 2. DATABRICKS CREDENTIALS
# ============================================================

databricks_host = os.getenv("DATABRICKS_HOST")
databricks_http_path = os.getenv("DATABRICKS_HTTP_PATH")
databricks_token = os.getenv("DATABRICKS_TOKEN")


# ============================================================
# 3. DATABASE CONFIGURATION
# ============================================================

catalog_name = os.getenv("CATALOG_NAME", "workspace")
schema_name = os.getenv("SCHEMA_NAME", "default")

DATABASE_NAMESPACE = f"{catalog_name}.{schema_name}"


# ============================================================
# 4. SOURCE DATA TABLE
# ============================================================

new_data_table = os.getenv(
    "NEW_DATA_TABLE",
    "aa_dataset_tickets_multi_lang_5_2_50_version"
).strip()


# ============================================================
# 5. SNAPSHOT AND METADATA TABLES
# ============================================================

dataset_registry_table = os.getenv(
    "DATASET_REGISTRY_TABLE",
    "dataset_registry"
)

bronze_history_table = os.getenv(
    "BRONZE_HISTORY_TABLE",
    "bronze_tickets_history"
)

snapshot_schema_table = os.getenv(
    "SNAPSHOT_SCHEMA_TABLE",
    "bronze_snapshot_schema"
)

issue_table = os.getenv(
    "ISSUE_TABLE",
    "issue_records"
)

report_dependency_table = os.getenv(
    "REPORT_DEPENDENCY_TABLE",
    "report_dependencies"
)


# ============================================================
# 6. APPLICATION CONFIGURATION
# ============================================================

APP_TITLE = "NEXUS AI | Analytics Studio"

DEBUG = True


# ============================================================
# 7. FULL TABLE NAME HELPER
# ============================================================

def get_table_name(table_name: str) -> str:

    if not table_name or not table_name.strip():
        raise ValueError("Table name cannot be empty.")

    table_name = table_name.strip()

    if not table_name.replace("_", "").isalnum():
        raise ValueError("Invalid table name.")

    return f"{DATABASE_NAMESPACE}.{table_name}"


# ============================================================
# 8. CONFIGURATION CHECK
# ============================================================

print(f"Databricks location: {DATABASE_NAMESPACE}")
