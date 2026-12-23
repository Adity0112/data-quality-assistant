
from pipeline.ingestion import execute_query, get_full_table_name
from config.settings import (
    bronze_history_table,
    snapshot_schema_table
)

print("\n========== CONFIGURATION ==========")

history_table = get_full_table_name(bronze_history_table)
schema_table = get_full_table_name(snapshot_schema_table)

print("History table:", history_table)
print("Schema table:", schema_table)

# ------------------------------------------------
# 1. List all tables in the configured schema
# ------------------------------------------------

print("\n========== AVAILABLE TABLES ==========")

try:
    tables = execute_query("SHOW TABLES IN dragonball.vegeta")

    for table in tables:
        print(table)

except Exception as e:
    print("Table listing error:", e)


# ------------------------------------------------
# 2. Check snapshot history
# ------------------------------------------------

print("\n========== SNAPSHOT HISTORY ==========")

try:
    rows = execute_query(
        f"SELECT * FROM {history_table} LIMIT 20"
    )

    print("Total displayed records:", len(rows))

    for row in rows:
        print(row)

except Exception as e:
    print("History error:", e)


# ------------------------------------------------
# 3. Check schema history table
# ------------------------------------------------

print("\n========== SCHEMA HISTORY ==========")

try:
    rows = execute_query(
        f"SELECT * FROM {schema_table} LIMIT 20"
    )

    print("Total displayed records:", len(rows))

    for row in rows:
        print(row)

except Exception as e:
    print("Schema history error:", e)
