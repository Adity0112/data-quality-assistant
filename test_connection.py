
# from pipeline.ingestion import (
#     get_connection,
#     get_table_schema,
#     get_table_row_count
# )

# from config.settings import new_data_table


# try:
#     print("Testing Databricks connection...")

#     connection = get_connection()
#     print("SUCCESS: Connected to Databricks!")

#     connection.close()

#     print("\nChecking source table...")

#     schema = get_table_schema(new_data_table)

#     print("SUCCESS: Source table found!")
#     print("\nTable Schema:")

#     for column in schema:
#         print(column)

#     row_count = get_table_row_count(new_data_table)

#     print("\nTotal Rows:", row_count)

# except Exception as error:
#     print("\nTEST FAILED")
#     print("Error:", error)





# from config.settings import new_data_table

# from pipeline.snapshot_manager import (
#     save_bronze_snapshot,
#     get_bronze_history
# )


# print("Testing snapshot creation...")

# try:

#     result = save_bronze_snapshot(new_data_table)

#     print("\nSnapshot created successfully!")

#     print("Snapshot ID:", result["snapshot_id"])

#     print("\nChecking snapshot history...")

#     history = get_bronze_history()

#     for snapshot in history:

#         print(snapshot)

# except Exception as error:

#     print("\nSNAPSHOT TEST FAILED")

#     print("Error:", error)

#     raise



# null_duplicate_check



# print("\n========== TESTING LLM CONNECTION ==========")

# from agent.llm import llm

# print("LLM object created successfully!")

# response = llm.invoke("Hello! Introduce yourself briefly.")

# print("\nLLM RESPONSE:")
# print(response.content)

# print("\n========== TEST COMPLETED ==========")



# from agent.graph import graph

# print("\n========== TEST 1: GENERAL QUESTION ==========")

# response = graph.invoke({
#     "messages": [
#         ("user", "What is data quality?")
#     ]
# })

# print("\nAI RESPONSE:")

# print(response["messages"][-1].content)



# from agent.tools import compare_latest_nulls_tool

# print("\n========== NULL COMPARISON TEST ==========")

# result = compare_latest_nulls_tool.invoke({})

# print("\nPREVIOUS SNAPSHOT:")
# print(result["previous_snapshot_id"])

# print("\nLATEST SNAPSHOT:")
# print(result["latest_snapshot_id"])

# print("\nTOTAL NULL COUNTS:")
# print("Previous:", result["previous_total_nulls"])
# print("Latest:", result["latest_total_nulls"])
# print("Difference:", result["total_null_difference"])

# print("\nCOLUMN-WISE COMPARISON:")

# for item in result["comparison"]:

#     print(
#         item["column_name"],
#         "| Previous:", item["previous_null_count"],
#         "| Latest:", item["latest_null_count"],
#         "| Difference:", item["difference"],
#         "| Status:", item["status"]
#     )

# print("\nHas null changes:", result["has_null_changes"])

# print("\n========== TEST COMPLETED ==========")




# from pipeline.snapshot_manager import save_bronze_snapshot

# result = save_bronze_snapshot(
#     "aa_dataset_tickets_multi_lang_5_2_50_version"
# )

# print(result)

# from pipeline.snapshot_manager import get_snapshot_data

# snapshot_id = result["snapshot_id"]

# records = get_snapshot_data(snapshot_id)

# print("Total records:", len(records))

# print("First record:")
# print(records[0])

# print("Generated row ID:")
# print(records[0]["row_id"])

# row_ids = [record["row_id"] for record in records]

# print("Total IDs:", len(row_ids))
# print("Unique IDs:", len(set(row_ids)))
# print("All IDs are unique:", len(row_ids) == len(set(row_ids)))


# from pipeline.data_query import get_record_by_id

# print("\n========== TEST: GET RECORD BY ROW ID ==========")

# row_id = "fbc40fb3-6a1f-4867-b238-ded4af885b91"

# record = get_record_by_id(row_id)

# print(record)




# from agent.tools import tools

# print("\n========== REGISTERED AGENT TOOLS ==========")

# for index, agent_tool in enumerate(tools, start=1):

#     print(f"{index}. {agent_tool.name}")

# print("\nTotal tools:", len(tools))



from langchain_core.messages import HumanMessage

from agent.graph import graph


# questions = [

#     "Tell me about yourself as a data quality assistant.",

#     "Give me information about my dataset.",

#     "How many records have high priority?",

#     "Show me tickets where priority is high.",

#     "Count records grouped by language.",

#     "Show me the record with row ID 99379c32-2a28-49fb-abb9-0abae6e99375."

# ]


# for question in questions:

#     print("\n" + "=" * 60)
#     print("QUESTION:", question)

#     try:

#         response = graph.invoke({
#             "messages": [
#                 HumanMessage(content=question)
#             ]
#         })

#         print("\nAI RESPONSE:")

#         print(
#             response["messages"][-1].content
#         )

#     except Exception as e:

#         print("\nERROR:", str(e))



# from pipeline.ingestion import (
#     get_available_catalogs,
#     get_available_schemas,
#     get_available_tables,
#     get_table_profile
# )


# # ----------------------------------
# # TEST 1: GET AVAILABLE CATALOGS
# # ----------------------------------

# print("\n========== TEST 1: CATALOGS ==========")

# catalogs = get_available_catalogs()

# for catalog in catalogs:
#     print(catalog)


# # ----------------------------------
# # TEST 2: GET AVAILABLE SCHEMAS
# # ----------------------------------

# print("\n========== TEST 2: SCHEMAS ==========")

# schemas = get_available_schemas("workspace")

# for schema in schemas:
#     print(schema)


# # ----------------------------------
# # TEST 3: GET AVAILABLE TABLES
# # ----------------------------------

# print("\n========== TEST 3: TABLES ==========")

# tables = get_available_tables(
#     catalog="workspace",
#     schema="default"
# )

# for table in tables:
#     print(table)


# # ----------------------------------
# # TEST 4: PROFILE A TABLE
# # ----------------------------------
# print("\n========== TEST 4: TABLE PROFILE ==========")

# if tables:

#     selected_table = tables[0]["table_name"]

#     profile = get_table_profile(
#         table_name=selected_table,
#         catalog="workspace",
#         schema="default"
#     )

#     print("\nComplete Profile:")
#     print(profile)

#     print("\nAvailable Keys:")
#     print(profile.keys())

# else:
#     print("No tables found.")



# from pipeline.comparison import (
#     compare_table_metrics,
#     generate_comparison_report
# )


# # Map equivalent business columns

# column_mapping = {

#     "quantity": {
#         "aa_dataset_tickets_multi_lang_5_2_50_version": "subject",
#         "bronze_tickets": "priority"
#     },

#     # "revenue": {
#     #     "table1": "total_amount",
#     #     "table2": "revenue"
#     # }
# }


# # Compare both product tables

# results = compare_table_metrics(

#     aa_dataset_tickets_multi_lang_5_2_50_version="subject",

#     bronze_tickets="priority",

#     column_mapping=column_mapping,

#     catalog="workspace",

#     schema="default"
# )


# # Generate report

# report = generate_comparison_report(results)


# print("\n========== COMPARISON REPORT ==========")

# print(report)


# from pipeline.ingestion import (
#     get_full_table_name,
#     execute_query
# )

# table1 = "aa_dataset_tickets_multi_lang_5_2_50_version"
# table2 = "gold_ticket_summary"

# for table in [table1, table2]:

#     full_table_name = get_full_table_name(
#         table,
#         "workspace",
#         "default"
#     )

#     query = f"""
#         SELECT COUNT(*) AS total_records
#         FROM {full_table_name}
#     """

#     result = execute_query(query)

#     print(table, ":", result[0][0])


# from pipeline.comparison import (
#     compare_record_counts,
#     generate_comparison_report
# )

# count_results = compare_record_counts(

#     table1="aa_dataset_tickets_multi_lang_5_2_50_version",

#     table2="gold_ticket_summary",

#     catalog="workspace",

#     schema="default"
# )

# print("\n========== RECORD COUNT COMPARISON ==========")

# print(count_results)


# from pipeline.ingestion import get_table_schema

# tables = [
#     "aa_dataset_tickets_multi_lang_5_2_50_version",
#     "gold_ticket_summary"
# ]

# for table in tables:

#     print(f"\n========== {table} ==========")

#     schema = get_table_schema(
#         table,
#         catalog="workspace",
#         schema="default"
#     )

#     for column in schema:
#         print(
#             column["column_name"],
#             "->",
#             column["data_type"]
#         )


# from pipeline.comparison import validate_aggregated_table


# result = validate_aggregated_table(

#     source_table="aa_dataset_tickets_multi_lang_5_2_50_version",

#     gold_table="gold_ticket_summary",

#     group_columns=[
#         "queue",
#         "priority",
#         "language",
#         "type"
#     ],

#     gold_count_column="total_tickets",

#     catalog="workspace",

#     schema="default"
# )


# print("\n========== VALIDATION SUMMARY ==========")

# for key, value in result["summary"].items():
#     print(f"{key}: {value}")


# print("\n========== MISMATCH DETAILS ==========")

# for item in result["details"]:

#     if item["validation_status"] != "MATCH":
#         print(item)

# from pipeline.comparison import validate_aggregated_table

# result = validate_aggregated_table(
#     source_table="aa_dataset_tickets_multi_lang_5_2_50_version",
#     gold_table="gold_ticket_summary",
#     group_columns=[
#         "queue",
#         "priority",
#         "language",
#         "type"
#     ],
#     gold_count_column="total_tickets"
# )

# print("SUMMARY:")
# print(result["summary"])

# print("\nDETAILS:")
# for row in result["details"][:10]:
#     print(row)

# from pipeline.data_query import get_schema_tables

# result = get_schema_tables()

# print("Total tables:", result["total_tables"])

# for table in result["tables"]:
#     print(table)



# from pipeline.data_query import (
#     aggregate_data,
#     get_dataset_info,
#     filter_data
# )

# from agent.graph import graph

# from langchain_core.messages import (
#     HumanMessage,
#     SystemMessage
# )


# # ============================================
# # TEST 1: COUNT(*) AGGREGATION
# # ============================================

# print("\n========== TEST 1: COUNT(*) ==========")

# result = aggregate_data(
#     aggregation="COUNT",
#     column_name="*",
#     table_name="gold_ticket_summary"
# )

# print("Aggregation Result:", result)


# # ============================================
# # TEST 2: DATASET INFORMATION
# # ============================================

# print("\n========== TEST 2: DATASET INFO ==========")

# result = get_dataset_info(
#     table_name="gold_ticket_summary"
# )

# print("Table:", result["table_name"])
# print("Total Records:", result["total_records"])
# print("Columns:", result["columns"])


# # ============================================
# # TEST 3: FILTER DATA
# # ============================================

# print("\n========== TEST 3: FILTER DATA ==========")

# result = filter_data(
#     column_name="priority",
#     operator="=",
#     value="high",
#     limit=5,
#     table_name="gold_ticket_summary"
# )

# print("Filtered Records:", result)


# # ============================================
# # TEST 4: LANGGRAPH AGENT
# # ============================================

# print("\n========== TEST 4: LANGGRAPH ==========")

# messages = [
#     SystemMessage(
#         content="ACTIVE_DATASET_CONTEXT: gold_ticket_summary"
#     ),
#     HumanMessage(
#         content="How many records are in my selected table?"
#     )
# ]

# result = graph.invoke({
#     "messages": messages
# })

# print("\nAI Response:")
# print(result["messages"][-1].content)


# # ============================================
# # ALL TESTS COMPLETED
# # ============================================

# print("\n========== TESTING COMPLETED ==========")



# from pipeline.universal_reader import read_dataset

# result = read_dataset("sales.xlsx")

# df = result["data"]

# print("File:", result["file_name"])
# print("Format:", result["file_format"])
# print("Rows:", result["total_rows"])
# print("Columns:", result["columns"])

# print("\nDataset Preview:")
# print(df.head())


# from pipeline.universal_reader import read_dataset

# # Replace with the actual file path
# result = read_dataset("sample.csv")

# print("Status:", result["status"])
# print("File:", result["file_name"])
# print("Format:", result["file_format"])
# print("Rows:", result["total_rows"])
# print("Columns:", result["columns"])

# print("\nDataset Preview:")
# print(result["data"].head())


# from pipeline.universal_reader import read_dataset
# from pipeline.data_standardizer import standardize_dataset

# # Step 1: Read incoming file
# result = read_dataset("sample.csv")

# df = result["data"]

# # Step 2: Standardize dataset
# standardized_result = standardize_dataset(
#     df,
#     file_name=result["file_name"]
# )

# # Step 3: Get standardized data and metadata
# standardized_df = standardized_result["data"]
# metadata = standardized_result["metadata"]

# print("\n========== STANDARDIZATION RESULT ==========")

# print("Status:", standardized_result["status"])
# print("File:", metadata["file_name"])
# print("Rows:", metadata["total_rows"])
# print("Columns:", metadata["total_columns"])

# print("\nOriginal Columns:")
# print(metadata["original_columns"])

# print("\nNormalized Columns:")
# print(metadata["normalized_columns"])

# print("\nColumn Metadata:")
# for column in metadata["columns_metadata"]:
#     print(column)

# print("\nSchema Fingerprint:")
# print(metadata["schema_fingerprint"])

# print("\nData Preview:")
# print(standardized_df.head())



# from pipeline.universal_reader import read_dataset
# from pipeline.data_standardizer import standardize_dataset
# from pipeline.data_profiler import profile_dataset

# # Step 1: Read the dataset
# reader_result = read_dataset("sample.csv")

# df = reader_result["data"]

# # Step 2: Standardize the dataset
# standardizer_result = standardize_dataset(
#     df,
#     file_name=reader_result["file_name"]
# )

# standardized_df = standardizer_result["data"]

# # Step 3: Profile the dataset
# profile = profile_dataset(
#     standardized_df,
#     file_name=reader_result["file_name"]
# )

# # Step 4: Display results
# print("\n========== DATA PROFILING RESULT ==========")

# print("Status:", profile["status"])
# print("File:", profile["file_name"])
# print("Total Rows:", profile["total_rows"])
# print("Total Columns:", profile["total_columns"])
# print("Total Nulls:", profile["total_nulls"])
# print("Duplicate Rows:", profile["duplicate_rows"])

# print("\n========== COLUMN PROFILES ==========")

# for column, details in profile["columns"].items():

#     print(f"\nColumn: {column}")

#     print("Type:", details["data_type"])
#     print("Profile Type:", details["profile_type"])
#     print("Null Count:", details["null_count"])
#     print("Null Percentage:", details["null_percentage"])
#     print("Unique Values:", details["unique_count"])

#     print("Statistics:", details["statistics"])


# from pipeline.universal_reader import read_dataset
# from pipeline.data_standardizer import standardize_dataset
# from pipeline.column_mapper import map_columns


# # STEP 1: Read today's incoming dataset
# reader_result = read_dataset("sample.csv")

# df = reader_result["data"]


# # STEP 2: Generate incoming metadata
# standardizer_result = standardize_dataset(
#     df,
#     file_name=reader_result["file_name"]
# )

# incoming_metadata = standardizer_result["metadata"]


# # STEP 3: Simulate yesterday's approved schema
# previous_approved_schema = [
#     {
#         "original_name": "region_name",
#         "data_type": "str",
#         "sample_values": ["North", "South", "East", "West"]
#     },
#     {
#         "original_name": "sales_amount",
#         "data_type": "int64",
#         "sample_values": ["1000", "2000", "1500", "3000"]
#     },
#     {
#         "original_name": "quantity",
#         "data_type": "int64",
#         "sample_values": ["10", "20", "15", "30"]
#     },
#     {
#         "original_name": "product",
#         "data_type": "str",
#         "sample_values": ["Laptop", "Mobile", "Tablet"]
#     },
#     {
#         "original_name": "order_date",
#         "data_type": "str",
#         "sample_values": [
#             "2026-12-01",
#             "2026-12-02",
#             "2026-12-03"
#         ]
#     }
# ]


# # STEP 4: Run Column Mapper
# result = map_columns(
#     incoming_metadata,
#     previous_approved_schema
# )


# # STEP 5: Display results
# print("\n========== COLUMN MAPPING RESULT ==========")

# print("Status:", result["status"])

# print("Automatic Matches:", result["auto_match_count"])
# print("Review Required:", result["review_required_count"])
# print("Unmapped:", result["unmapped_count"])

# print("\n========== MAPPING DETAILS ==========")

# for mapping in result["mappings"]:

#     print("\nIncoming:", mapping["incoming_column"])
#     print("Previous:", mapping["previous_column"])
#     print("Confidence:", mapping["confidence"])
#     print("Status:", mapping["status"])

# print("\nMissing Previous Columns:")
# print(result["missing_previous_columns"])



# from pipeline.mapping_approval import (
#     approve_mapping,
#     reject_mapping,
#     get_approved_mappings,
#     get_mapping_history
# )


# DATASET_ID = "sales_dataset"


# # STEP 1: Approve region mapping
# region_result = approve_mapping(
#     dataset_id=DATASET_ID,
#     incoming_column="region",
#     previous_column="region_name",
#     analyst="data_analyst",
#     confidence=0.895
# )

# print("\n========== REGION APPROVAL ==========")
# print(region_result)


# # STEP 2: Approve sales mapping
# sales_result = approve_mapping(
#     dataset_id=DATASET_ID,
#     incoming_column="sales",
#     previous_column="sales_amount",
#     analyst="data_analyst",
#     confidence=0.875
# )

# print("\n========== SALES APPROVAL ==========")
# print(sales_result)


# # STEP 3: Reject an incorrect suggestion
# reject_result = reject_mapping(
#     dataset_id=DATASET_ID,
#     incoming_column="sales",
#     previous_column="quantity",
#     analyst="data_analyst",
#     reason="Sales and quantity represent different business fields"
# )

# print("\n========== REJECTION ==========")
# print(reject_result)


# # STEP 4: Retrieve approved mappings
# approved = get_approved_mappings(DATASET_ID)

# print("\n========== APPROVED MAPPINGS ==========")

# for item in approved:
#     print(
#         item["incoming_column"],
#         "->",
#         item["previous_column"]
#     )


# # STEP 5: Retrieve complete history
# history = get_mapping_history(DATASET_ID)

# print("\n========== MAPPING HISTORY ==========")

# for item in history:
#     print(
#         item["incoming_column"],
#         "->",
#         item["previous_column"],
#         "|",
#         item["decision"]
#     )


# from pipeline.universal_reader import read_dataset
# from pipeline.data_standardizer import standardize_dataset
# from pipeline.column_mapper import map_columns


# DATASET_ID = "sales_dataset"


# # STEP 1: Read incoming dataset
# reader_result = read_dataset("sample.csv")
# df = reader_result["data"]


# # STEP 2: Generate metadata
# standardizer_result = standardize_dataset(
#     df,
#     file_name=reader_result["file_name"]
# )

# incoming_metadata = standardizer_result["metadata"]


# # STEP 3: Previous approved schema
# previous_approved_schema = [
#     {
#         "original_name": "region_name",
#         "data_type": "str",
#         "sample_values": ["North", "South", "East", "West"]
#     },
#     {
#         "original_name": "sales_amount",
#         "data_type": "int64",
#         "sample_values": ["1000", "2000", "1500", "3000"]
#     },
#     {
#         "original_name": "quantity",
#         "data_type": "int64",
#         "sample_values": ["10", "20", "15", "30"]
#     },
#     {
#         "original_name": "product",
#         "data_type": "str",
#         "sample_values": ["Laptop", "Mobile", "Tablet"]
#     },
#     {
#         "original_name": "order_date",
#         "data_type": "str",
#         "sample_values": [
#             "2026-12-01",
#             "2026-12-02",
#             "2026-12-03"
#         ]
#     }
# ]


# # STEP 4: Run mapper with saved approvals
# result = map_columns(
#     incoming_metadata=incoming_metadata,
#     approved_schema=previous_approved_schema,
#     dataset_id=DATASET_ID
# )


# # STEP 5: Print results
# print("\n========== UPDATED COLUMN MAPPING RESULT ==========")

# print("Dataset ID:", result["dataset_id"])
# print("Status:", result["status"])

# print("Previously Approved:", result["previously_approved_count"])
# print("Automatic Matches:", result["auto_match_count"])
# print("Review Required:", result["review_required_count"])
# print("Unmapped:", result["unmapped_count"])

# print("\n========== MAPPING DETAILS ==========")

# for mapping in result["mappings"]:

#     print("\nIncoming:", mapping["incoming_column"])
#     print("Previous:", mapping["previous_column"])
#     print("Confidence:", mapping["confidence"])
#     print("Status:", mapping["status"])

#     if mapping["approval_source"]:
#         print("Approved By:", mapping["approval_source"])

# print("\nMissing Previous Columns:")
# print(result["missing_previous_columns"])



# import pandas as pd

# from pipeline.data_standardizer import standardize_dataset
# from pipeline.column_mapper import map_columns
# from pipeline.schema_validator import validate_schema


# DATASET_ID = "sales_dataset"


# # STEP 1: Create today's incoming dataset
# df = pd.DataFrame({
#     "region": ["North", "South", "East", "West"],
#     "sales": [1000, 2000, 1500, 3000],
#     "quantity": [10, 20, 15, 30],
#     "product": ["Laptop", "Mobile", "Tablet", "Monitor"],
#     "order_date": [
#         "2026-12-01",
#         "2026-12-02",
#         "2026-12-03",
#         "2026-12-04"
#     ],
#     "discount": [5.5, 10.0, 7.5, 3.0]
# })


# # STEP 2: Generate incoming metadata
# standardizer_result = standardize_dataset(
#     df,
#     file_name="incoming_sales.csv"
# )

# incoming_metadata = standardizer_result["metadata"]


# # STEP 3: Define previous approved schema
# previous_approved_schema = [
#     {
#         "original_name": "region_name",
#         "data_type": "str"
#     },
#     {
#         "original_name": "sales_amount",
#         "data_type": "int64"
#     },
#     {
#         "original_name": "quantity",
#         "data_type": "int64"
#     },
#     {
#         "original_name": "product",
#         "data_type": "str"
#     },
#     {
#         "original_name": "order_date",
#         "data_type": "str"
#     },
#     {
#         "original_name": "customer_id",
#         "data_type": "int64"
#     }
# ]


# # STEP 4: Run Column Mapper
# mapping_result = map_columns(
#     incoming_metadata=incoming_metadata,
#     approved_schema=previous_approved_schema,
#     dataset_id=DATASET_ID
# )


# # STEP 5: Run Schema Validator
# schema_result = validate_schema(
#     incoming_metadata=incoming_metadata,
#     approved_schema=previous_approved_schema,
#     mapping_result=mapping_result
# )


# # STEP 6: Display results
# print("\n========== SCHEMA VALIDATION RESULT ==========")

# print("Status:", schema_result["status"])
# print("Dataset ID:", schema_result["dataset_id"])

# print("Previous Columns:", schema_result["total_previous_columns"])
# print("Incoming Columns:", schema_result["total_incoming_columns"])

# print("\n========== SUMMARY ==========")

# print("Confirmed Mappings:", schema_result["confirmed_mapping_count"])
# print("Renamed Columns:", schema_result["renamed_column_count"])
# print("Unchanged Columns:", schema_result["unchanged_column_count"])
# print("Added Columns:", schema_result["added_column_count"])
# print("Missing Columns:", schema_result["missing_column_count"])
# print("Type Changes:", schema_result["type_change_count"])
# print("Review Required:", schema_result["review_required_count"])

# print("\n========== RENAMED COLUMNS ==========")
# print(schema_result["renamed_columns"])

# print("\n========== ADDED COLUMNS ==========")
# print(schema_result["added_columns"])

# print("\n========== MISSING COLUMNS ==========")
# print(schema_result["missing_columns"])

# print("\n========== TYPE CHANGES ==========")
# print(schema_result["type_changes"])

# print("\n========== REVIEW REQUIRED ==========")
# print(schema_result["review_mappings"])



import pandas as pd

from pipeline.datatypecheck import validate_column_values


# Integer test
sales = pd.Series([1000, 2000, "ABC", 3000])

print("\n========== INTEGER TEST ==========")

print(
    validate_column_values(sales, "INT")
)


# Date test
dates = pd.Series([
    "2026-12-01",
    "01/12/2026",
    "INVALID_DATE"
])

print("\n========== DATE TEST ==========")

print(
    validate_column_values(dates, "DATE")
)
