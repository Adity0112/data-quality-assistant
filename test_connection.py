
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



# import pandas as pd

# from pipeline.datatypecheck import validate_column_values


# # Integer test
# sales = pd.Series([1000, 2000, "ABC", 3000])

# print("\n========== INTEGER TEST ==========")

# print(
#     validate_column_values(sales, "INT")
# )


# # Date test
# dates = pd.Series([
#     "2026-12-01",
#     "01/12/2026",
#     "INVALID_DATE"
# ])

# print("\n========== DATE TEST ==========")

# print(
#     validate_column_values(dates, "DATE")
# )


# from pipeline.impact_analyzer import analyze_snapshot_impact

# result = analyze_snapshot_impact(
#     previous_snapshot_id="YOUR_PREVIOUS_SNAPSHOT_UUID",
#     current_snapshot_id="YOUR_CURRENT_SNAPSHOT_UUID",
#     report_dependencies=None
# )

# print("\n========== SNAPSHOT IMPACT ANALYSIS ==========")

# print(result) 


# from pipeline.snapshot_manager import get_bronze_history

# history = get_bronze_history()

# print("\n========== AVAILABLE SNAPSHOTS ==========")
# print(history)

# from pipeline.impact_analyzer import analyze_snapshot_impact

# previous_snapshot_id = "32eaef59-e829-4c6f-9333-377f99772ed5"

# current_snapshot_id = "d22d203e-2719-457c-9702-1a540fcf159d"

# result = analyze_snapshot_impact(
#     previous_snapshot_id=previous_snapshot_id,
#     current_snapshot_id=current_snapshot_id
# )

# print("\n========== SNAPSHOT IMPACT ANALYSIS ==========")
# print(result)


# from pipeline.dataset_registry import (
#     register_dataset,
#     get_all_datasets,
#     get_dataset_by_source,
#     get_dataset
# )


# # Register a file dataset
# result = register_dataset(
#     dataset_name="Sales Dataset",
#     source_type="FILE_UPLOAD",
#     source_name="sales.csv",
#     description="Daily sales data"
# )

# print("\nREGISTRATION RESULT:")
# print(result)


# # Register a Databricks table
# result = register_dataset(
#     dataset_name="Customer Dataset",
#     source_type="DATABRICKS_TABLE",
#     source_name="workspace.default.customers",
#     description="Customer information"
# )

# print("\nDATABRICKS REGISTRATION:")
# print(result)


# # Display all registered datasets
# print("\nALL DATASETS:")
# print(get_all_datasets())


# # Find dataset by source
# print("\nSEARCH BY SOURCE:")
# print(
#     get_dataset_by_source(
#         "FILE_UPLOAD",
#         "sales.csv"
#     )
# )


# # Find dataset by ID
# if result["status"] == "SUCCESS":
#     dataset_id = result["dataset"]["dataset_id"]

#     print("\nSEARCH BY ID:")
#     print(get_dataset(dataset_id))



# import pandas as pd

# from pipeline.version_comparator import compare_versions


# # Previous dataset version
# previous_df = pd.DataFrame({
#     "customer_id": [1, 2, 3],
#     "customer_name": ["Amit", "Rahul", "Neha"],
#     "sales": [1000, 2000, 3000]
# })


# # Current dataset version
# current_df = pd.DataFrame({
#     "customer_id": [1, 2, 3, 4],
#     "customer_name": ["Amit", "Rahul", "Neha", "Priya"],
#     "sales": [1200, 2000, 3000],
#     "region": ["North", "South", "East", "West"]
# })


# result = compare_versions(
#     previous_df,
#     current_df,
#     dataset_name="Sales Dataset"
# )


# print("\n========== VERSION COMPARISON ==========")

# print("Status:", result["status"])

# print("\nColumn Comparison:")
# print(result["column_comparison"])

# print("\nData Type Comparison:")
# print(result["datatype_comparison"])

# print("\nRow Comparison:")
# print(result["row_comparison"])

# print("\nNull Comparison:")
# print(result["null_comparison"])

# print("\nDuplicate Comparison:")
# print(result["duplicate_comparison"])


# import pandas as pd

# from pipeline.version_comparator import compare_versions


# # Previous dataset version
# previous_df = pd.DataFrame({
#     "customer_id": [1, 2, 3],
#     "customer_name": ["Amit", "Rahul", "Neha"],
#     "sales": [1000, 2000, 3000]
# })


# # Current dataset version
# current_df = pd.DataFrame({
#     "customer_id": [1, 2, 3, 4],
#     "customer_name": ["Amit", "Rahul", "Neha", "Priya"],
#     "sales": [1200, 2000, 3000, 4000],
#     "region": ["North", "South", "East", "West"]
# })


# result = compare_versions(
#     previous_df,
#     current_df,
#     dataset_name="Sales Dataset"
# )


# print("\n========== VERSION COMPARISON ==========")

# print("Status:", result["status"])
# print("\nColumn Comparison:", result["column_comparison"])
# print("\nData Type Comparison:", result["datatype_comparison"])
# print("\nRow Comparison:", result["row_comparison"])
# print("\nNull Comparison:", result["null_comparison"])
# print("\nDuplicate Comparison:", result["duplicate_comparison"])


# import pandas as pd

# from pipeline.version_comparator import compare_versions


# # ============================================================
# # 1. PREVIOUS DATASET VERSION
# # ============================================================

# previous_df = pd.DataFrame({
#     "customer_id": [1, 2, 3],
#     "customer_name": ["Amit", "Rahul", "Neha"],
#     "sales": [1000, 2000, 3000]
# })


# # ============================================================
# # 2. CURRENT DATASET VERSION
# # ============================================================

# current_df = pd.DataFrame({
#     "customer_id": [1, 2, 3, 4],
#     "customer_name": ["Amit", "Rahul", "Neha", "Priya"],
#     "sales": [1200, 2000, 3000, 4000],
#     "region": ["North", "South", "East", "West"]
# })


# # ============================================================
# # 3. RUN VERSION COMPARISON
# # ============================================================

# result = compare_versions(
#     previous_df=previous_df,
#     current_df=current_df,
#     dataset_name="Sales Dataset",
#     key_columns=["customer_id"]
# )


# # ============================================================
# # 4. DISPLAY RESULTS
# # ============================================================

# print("\n========== VERSION COMPARISON ==========")

# print("\nDataset:", result["dataset_name"])

# print("\nOverall Status:")
# print(result["status"])


# print("\n========== COLUMN COMPARISON ==========")
# print(result["column_comparison"])


# print("\n========== DATA TYPE COMPARISON ==========")
# print(result["datatype_comparison"])


# print("\n========== ROW COMPARISON ==========")
# print(result["row_comparison"])


# print("\n========== NULL COMPARISON ==========")
# print(result["null_comparison"])


# print("\n========== DUPLICATE COMPARISON ==========")
# print(result["duplicate_comparison"])


# print("\n========== CHANGED VALUE COMPARISON ==========")
# print(result["value_comparison"])


# # ============================================================
# # 5. BASIC TEST ASSERTIONS
# # ============================================================

# assert result["status"] == "CHANGES_FOUND"

# assert "region" in result["column_comparison"]["added_columns"]

# assert result["row_comparison"]["difference"] == 1

# assert result["value_comparison"]["modified_records"] == 1

# assert result["value_comparison"]["changes"][0]["key"] == 1

# assert (
#     result["value_comparison"]["changes"][0]
#     ["changed_fields"]["sales"]["previous_value"]
#     == "1000"
# )

# assert (
#     result["value_comparison"]["changes"][0]
#     ["changed_fields"]["sales"]["current_value"]
#     == "1200"
# )

# print("\n========== ALL TESTS PASSED ==========")


# import pandas as pd

# from agent.dataset_agent import dataset_agent


# # Sample incoming sales dataset
# df = pd.DataFrame({
#     "customer_id": [1, 2, 3, 4],
#     "customer_name": [
#         "Amit",
#         "Rahul",
#         "Neha",
#         "Priya"
#     ],
#     "sales": [1000, 2000, 3000, 4000]
# })


# # Initial workflow state
# state = {
#     "source_type": "FILE_UPLOAD",
#     "source_name": "sales_test.csv",
#     "incoming_data": df,
#     "errors": []
# }


# # Execute Dataset Agent
# result = dataset_agent(state)


# print("\n========== DATASET AGENT TEST ==========")

# print(
#     "Identification Status:",
#     result.get("dataset_identification_status")
# )

# print(
#     "Dataset ID:",
#     result.get("dataset_id")
# )

# print(
#     "Dataset Name:",
#     result.get("dataset_name")
# )

# print(
#     "Profile Rows:",
#     result.get("profile_result", {}).get("total_rows")
# )

# print(
#     "Approval Required:",
#     result.get("approval_required")
# )

# print(
#     "Workflow Status:",
#     result.get("workflow_status")
# )

# print("\nErrors:", result.get("errors"))

# print("\n========================================")




# from agent.graph import run_workflow


# # ============================================================
# # INITIAL WORKFLOW STATE
# # ============================================================

# initial_state = {
#     # Input source
#     "source_type": "DATABRICKS_TABLE",
#     "source_name": "aa_dataset_tickets_multi_lang_5_2_50_version",

#     # Databricks table details
#     "catalog": "workspace",
#     "schema_name": "default",
#     "table_name": "aa_dataset_tickets_multi_lang_5_2_50_version",

#     # Ingestion settings
#     "batch_size": 1000,
#     "max_rows": 1000,

#     # Start the workflow from the ingestion agent
#     "next_agent": "INGESTION_AGENT",
#     "current_agent": "SUPERVISOR",
#     "workflow_status": "STARTED",

#     # Initial workflow collections
#     "messages": [],
#     "errors": [],
#     "findings": [],
#     "approval_requests": [],
#     "investigation_history": [],
#     "previous_findings": [],
#     "analyst_feedback": [],

#     # Approval safeguards
#     "approval_required": False,
#     "approval_status": "NOT_REQUIRED",
#     "issue_insertion_approved": False,
#     "approved_by": None,
# }


# # ============================================================
# # RUN COMPLETE MULTI-AGENT WORKFLOW
# # ============================================================

# print("\n" + "=" * 60)
# print("NEXUS DATA QUALITY - MULTI-AGENT WORKFLOW TEST")
# print("=" * 60)

# print("\nInput table:")
# print("workspace.default.aa_dataset_tickets_multi_lang_5_2_50_version")

# print("\nStarting workflow...\n")

# try:
#     final_state = run_workflow(initial_state)

#     print("\n" + "=" * 60)
#     print("WORKFLOW EXECUTION SUMMARY")
#     print("=" * 60)

#     fields_to_display = [
#         "workflow_status",
#         "current_agent",
#         "next_agent",
#         "ingestion_status",
#         "dataset_identification_status",
#         "dataset_id",
#         "dataset_name",
#         "mapping_approval_status",
#         "snapshot_status",
#         "validation_status",
#         "comparison_status",
#         "impact_status",
#         "report_status",
#         "issue_insertion_status",
#     ]

#     for field in fields_to_display:
#         print(f"{field}: {final_state.get(field, 'NOT SET')}")

#     print("\nTotal rows:", final_state.get("total_rows", "NOT SET"))
#     print("Total columns:", final_state.get("total_columns", "NOT SET"))

#     print("\nFindings:")
#     for finding in final_state.get("findings", []):
#         if hasattr(finding, "model_dump"):
#             print(finding.model_dump())
#         else:
#             print(finding)

#     print("\nAffected reports:")
#     for report in final_state.get("affected_reports", []):
#         print(report)

#     print("\nErrors:")
#     for error in final_state.get("errors", []):
#         print(error)

#     print("\nApproval requests:")
#     for request in final_state.get("approval_requests", []):
#         if hasattr(request, "model_dump"):
#             print(request.model_dump())
#         else:
#             print(request)

#     print("\n" + "=" * 60)
#     print("WORKFLOW TEST FINISHED")
#     print("=" * 60)

# except Exception as error:
#     print("\nWORKFLOW EXECUTION FAILED")
#     print("Error:", str(error))
#     raise



# import traceback

# from config.settings import (
#     databricks_host,
#     databricks_http_path,
#     databricks_tokken,
# )

# from pipeline.ingestion import get_connection


# def main():
#     print("=" * 60)
#     print("DATABRICKS CONNECTION DIAGNOSTIC")
#     print("=" * 60)

#     print("\n1. Configuration check")

#     print("Hostname configured:", bool(databricks_host))
#     print("HTTP path configured:", bool(databricks_http_path))
#     print("Token configured:", bool(databricks_tokken))

#     if databricks_host:
#         print("Hostname:", databricks_host)

#     if databricks_http_path:
#         print("HTTP path:", databricks_http_path)

#     print("\n2. Connecting to Databricks...")

#     connection = None
#     cursor = None

#     try:
#         connection = get_connection()
#         print("Connection object created successfully.")

#         print("\n3. Testing SQL execution...")

#         cursor = connection.cursor()
#         cursor.execute("SELECT 1 AS test_value")

#         result = cursor.fetchall()

#         print("SQL execution successful.")
#         print("Query result:", result)

#         print("\nDATABRICKS CONNECTION TEST: PASSED")

#     except Exception as error:
#         print("\nDATABRICKS CONNECTION TEST: FAILED")
#         print("Error:", repr(error))
#         print("\nFull traceback:")
#         traceback.print_exc()

#     finally:
#         if cursor is not None:
#             cursor.close()

#         if connection is not None:
#             connection.close()


# if __name__ == "__main__":

#     main()




import json
import traceback
from datetime import datetime
from pathlib import Path

from agent.ingestion_agent import ingestion_agent
from agent.dataset_agent import dataset_agent
from agent.schema_mapping_agent import schema_mapping_agent
from agent.quality_agent import quality_agent
from agent.comparison_agent import comparison_agent
from agent.impact_agent import impact_agent
from agent.report_agent import report_agent


# ============================================================
# CONFIGURATION
# ============================================================

SOURCE_TYPE = "DATABRICKS_TABLE"

SOURCE_TABLE = "aa_dataset_tickets_multi_lang_5_2_50_version"

# Your copied table is in dragonball.vegeta
CATALOG = "dragonball"
SCHEMA = "vegeta"

REPORT_FOLDER = Path("reports")


# ============================================================
# INITIAL WORKFLOW STATE
# ============================================================

def create_initial_state():

    return {
        "source_type": SOURCE_TYPE,
        "source_name": SOURCE_TABLE,
        "table_name": SOURCE_TABLE,
        "catalog": CATALOG,
        "schema_name": SCHEMA,

        "next_agent": "INGESTION_AGENT",
        "current_agent": None,

        "workflow_status": "STARTED",
        "errors": [],

        "findings": [],
        "impact_results": [],
        "affected_reports": [],

        "report_dependencies": [],
        "issue_records": [],

        "approval_required": False,
        "issue_insertion_approved": False,
    }


# ============================================================
# RUN ONE AGENT
# ============================================================

def run_agent(agent_name, agent_function, state):

    print("\n" + "=" * 65)
    print(f"RUNNING: {agent_name}")
    print("=" * 65)

    try:

        result = agent_function(state)

        if isinstance(result, dict):
            state.update(result)

        elif result is not None:
            print("Agent returned:", result)

        print(f"\n{agent_name} EXECUTION COMPLETED")

        print("Workflow status:", state.get("workflow_status"))
        print("Next agent:", state.get("next_agent"))

        if state.get("errors"):
            print("Current errors:", state["errors"])

        return state, True

    except Exception as error:

        error_message = f"{agent_name}: {str(error)}"

        print(f"\n{agent_name} FAILED")
        print(error_message)

        state.setdefault("errors", []).append(error_message)

        traceback.print_exc()

        return state, False


# ============================================================
# SAVE REPORT
# ============================================================

def save_report(state):

    REPORT_FOLDER.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    report_path = REPORT_FOLDER / f"data_quality_report_{timestamp}.md"

    report_result = state.get("report_result", {})

    markdown_report = None

    if isinstance(report_result, dict):

        markdown_report = (
            report_result.get("markdown_report")
            or report_result.get("report")
            or report_result.get("content")
        )

    elif isinstance(report_result, str):

        markdown_report = report_result

    if not markdown_report:

        markdown_report = f"""# Data Quality Workflow Report

**Dataset:** {SOURCE_TABLE}

**Execution time:** {datetime.now().isoformat()}

**Workflow status:** {state.get("workflow_status")}

## Workflow State

```json
{json.dumps(state, indent=2, default=str)}
```
"""

    report_path.write_text(
        str(markdown_report),
        encoding="utf-8"
    )

    print("\nREPORT SAVED SUCCESSFULLY")
    print("Report location:", report_path.resolve())

    return report_path


# ============================================================
# MAIN MULTI-AGENT WORKFLOW
# ============================================================

def main():

    print("\n" + "#" * 65)
    print("       DATA QUALITY MULTI-AGENT TESTING")
    print("#" * 65)

    print("\nDataset:", SOURCE_TABLE)
    print("Databricks location:", f"{CATALOG}.{SCHEMA}")

    state = create_initial_state()

    # --------------------------------------------------------
    # 1. INGESTION AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "INGESTION AGENT",
        ingestion_agent,
        state
    )

    if not success:
        print("\nStopping workflow because ingestion failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 2. DATASET IDENTIFICATION AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "DATASET AGENT",
        dataset_agent,
        state
    )

    if not success:
        print("\nStopping workflow because dataset identification failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 3. SCHEMA MAPPING AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "SCHEMA MAPPING AGENT",
        schema_mapping_agent,
        state
    )

    if not success:
        print("\nStopping workflow because schema mapping failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 4. QUALITY AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "QUALITY AGENT",
        quality_agent,
        state
    )

    if not success:
        print("\nStopping workflow because quality validation failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 5. COMPARISON AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "COMPARISON AGENT",
        comparison_agent,
        state
    )

    if not success:
        print("\nStopping workflow because comparison failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 6. IMPACT ANALYSIS AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "IMPACT AGENT",
        impact_agent,
        state
    )

    if not success:
        print("\nStopping workflow because impact analysis failed.")
        save_report(state)
        return state

    # --------------------------------------------------------
    # 7. REPORT AGENT
    # --------------------------------------------------------

    state, success = run_agent(
        "REPORT AGENT",
        report_agent,
        state
    )

    if not success:
        print("\nReport agent failed.")
    else:
        print("\nAll seven agents executed successfully.")

    # --------------------------------------------------------
    # SAVE FINAL REPORT
    # --------------------------------------------------------

    report_path = save_report(state)

    # --------------------------------------------------------
    # FINAL SUMMARY
    # --------------------------------------------------------

    print("\n" + "#" * 65)
    print("              FINAL WORKFLOW SUMMARY")
    print("#" * 65)

    print("Dataset:", SOURCE_TABLE)
    print("Workflow status:", state.get("workflow_status"))
    print("Ingestion status:", state.get("ingestion_status"))
    print("Report status:", state.get("report_status"))
    print("Total findings:", len(state.get("findings", [])))
    print("Affected reports:", len(state.get("affected_reports", [])))
    print("Errors:", len(state.get("errors", [])))
    print("Report:", report_path.resolve())

    if state.get("errors"):
        print("\nWORKFLOW ERRORS:")
        for error in state["errors"]:
            print("-", error)

    print("\nTEST EXECUTION FINISHED")

    return state


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    final_state = main()
