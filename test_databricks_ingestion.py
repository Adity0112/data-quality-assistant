
# from agent.ingestion_agent import ingestion_agent


# def main():
#     print("=" * 60)
#     print("DATABRICKS INGESTION AGENT TEST")
#     print("=" * 60)

#     # Initial state passed to the Ingestion Agent
#     initial_state = {
#         "source_type": "DATABRICKS_TABLE",
#         "source_name": "aa_dataset_tickets_multi_lang_5_2_50_version",
#         "table_name": "aa_dataset_tickets_multi_lang_5_2_50_version",
#         "catalog": "workspace",
#         "schema_name": "default",

#         "batch_size": 5000,

#         # First test only 1,000 rows to limit memory usage.
#         # After successful testing, we can test the full table.
#         "max_rows": 1000,

#         "next_agent": "INGESTION_AGENT",
#         "workflow_status": "STARTED",
#         "errors": [],
#     }

#     print("\nStarting Ingestion Agent...\n")

#     try:
#         result = ingestion_agent(initial_state)

#         print("\n" + "=" * 60)
#         print("INGESTION TEST RESULT")
#         print("=" * 60)

#         print("Workflow status:", result.get("workflow_status"))
#         print("Ingestion status:", result.get("ingestion_status"))
#         print("Current agent:", result.get("current_agent"))
#         print("Next agent:", result.get("next_agent"))
#         print("Total rows:", result.get("total_rows"))
#         print("Total columns:", result.get("total_columns"))

#         data = result.get("incoming_data")

#         if data is not None:
#             print("\nData shape:", data.shape)
#             print("\nFirst 5 rows:")
#             print(data.head())

#         print("\nDetected schema:")
#         for column in result.get("incoming_schema", []):
#             print(column)

#         print("\nErrors:")
#         for error in result.get("errors", []):
#             print(error)

#         if result.get("ingestion_status") == "SUCCESS":
#             print("\nINGESTION AGENT TEST: PASSED")
#         else:
#             print("\nINGESTION AGENT TEST: FAILED")

#     except Exception as error:
#         print("\nTEST EXECUTION ERROR:", error)


# if __name__ == "__main__":
#     main()

# ----------------------------------------------------------------------------------------->







# from agent.ingestion_agent import ingestion_agent
# from agent.dataset_agent import dataset_agent


# def main():

#     print("=" * 65)
#     print("INGESTION + DATASET AGENT TEST")
#     print("=" * 65)

#     # ------------------------------------------
#     # STEP 1: INITIAL WORKFLOW STATE
#     # ------------------------------------------

#     initial_state = {
#         "source_type": "DATABRICKS_TABLE",
#         "source_name": "aa_dataset_tickets_multi_lang_5_2_50_version",
#         "table_name": "aa_dataset_tickets_multi_lang_5_2_50_version",
#         "catalog": "workspace",
#         "schema_name": "default",
#         "batch_size": 5000,
#         "max_rows": 1000,
#         "next_agent": "INGESTION_AGENT",
#         "workflow_status": "STARTED",
#         "errors": [],
#     }

#     # ------------------------------------------
#     # STEP 2: RUN INGESTION AGENT
#     # ------------------------------------------

#     print("\n\nSTEP 1: RUNNING INGESTION AGENT")

#     ingestion_result = ingestion_agent(initial_state)

#     if ingestion_result.get("ingestion_status") != "SUCCESS":
#         print("\nINGESTION FAILED.")
#         print(ingestion_result.get("errors", []))
#         return

#     print("\nINGESTION SUCCESSFUL")
#     print("Rows:", ingestion_result.get("total_rows"))
#     print("Columns:", ingestion_result.get("total_columns"))

#     # ------------------------------------------
#     # STEP 3: PASS RESULT TO DATASET AGENT
#     # ------------------------------------------

#     print("\n\nSTEP 2: RUNNING DATASET AGENT")

#     # Merge the initial state with ingestion results.
#     dataset_input_state = {
#         **initial_state,
#         **ingestion_result,
#     }

#     dataset_result = dataset_agent(dataset_input_state)

#     # ------------------------------------------
#     # STEP 4: DISPLAY DATASET AGENT RESULT
#     # ------------------------------------------

#     print("\n" + "=" * 65)
#     print("DATASET AGENT TEST RESULT")
#     print("=" * 65)

#     print(
#         "Identification status:",
#         dataset_result.get("dataset_identification_status")
#     )

#     print("Dataset ID:", dataset_result.get("dataset_id"))
#     print("Dataset name:", dataset_result.get("dataset_name"))
#     print("Is new dataset:", dataset_result.get("is_new_dataset"))

#     print(
#         "Approval required:",
#         dataset_result.get("approval_required")
#     )

#     print("Approval type:", dataset_result.get("approval_type"))
#     print("Approval status:", dataset_result.get("approval_status"))

#     print("Current agent:", dataset_result.get("current_agent"))
#     print("Next agent:", dataset_result.get("next_agent"))
#     print("Workflow status:", dataset_result.get("workflow_status"))

#     # ------------------------------------------
#     # STEP 5: CHECK STANDARDIZED DATA
#     # ------------------------------------------

#     standardized_data = dataset_result.get("standardized_data")

#     if standardized_data is not None:
#         print("\nStandardized data shape:", standardized_data.shape)

#         print("\nStandardized data preview:")
#         print(standardized_data.head())

#     # ------------------------------------------
#     # STEP 6: CHECK PROFILE
#     # ------------------------------------------

#     profile = dataset_result.get("profile_result")

#     if profile:
#         print("\nDataset profile generated successfully.")

#         if isinstance(profile, dict):
#             print("Profile keys:", list(profile.keys()))

#     # ------------------------------------------
#     # STEP 7: CHECK APPROVAL REQUESTS
#     # ------------------------------------------

#     approval_requests = dataset_result.get("approval_requests", [])

#     if approval_requests:
#         print("\nApproval requests:")

#         for request in approval_requests:
#             if hasattr(request, "model_dump"):
#                 print(request.model_dump())
#             else:
#                 print(request)

#     # ------------------------------------------
#     # STEP 8: CHECK ERRORS
#     # ------------------------------------------

#     print("\nErrors:")

#     errors = dataset_result.get("errors", [])

#     if errors:
#         for error in errors:
#             print(error)
#     else:
#         print("No errors.")

#     # ------------------------------------------
#     # FINAL RESULT
#     # ------------------------------------------

#     print("\n" + "=" * 65)

#     if dataset_result.get("dataset_identification_status") == "IDENTIFIED":
#         print("DATASET AGENT TEST: PASSED")
#         print("Next agent:", dataset_result.get("next_agent"))

#     elif dataset_result.get("dataset_identification_status") == "REVIEW_REQUIRED":
#         print("DATASET AGENT TEST: PASSED")
#         print("Analyst confirmation is required.")

#     else:
#         print("DATASET AGENT TEST: FAILED")

#     print("=" * 65)


# if __name__ == "__main__":
#     main()




# import tempfile
# from pathlib import Path

# import pandas as pd

# import pipeline.mapping_approval as mapping_approval

# from agent.schema_mapping_agent import schema_mapping_agent


# def print_result(test_name, result):
#     print("\n" + "=" * 65)
#     print(test_name)
#     print("=" * 65)

#     print("Workflow status:", result.get("workflow_status"))
#     print("Mapping status:", result.get("mapping_approval_status"))
#     print("Approval required:", result.get("approval_required"))
#     print("Next agent:", result.get("next_agent"))

#     if result.get("mapping_result"):
#         print("\nMappings:")

#         for mapping in result["mapping_result"].get("mappings", []):
#             print(
#                 mapping["incoming_column"],
#                 "->",
#                 mapping["previous_column"],
#                 "|",
#                 mapping["status"]
#             )

#     if result.get("normalization_result"):
#         print(
#             "\nSchema validation:",
#             result["normalization_result"].get("status")
#         )

#     if result.get("errors"):
#         print("Errors:", result["errors"])


# def main():

#     # Use a temporary registry.
#     # The real data/mapping_registry.json will not be changed.
#     with tempfile.TemporaryDirectory() as temp_dir:

#         mapping_approval.REGISTRY_PATH = (
#             Path(temp_dir) / "test_mapping_registry.json"
#         )

#         dataset_id = "TEST_DATASET_001"

#         # Previous approved schema
#         approved_schema = [
#             {
#                 "original_name": "customer_id",
#                 "data_type": "int64",
#                 "sample_values": [101, 102, 103]
#             },
#             {
#                 "original_name": "customer_name",
#                 "data_type": "object",
#                 "sample_values": ["Amit", "Rahul", "Neha"]
#             },
#             {
#                 "original_name": "amount",
#                 "data_type": "float64",
#                 "sample_values": [100.5, 200.5, 300.5]
#             }
#         ]

#         # ------------------------------------------------
#         # TEST 1: FIRST SNAPSHOT
#         # ------------------------------------------------

#         print("\nTEST 1: FIRST SNAPSHOT BASELINE")

#         state = {
#             "dataset_id": dataset_id,
#             "incoming_data": pd.DataFrame({
#                 "customer_id": [101, 102],
#                 "customer_name": ["Amit", "Rahul"],
#                 "amount": [100.5, 200.5]
#             }),
#             "incoming_schema": [],
#             "previous_approved_schema": None
#         }

#         result = schema_mapping_agent(state)

#         print_result("FIRST SNAPSHOT RESULT", result)

#         assert result["workflow_status"] == "WAITING_FOR_APPROVAL"
#         assert result["approval_type"] == "FIRST_SNAPSHOT_BASELINE"

#         print("TEST 1 PASSED")

#         # ------------------------------------------------
#         # TEST 2: EXACT COLUMN MATCHING
#         # ------------------------------------------------

#         print("\nTEST 2: EXACT COLUMN MATCHING")

#         incoming_data = pd.DataFrame({
#             "customer_id": [101, 102, 103],
#             "customer_name": ["Amit", "Rahul", "Neha"],
#             "amount": [100.5, 200.5, 300.5]
#         })

#         state = {
#             "dataset_id": dataset_id,
#             "incoming_data": incoming_data,
#             "incoming_schema": [
#                 {
#                     "original_name": "customer_id",
#                     "data_type": "int64",
#                     "sample_values": [101, 102, 103]
#                 },
#                 {
#                     "original_name": "customer_name",
#                     "data_type": "object",
#                     "sample_values": ["Amit", "Rahul", "Neha"]
#                 },
#                 {
#                     "original_name": "amount",
#                     "data_type": "float64",
#                     "sample_values": [100.5, 200.5, 300.5]
#                 }
#             ],
#             "previous_approved_schema": approved_schema
#         }

#         result = schema_mapping_agent(state)

#         print_result("EXACT MATCH RESULT", result)

#         assert result["workflow_status"] == "IN_PROGRESS"
#         assert result["next_agent"] == "QUALITY_AGENT"
#         assert result["approval_required"] is False

#         # Confirm that the original DataFrame was not modified.
#         assert result["standardized_data"] is incoming_data
#         assert list(incoming_data.columns) == [
#             "customer_id",
#             "customer_name",
#             "amount"
#         ]

#         print("TEST 2 PASSED")

#         # ------------------------------------------------
#         # TEST 3: TYPE MISMATCH REQUIRES REVIEW
#         # ------------------------------------------------

#         print("\nTEST 3: TYPE MISMATCH")

#         state = {
#             "dataset_id": dataset_id,
#             "incoming_data": pd.DataFrame({
#                 "customer_id": [101, 102],
#                 "customer_name": ["Amit", "Rahul"],
#                 "amount": ["100.5", "200.5"]
#             }),
#             "incoming_schema": [
#                 {
#                     "original_name": "customer_id",
#                     "data_type": "int64",
#                     "sample_values": [101, 102]
#                 },
#                 {
#                     "original_name": "customer_name",
#                     "data_type": "object",
#                     "sample_values": ["Amit", "Rahul"]
#                 },
#                 {
#                     "original_name": "amount",
#                     "data_type": "object",
#                     "sample_values": ["100.5", "200.5"]
#                 }
#             ],
#             "previous_approved_schema": approved_schema
#         }

#         result = schema_mapping_agent(state)

#         print_result("TYPE MISMATCH RESULT", result)

#         assert result["workflow_status"] == "WAITING_FOR_APPROVAL"
#         assert result["approval_type"] == "COLUMN_MAPPING"
#         assert result["approval_required"] is True
#         assert len(result["mapping_review_items"]) > 0

#         print("TEST 3 PASSED")

#         # ------------------------------------------------
#         # TEST 4: ANALYST APPROVES THE MAPPING
#         # ------------------------------------------------

#         print("\nTEST 4: ANALYST APPROVES MAPPING")

#         state["mapping_approval_decisions"] = [
#             {
#                 "incoming_column": "amount",
#                 "previous_column": "amount",
#                 "decision": "APPROVED",
#                 "analyst": "Test Analyst",
#                 "confidence": 0.80
#             }
#         ]

#         result = schema_mapping_agent(state)

#         print_result("APPROVED MAPPING RESULT", result)

#         assert result["workflow_status"] == "IN_PROGRESS"
#         assert result["approval_required"] is False

#         # The mapping is approved, but the type mismatch
#         # must still be reported by schema validation.
#         assert (
#             result["normalization_result"]["status"]
#             == "ISSUES_FOUND"
#         )

#         print("TEST 4 PASSED")

#         # ------------------------------------------------
#         # TEST 5: VERIFY APPROVAL WAS SAVED
#         # ------------------------------------------------

#         print("\nTEST 5: VERIFY SAVED APPROVAL")

#         saved_mappings = mapping_approval.get_approved_mappings(
#             dataset_id
#         )

#         print("Saved mappings:", saved_mappings)

#         assert any(
#             item["incoming_column"] == "amount"
#             and item["previous_column"] == "amount"
#             for item in saved_mappings
#         )

#         print("TEST 5 PASSED")

#         # ------------------------------------------------
#         # FINAL RESULT
#         # ------------------------------------------------

#         print("\n" + "=" * 65)
#         print("SCHEMA MAPPING AGENT TEST SUMMARY")
#         print("=" * 65)

#         print("TEST 1: FIRST SNAPSHOT BASELINE - PASSED")
#         print("TEST 2: EXACT COLUMN MATCHING - PASSED")
#         print("TEST 3: TYPE MISMATCH REVIEW - PASSED")
#         print("TEST 4: ANALYST APPROVAL - PASSED")
#         print("TEST 5: SAVED APPROVAL VERIFICATION - PASSED")

#         print("\nALL SCHEMA MAPPING TESTS PASSED")


# if __name__ == "__main__":
#     main()



# from pprint import pprint

# from agent.comparison_agent import comparison_agent


# # Existing Databricks snapshots
# PREVIOUS_SNAPSHOT_ID = (
#     "32eaef59-e829-4c6f-9333-377f99772ed5"
# )

# CURRENT_SNAPSHOT_ID = (
#     "d22d203e-2719-457c-9702-1a540fcf159d"
# )


# # Initial workflow state
# state = {
#     "dataset_id": "TEST_TICKET_DATASET",

#     "previous_approved_snapshot_id": (
#         PREVIOUS_SNAPSHOT_ID
#     ),

#     "current_snapshot_id": (
#         CURRENT_SNAPSHOT_ID
#     ),

#     "approved_business_key": None,

#     "approval_status": "NOT_REQUIRED"
# }


# print("\n========== COMPARISON AGENT TEST ==========\n")

# result = comparison_agent(state)

# print("\n========== COMPLETE RESULT ==========\n")
# pprint(result)

# print("\n========== TEST SUMMARY ==========\n")

# print("Workflow Status:", result.get("workflow_status"))
# print("Comparison Status:", result.get("comparison_status"))
# print("Current Agent:", result.get("current_agent"))
# print("Next Agent:", result.get("next_agent"))

# print(
#     "Approval Required:",
#     result.get("approval_required")
# )

# print(
#     "Approval Type:",
#     result.get("approval_type")
# )

# if result.get("errors"):
#     print("\nErrors:")
#     pprint(result["errors"])

# print("\n========== COMPARISON AGENT TEST COMPLETED ==========")



from pprint import pprint

from agent.impact_agent import impact_agent


PREVIOUS_SNAPSHOT_ID = (
    "32eaef59-e829-4c6f-9333-377f99772ed5"
)

CURRENT_SNAPSHOT_ID = (
    "d22d203e-2719-457c-9702-1a540fcf159d"
)


state = {
    "dataset_id": "TEST_TICKET_DATASET",

    "dataset_name": (
        "aa_dataset_tickets_multi_lang_5_2_50_version"
    ),

    "previous_approved_snapshot_id": (
        PREVIOUS_SNAPSHOT_ID
    ),

    "current_snapshot_id": (
        CURRENT_SNAPSHOT_ID
    ),

    "approved_business_key": None,

    "report_dependencies": None,

    "findings": [],

    "approval_status": "NOT_REQUIRED"
}


print("\n========== IMPACT AGENT TEST ==========\n")

result = impact_agent(state)

print("\n========== COMPLETE RESULT ==========\n")
pprint(result)

print("\n========== TEST SUMMARY ==========\n")

print("Workflow Status:", result.get("workflow_status"))
print("Impact Status:", result.get("impact_status"))
print("Current Agent:", result.get("current_agent"))
print("Next Agent:", result.get("next_agent"))

print(
    "Approval Required:",
    result.get("approval_required")
)

print(
    "Approval Type:",
    result.get("approval_type")
)

if result.get("errors"):
    print("\nErrors:")
    pprint(result["errors"])

print("\n========== IMPACT AGENT TEST COMPLETED ==========")
