# DATA QUALITY FINDINGS REPORT

Generated At: 2026-12-08T19:23:54.311231+00:00

## 1. Dataset Information

- **dataset_name:** Gold Ticket Summary
- **dataset_id:** c1373893-ee5e-4337-b8b7-7a1e649c1d37
- **total_rows:** 238
- **total_columns:** 5
- **total_nulls:** 0
- **duplicate_rows:** 0
- **validation_status:** PASSED
- **comparison_status:** FIRST_SNAPSHOT
- **impact_status:** SKIPPED_INITIAL_BASELINE
- **added_records:** None
- **removed_records:** None
- **modified_records:** None
- **changed_columns_count:** 0
- **affected_reports_count:** 0

## 2. Data Quality Results

```text
{'null_check': {'snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'total_rows': 238, 'null_results': [{'column_name': 'language', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'priority', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'queue', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'total_tickets', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'type', 'null_count': 0, 'null_percentage': 0.0}], 'has_null_values': False}, 'duplicate_check': {'snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'total_rows': 238, 'duplicate_count': 0, 'has_duplicates': False}, 'schema_check': {'status': 'SKIPPED', 'message': 'No previous approved snapshot is available for schema comparison.'}, 'datatype_check': {'status': 'SKIPPED', 'message': 'No previous approved snapshot is available for data type comparison.'}, 'value_validation': {'status': 'SKIPPED', 'message': 'Previous approved schema or confirmed column mappings are unavailable.'}, 'mapping_validation': {'status': 'ISSUES_FOUND', 'dataset_id': 'c1373893-ee5e-4337-b8b7-7a1e649c1d37', 'total_incoming_columns': 5, 'total_previous_columns': 5, 'confirmed_mapping_count': 5, 'renamed_column_count': 0, 'unchanged_column_count': 0, 'added_column_count': 0, 'missing_column_count': 0, 'type_change_count': 5, 'incompatible_type_change_count': 5, 'review_required_count': 0, 'renamed_columns': [], 'unchanged_columns': [], 'added_columns': [], 'missing_columns': [], 'type_changes': [{'incoming_column': 'queue', 'previous_column': 'queue', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'priority', 'previous_column': 'priority', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'language', 'previous_column': 'language', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'type', 'previous_column': 'type', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'total_tickets', 'previous_column': 'total_tickets', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'int64', 'compatible': False}], 'incompatible_type_changes': [{'incoming_column': 'queue', 'previous_column': 'queue', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'priority', 'previous_column': 'priority', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'language', 'previous_column': 'language', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'type', 'previous_column': 'type', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}, {'incoming_column': 'total_tickets', 'previous_column': 'total_tickets', 'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'int64', 'compatible': False}], 'compatible_type_changes': [], 'review_mappings': [], 'confirmed_mappings': [{'incoming_column': 'queue', 'previous_column': 'queue', 'mapping_status': 'AUTO_MATCH', 'type_comparison': {'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}}, {'incoming_column': 'priority', 'previous_column': 'priority', 'mapping_status': 'AUTO_MATCH', 'type_comparison': {'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}}, {'incoming_column': 'language', 'previous_column': 'language', 'mapping_status': 'AUTO_MATCH', 'type_comparison': {'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}}, {'incoming_column': 'type', 'previous_column': 'type', 'mapping_status': 'AUTO_MATCH', 'type_comparison': {'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'str', 'compatible': False}}, {'incoming_column': 'total_tickets', 'previous_column': 'total_tickets', 'mapping_status': 'AUTO_MATCH', 'type_comparison': {'status': 'TYPE_CHANGED_INCOMPATIBLE', 'previous_type': 'unknown', 'incoming_type': 'int64', 'compatible': False}}], 'duplicate_incoming_columns': [], 'duplicate_previous_columns': [], 'message': 'Schema changes or mapping decisions require attention'}, 'overall_status': 'PASSED', 'total_checks': 2, 'passed_checks': 2, 'failed_checks': 0, 'warning_checks': 0}
```

## 3. Findings

### Finding 1: NULL_VALUE_CHECK
- **Status:** PASSED
- **Message:** No null values were found.
- **Details:** {'snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'total_rows': 238, 'null_results': [{'column_name': 'language', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'priority', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'queue', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'total_tickets', 'null_count': 0, 'null_percentage': 0.0}, {'column_name': 'type', 'null_count': 0, 'null_percentage': 0.0}], 'has_null_values': False}

### Finding 2: DUPLICATE_CHECK
- **Status:** PASSED
- **Message:** No duplicate records were found.
- **Details:** {'snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'total_rows': 238, 'duplicate_count': 0, 'has_duplicates': False}

### Finding 3: INITIAL_SNAPSHOT
- **Status:** WARNING
- **Message:** Initial dataset version recorded. Future versions will be compared against an approved baseline.
- **Details:** {'status': 'FIRST_SNAPSHOT', 'message': 'This is the first snapshot of the dataset. There is no previous approved snapshot available for comparison.', 'dataset_id': 'c1373893-ee5e-4337-b8b7-7a1e649c1d37', 'current_snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'source_table': 'gold_ticket_summary'}

### Finding 4: INITIAL_BASELINE
- **Status:** INFO
- **Message:** This is the first snapshot of the dataset. Impact analysis was skipped because no previous approved snapshot exists.
- **Details:** {'dataset_id': 'c1373893-ee5e-4337-b8b7-7a1e649c1d37', 'dataset_name': 'Gold Ticket Summary', 'current_snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc'}

## 4. Snapshot Comparison

```text
{'status': 'FIRST_SNAPSHOT', 'message': 'This is the first snapshot of the dataset. There is no previous approved snapshot available for comparison.', 'dataset_id': 'c1373893-ee5e-4337-b8b7-7a1e649c1d37', 'current_snapshot_id': 'f05c6442-bdc3-401e-8afa-8b666d84adcc', 'source_table': 'gold_ticket_summary'}
```

## 5. Impact Analysis

- **Changed Columns:** []
- **Record Comparison:** {'status': 'SKIPPED', 'message': 'No previous approved snapshot exists for record-level comparison.'}

## 6. Affected Reports

No affected reports were identified, or report dependencies were unavailable.

## 7. Errors

No workflow errors recorded.

---
This report contains the results available in the workflow state at generation time.