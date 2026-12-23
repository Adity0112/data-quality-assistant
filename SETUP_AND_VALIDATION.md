# NEXUS AI – setup and validation

## 1. Setup
```
python -m venv .venv
.venv\Scripts\activate            (Windows)   |   source .venv/bin/activate
pip install -r requirements.txt
```
Create `.env` in the project root (never share or commit it):
```
DATABRICKS_HOST=...
DATABRICKS_HTTP_PATH=...
DATABRICKS_TOKEN=...
CATALOG_NAME=dragonball
SCHEMA_NAME=vegeta
# optional
SCHEMA_SIMILARITY_THRESHOLD=0.20
FILE_LOAD_CHUNK_ROWS=2000
```

## 2. Checks that need NO Databricks (already run: 15 tests pass)
```
python -m unittest discover -s tests -v
python -m compileall -q .
```

## 3. Checks that need your live workspace
1. `python test_connection.py` – connection works, catalog/schema are dragonball.vegeta.
2. `python main.py`, choose **1 (Databricks table)**, pick a table.
3. Run a second table with the same structure: the Dataset Agent should list
   the first dataset as a candidate with a similarity %, and wait for you.
4. Choose **2 (Local file)** with a .csv/.xlsx/.json/.parquet/.tsv/.txt/.xml file.
   You are asked before the file is loaded into a new Databricks table.

## 4. Important: candidates need an APPROVED snapshot
Schema comparison uses each dataset's latest APPROVED snapshot.
Datasets created by the OLD code only have PENDING_APPROVAL snapshots
(the old code never approved any), so they show no candidates until you
approve one. To approve an existing snapshot as an analyst action:
```
python -c "from pipeline.snapshot_manager import approve_snapshot; print(approve_snapshot('<snapshot_id>'))"
```
New runs approve the first snapshot through the INITIAL_SCHEMA_APPROVAL
prompt, and later runs offer "approve snapshot as new baseline" at the end.

## 5. Analyst approvals in the workflow
dataset assignment / new registration, loading a file into Databricks,
first baseline, initial schema, each ambiguous column mapping, business key,
issue insertion, and promoting a snapshot to baseline.

## 6. Known limits
- Local file ingestion still reads the file once for its schema/profile
  (existing behaviour); loading into Databricks is chunked.
- Excel, XML and single-array JSON cannot be streamed by pandas: they are
  read once, then inserted in chunks.
- `pipeline/impact_analyzer.py` `analyze_snapshot_impact` still downloads two
  snapshots into pandas. The Impact Agent should be checked/ported to SQL
  next; it was not changed.
- Everything touching Databricks (SQL, MERGE, column-mapping table properties,
  approvals) is untested against a live workspace.
