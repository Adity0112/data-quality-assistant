"""
Offline tests: no Databricks connection and no token needed.

Run:  python -m unittest discover -s tests -v
"""

import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import pandas as pd

from pipeline.schema_similarity import compare_schemas
from pipeline.dataset_matcher import find_candidate_datasets
from pipeline import file_loader


APPROVED = {
    "ticket_id": "bigint", "customer_name": "string",
    "status": "string", "amount": "double", "created_at": "timestamp",
}

DATASETS = [
    {"dataset_id": "D1", "dataset_name": "Tickets",
     "source_type": "DATABRICKS_TABLE", "source_name": "a.b.tickets_v1"},
    {"dataset_id": "D2", "dataset_name": "Orders",
     "source_type": "DATABRICKS_TABLE", "source_name": "a.b.orders"},
    {"dataset_id": "D3", "dataset_name": "NoApproval",
     "source_type": "DATABRICKS_TABLE", "source_name": "a.b.x"},
]

SCHEMAS = {
    "D1": APPROVED,
    "D2": {"order_id": "bigint", "sku": "string", "qty": "int"},
    "D3": None,
}


def candidates_for(incoming, threshold=0.20):
    return find_candidate_datasets(
        incoming, threshold=threshold,
        schema_loader=lambda dataset_id: SCHEMAS[dataset_id],
        dataset_loader=lambda: DATASETS,
    )


class SimilarityTests(unittest.TestCase):

    def test_same_structure_new_table_is_candidate(self):
        incoming = [{"column_name": c, "data_type": "string"} for c in APPROVED]
        result = candidates_for(incoming)
        self.assertEqual(result[0]["dataset_id"], "D1")
        self.assertEqual(result[0]["score"], 1.0)

    def test_renamed_missing_and_new_columns(self):
        incoming = {"ticket_id": "bigint", "Customer Name": "string",
                    "state": "string", "amount": "double", "region": "string"}
        r = compare_schemas(incoming, APPROVED)
        self.assertIn("region", r["incoming_only_columns"])
        self.assertIn("created_at", r["approved_only_columns"])
        self.assertGreaterEqual(r["score"], 0.2)

    def test_below_threshold_is_not_candidate(self):
        incoming = {"foo": "int", "bar": "int", "baz": "int",
                    "qux": "int", "ticket_id": "bigint", "zzz": "int",
                    "yyy": "int", "xxx": "int", "www": "int", "vvv": "int"}
        self.assertEqual(candidates_for(incoming, 0.20), [])

    def test_threshold_boundary_is_inclusive(self):
        # 1 match of 5 distinct columns = exactly 20%
        incoming = {"ticket_id": "bigint", "a1": "int", "b2": "int"}
        score = compare_schemas(incoming, {"ticket_id": "bigint",
                                           "c3": "int", "d4": "int"})["score"]
        self.assertAlmostEqual(score, 0.2)
        self.assertEqual(len(find_candidate_datasets(
            incoming, threshold=0.2,
            schema_loader=lambda i: {"ticket_id": "bigint", "c3": "int", "d4": "int"},
            dataset_loader=lambda: DATASETS[:1])), 1)

    def test_dataset_without_approved_schema_is_skipped(self):
        incoming = dict(APPROVED)
        ids = [c["dataset_id"] for c in candidates_for(incoming)]
        self.assertNotIn("D3", ids)


class FileLoaderTests(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.df = pd.DataFrame({
            "id": [1, 2, 3, 4, 5],
            "name": ["a", "b'c", None, "d\\e", "f"],
            "score": [1.5, 2.0, None, 4.0, 5.5],
        })

    def _write(self, name, writer):
        path = os.path.join(self.dir, name)
        writer(path)
        return path

    def _stage(self, path, chunk_rows=2):
        sql = []
        result = file_loader.stage_file_to_databricks(
            path, "t_stage", chunk_rows=chunk_rows,
            executor=sql.append, exists_check=lambda name: False)
        return result, sql

    def test_all_supported_file_formats_stage_all_rows(self):
        writers = {
            "f.csv": lambda p: self.df.to_csv(p, index=False),
            "f.tsv": lambda p: self.df.to_csv(p, index=False, sep="\t"),
            "f.txt": lambda p: self.df.to_csv(p, index=False, sep="|"),
            "f.json": lambda p: self.df.to_json(p, orient="records"),
            "f.parquet": lambda p: self.df.to_parquet(p),
            "f.xlsx": lambda p: self.df.to_excel(p, index=False),
            "f.xml": lambda p: self.df.to_xml(p, index=False),
        }
        for name, writer in writers.items():
            with self.subTest(file=name):
                result, sql = self._stage(self._write(name, writer))
                self.assertEqual(result["total_rows"], 5)
                self.assertTrue(sql[0].lstrip().startswith("CREATE TABLE"))
                self.assertTrue(all("INSERT INTO" in s for s in sql[1:]))

    def test_only_chunk_sized_inserts_and_escaping(self):
        path = self._write("g.csv", lambda p: self.df.to_csv(p, index=False))
        _, sql = self._stage(path, chunk_rows=2)
        self.assertEqual(len(sql), 1 + 3)            # create + 3 chunks
        joined = "\n".join(sql)
        self.assertIn("'b''c'", joined)               # quote escaped
        self.assertIn("'d\\\\e'", joined)             # backslash escaped
        self.assertIn("NULL", joined)

    def test_refuses_to_overwrite_existing_table(self):
        path = self._write("h.csv", lambda p: self.df.to_csv(p, index=False))
        with self.assertRaises(ValueError):
            file_loader.stage_file_to_databricks(
                path, "t_stage", executor=lambda q: None,
                exists_check=lambda name: True)

    def test_type_inference_across_chunks(self):
        path = self._write("i.csv", lambda p: pd.DataFrame(
            {"n": [1, 2, 3, 4], "m": [1, 2, 3.5, 4]}).to_csv(p, index=False))
        types = dict(file_loader.infer_column_types(path, chunk_rows=2))
        self.assertEqual(types["n"], "BIGINT")
        self.assertEqual(types["m"], "DOUBLE")


class AgentFlowTests(unittest.TestCase):

    def setUp(self):
        import agent.dataset_agent as da
        self.da = da
        self.state = {
            "source_type": "DATABRICKS_TABLE",
            "source_name": "tickets_v2", "table_name": "tickets_v2",
            "data_ref": "`a`.`b`.`tickets_v2`",
            "incoming_schema": [{"column_name": c, "data_type": "string"}
                                for c in APPROVED],
            "profile_result": {}, "total_rows": 10, "total_columns": 5,
            "catalog": "dragonball", "schema_name": "vegeta",
        }

    def _patch(self, **extra):
        patches = [
            mock.patch.object(self.da, "get_dataset_by_source", return_value=None),
            mock.patch.object(self.da, "find_candidate_datasets",
                              side_effect=lambda s, threshold=None: candidates_for(s)),
        ]
        for name, value in extra.items():
            patches.append(mock.patch.object(self.da, name, value))
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_same_type_data_is_offered_candidate_and_waits_for_analyst(self):
        self._patch(assign_source_to_dataset=mock.Mock())
        result = self.da.dataset_agent(self.state)
        self.assertEqual(result["workflow_status"], "WAITING_FOR_APPROVAL")
        self.assertEqual(result["approval_type"], "DATASET_IDENTIFICATION")
        self.assertEqual(result["schema_candidates"][0]["dataset_id"], "D1")
        self.assertNotIn("dataset_id", result)           # nothing assigned yet
        self.da.assign_source_to_dataset.assert_not_called()

    def test_assignment_happens_only_after_approval(self):
        assign = mock.Mock()
        self._patch(assign_source_to_dataset=assign,
                    identify_dataset_by_selection=lambda i: DATASETS[0])
        state = dict(self.state, approval_type="DATASET_IDENTIFICATION",
                     approval_status="APPROVED",
                     selected_option="ASSIGN_TO_EXISTING_DATASET",
                     assigned_dataset_id="D1", approved_by="analyst1",
                     selected_similarity=1.0)
        result = self.da.dataset_agent(state)
        assign.assert_called_once()
        self.assertEqual(result["dataset_id"], "D1")
        self.assertEqual(result["next_agent"], "SCHEMA_MAPPING_AGENT")

    def test_pending_approval_does_not_assign(self):
        assign = mock.Mock()
        self._patch(assign_source_to_dataset=assign)
        state = dict(self.state, approval_type="DATASET_IDENTIFICATION",
                     approval_status="PENDING",
                     selected_option="ASSIGN_TO_EXISTING_DATASET",
                     assigned_dataset_id="D1")
        result = self.da.dataset_agent(state)
        assign.assert_not_called()
        self.assertEqual(result["workflow_status"], "WAITING_FOR_APPROVAL")


class HumanReviewTests(unittest.TestCase):

    def test_column_mapping_decisions_match_schema_mapping_agent_format(self):
        import agent.human_review_agent as hr
        state = {"workflow_status": "WAITING_FOR_APPROVAL",
                 "approval_type": "COLUMN_MAPPING",
                 "mapping_review_items": [
                     {"incoming_column": "cust", "suggested_previous_column": "customer",
                      "confidence": 0.7},
                     {"incoming_column": "st", "suggested_previous_column": "status",
                      "confidence": 0.6}]}
        answers = iter(["alice", "yes", "no"])
        with mock.patch("builtins.input", lambda *a: next(answers)):
            out = hr.human_review_agent(state)
        decisions = out["mapping_approval_decisions"]
        self.assertEqual([d["decision"] for d in decisions], ["APPROVED", "REJECTED"])
        self.assertTrue(all(d["analyst"] == "alice" for d in decisions))
        self.assertEqual(out["next_agent"], "SCHEMA_MAPPING_AGENT")

    def test_initial_schema_approval_marks_snapshot_approved(self):
        import agent.human_review_agent as hr
        state = {"workflow_status": "WAITING_FOR_APPROVAL",
                 "approval_type": "INITIAL_SCHEMA_APPROVAL",
                 "current_snapshot_id": "S1",
                 "standardized_schema": [{"column_name": "a", "data_type": "int"}]}
        answers = iter(["alice", "yes"])
        with mock.patch("builtins.input", lambda *a: next(answers)), \
             mock.patch("pipeline.snapshot_manager.update_snapshot_approval") as upd:
            out = hr.human_review_agent(state)
        upd.assert_called_once_with("S1", "APPROVED")
        self.assertEqual(out["approval_status"], "APPROVED")


class ConfigTests(unittest.TestCase):

    def test_catalog_schema_defaults_and_no_old_values(self):
        os.environ.pop("CATALOG_NAME", None)
        os.environ.pop("SCHEMA_NAME", None)
        import config.settings as s
        self.assertEqual(s.SCHEMA_SIMILARITY_THRESHOLD, 0.20)
        root = os.path.dirname(os.path.dirname(__file__))
        for folder, _, files in os.walk(root):
            for f in files:
                if f.endswith(".py") and "tests" not in folder:
                    text = open(os.path.join(folder, f), encoding="utf-8").read()
                    self.assertNotIn("aditya", text, f)
                    self.assertNotIn("BATCH_SIZE", text, f)


if __name__ == "__main__":
    unittest.main()
