import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from contextlib import closing

import capacity_evidence as evidence


WORK = dict(rate=10, payload_bytes=256, warmup=5, duration=30, checkpoint=5, seed=1,
            partitions=1, workers=1, profile="steady", skew="uniform")


class Cursor:
    def __init__(self, rows):
        self.rows = iter(rows)

    def fetchmany(self, count):
        import itertools
        return list(itertools.islice(self.rows, count))


def rows(work=WORK):
    for index in range(evidence.validate_workload(work)):
        prefix = f"seed={work['seed']};event={index};"
        yield ["capacity-test", f"event-{index}", "p0", index, prefix + "x" * (work['payload_bytes'] - len(prefix))]


class EvidenceTests(unittest.TestCase):
    def test_independent_literal_distribution_and_bounds(self):
        work = WORK | {"warmup": 0, "duration": 10, "partitions": 10, "skew": "hot"}
        truth = list(evidence.expected(work))
        self.assertEqual([sum(row[1] == f"p{part}" for row in truth) for part in range(10)],
                         [80, 3, 3, 2, 2, 2, 2, 2, 2, 2])
        for bad in ({"rate": True}, {"workers": 3}, {"duration": 301}, {"rate": 2147483648}):
            with self.assertRaises(ValueError):
                evidence.validate_workload(WORK | bad)

    def test_high_demand_is_admitted_under_independent_data_budgets(self):
        work = WORK | dict(rate=100000, duration=60, max_records=300000, max_payload_bytes=1024**3)
        self.assertEqual(evidence.validate_workload(work), 300000)
        self.assertEqual(evidence.demand_budget(work)["requestedEvents"], 6500000)
        self.assertEqual(evidence.validate_workload(work | dict(rate=2147483647, profile="burst")), 300000)
        self.assertEqual(evidence.validate_workload(work | dict(max_payload_bytes=2560)), 10)

    def test_full_large_reconciliation_duplicates_late_and_corruption(self):
        work = WORK | {"rate": 100, "warmup": 0, "duration": 30}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence.prepare_truth(root / "truth.db", work)
            original = list(rows(work))
            evidence.export_snapshot(Cursor(original[:-1]), root / "initial", {}, 3000)
            evidence.export_snapshot(Cursor(original + original[:1]), root / "final", {}, 3000)
            report = evidence.verify(root / "truth.db", work, "capacity-test",
                                     [root / "initial", root / "final"], root / "seen.db")
            self.assertEqual(report["snapshotReconciliation"], "MATCH")
            self.assertEqual(report["lateEvents"], 1)
            self.assertEqual(report["samples"][1]["duplicates"], 1)
            original[0][4] = "wrong"
            evidence.export_snapshot(Cursor(original), root / "corrupt", {}, 3000)
            report = evidence.verify(root / "truth.db", work, "capacity-test",
                                     [root / "corrupt", root / "final"], root / "seen2.db")
            self.assertEqual(report["snapshotReconciliation"], "FAIL")

    def test_overflow_partial_and_tampered_truth_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(ValueError):
                evidence.export_snapshot(Cursor(list(rows()) * 4), root / "overflow", {}, 350)
            self.assertFalse((root / "overflow/snapshot.json").exists())
            evidence.prepare_truth(root / "truth.db", WORK)
            with closing(sqlite3.connect(root / "truth.db")) as db:
                db.execute("UPDATE expected SET digest='wrong' WHERE offset=0")
                db.commit()
            with self.assertRaises(ValueError):
                evidence.verify(root / "truth.db", WORK, "capacity-test", [], root / "seen.db")

    def test_submitted_prefix_never_forgives_loss_corruption_or_unsubmitted_rows(self):
        for defect in (None, "missing", "corrupt", "unsubmitted"):
            with self.subTest(defect=defect), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                evidence.prepare_truth(root / "truth.db", WORK)
                observed = list(rows())[:100]
                if defect == "missing": observed.pop(0)
                if defect == "corrupt": observed[0][4] = "wrong"
                if defect == "unsubmitted": observed.append(list(rows())[100])
                for label in ("initial", "final"):
                    evidence.export_snapshot(Cursor(observed), root / label, {}, 350)
                report = evidence.verify(root / "truth.db", WORK, "capacity-test",
                                         [root / "initial", root / "final"], root / "seen.db", 100)
                self.assertEqual(report["snapshotReconciliation"], "FAIL")
                self.assertEqual(report["submittedDelivery"]["state"], "MATCH" if defect is None else "FAIL")
                self.assertEqual(report["submittedDelivery"]["unofferedPlannedEvents"], 250)

    def test_missing_reordered_and_hash_changed_parts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            evidence.export_snapshot(Cursor(rows()), root / "sample", {}, 350)
            self.assertEqual(len(list(evidence.snapshot_rows(root / "sample", 350))), 350)
            part = root / "sample/part-00000.json"
            part.write_text("[]")
            with self.assertRaises(ValueError):
                list(evidence.snapshot_rows(root / "sample", 350))


if __name__ == "__main__":
    unittest.main()
