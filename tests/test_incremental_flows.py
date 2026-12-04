import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from scripts.dataset.fetch_data import SCHEMA
from scripts.dataset.incremental_flows import run_incremental
from scripts.dataset.reconstruct_flows import reconstruct_flows
from scripts.verification.compare_flows import compare

RECONSTRUCT_MODULE = "scripts.dataset.reconstruct_flows"


def event(key="a", state="start", start="2026-10-01T23:59:00Z", **extra):
    row = {name: None for name in SCHEMA.names}
    row.update(
        {
            "meta.id": key,
            "meta.state": state,
            "start": start,
            "end": "2026-10-02T00:01:00Z",
            "values.netlink.rtt": 10.0,
            "meta.src_ip": "1.1.1.1",
            "meta.dst_ip": "2.2.2.2",
            "meta.src_port": 1,
            "meta.dst_port": 2,
        }
    )
    row.update(extra)
    return row


class IncrementalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.inputs = self.root / "events"
        self.inputs.mkdir()
        self.output = self.root / "flows"
        self.state = self.root / "state"
        self.temp = self.root / "temp"

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, name, rows):
        path = self.inputs / f"firefly_{name}.parquet"
        partial = path.with_suffix(".partial")
        pq.write_table(
            pa.Table.from_pylist(rows, schema=SCHEMA), partial, compression="zstd"
        )
        partial.replace(path)

    def run_pipeline(self, **kwargs):
        return run_incremental(
            self.inputs,
            self.output,
            self.state,
            self.temp,
            threads=2,
            memory_limit="256MB",
            batch_size=1,
            **kwargs,
        )

    def assert_full_equal(self):
        full = self.root / "full"
        reconstruct_flows(self.inputs, full, self.temp, 2, "256MB")
        result = compare(full / "flows.parquet", self.output, 2, "256MB", self.temp)
        self.assertTrue(result["equal"], result)

    def test_transfer_values_corrections_and_old_state(self):
        from scripts.dataset.flow_dataset import flow_snapshot
        from scripts.dataset.reconstruct_flows import TRANSFER_FIELDS

        start = event(**{"values.usage.sent": 2**60 + 1, "values.usage.received": -7})
        end = event(
            state="end",
            **{
                "values.usage.sent": 5,
                "values.usage.received": None,
                "total_bytes": -20,
                "throughput": float("inf"),
                "duration": 17,
            },
        )
        self.write("later", [end])
        self.run_pipeline()
        self.write("earlier", [start])
        self.run_pipeline()
        with flow_snapshot(self.output) as paths:
            data = pq.ParquetFile(paths[0]).read()
        row = data.to_pylist()[0]
        for name, (state, raw) in TRANSFER_FIELDS.items():
            self.assertEqual(row[name], (start if state == "start" else end)[raw])
            self.assertEqual(data.schema.field(name).type, SCHEMA.field(raw).type)
        self.assertNotIn("@timestamp", data.schema.names)
        from scripts.verification.verify_transfer_fields import verify

        self.assertTrue(
            verify(self.inputs, self.output, 2, "256MB", self.temp)["equal"]
        )
        corrupted = data.set_column(
            data.schema.get_field_index("total_bytes"),
            "total_bytes",
            pa.array([999], type=pa.int64()),
        )
        corrupted_path = self.root / "corrupted.parquet"
        pq.write_table(corrupted, corrupted_path)
        mismatch = verify(self.inputs, corrupted_path, 2, "256MB", self.temp)
        self.assertFalse(mismatch["equal"])
        self.assertEqual(
            mismatch["lifecycle"]["end"]["field_mismatches"]["total_bytes"], 1
        )
        legacy = self.root / "legacy.parquet"
        pq.write_table(data.drop(list(TRANSFER_FIELDS)), legacy)
        self.assertFalse(compare(legacy, self.output, 2, "256MB", self.temp)["equal"])
        original = compare(
            legacy, self.output, 2, "256MB", self.temp, reference_columns=True
        )
        self.assertTrue(original["equal"])
        self.assertFalse(original["schema_equal"])
        self.assert_full_equal()
        end["throughput"] = float("nan")
        end["total_bytes"] = 123
        self.write("later", [end])
        self.assertEqual(self.run_pipeline()["run"]["updated_flows"], 1)
        self.assertTrue(
            verify(self.inputs, self.output, 2, "256MB", self.temp)["equal"]
        )
        self.assert_full_equal()
        self.write("duplicate", [start])
        self.assertEqual(self.run_pipeline()["run"]["retracted_flows"], 1)
        self.write("duplicate", [])
        self.assertEqual(self.run_pipeline()["run"]["added_flows"], 1)
        before = (self.output / "manifest.json").read_bytes()
        with duckdb.connect(str(self.state / "pipeline.duckdb")) as con:
            config = json.loads(con.execute("SELECT config FROM control").fetchone()[0])
            config["version"] = 1
            con.execute("UPDATE control SET config = ?", [json.dumps(config)])
        with self.assertRaisesRegex(ValueError, "rebuild all raw inputs"):
            self.run_pipeline()
        self.assertEqual((self.output / "manifest.json").read_bytes(), before)

    def test_backfill_duplicates_and_replacement(self):
        self.write("20261009", [event(state="end")])
        self.assertEqual(self.run_pipeline()["cumulative"]["unmatched_events"], 1)
        self.write("20261001", [event()])
        report = self.run_pipeline()
        self.assertEqual(report["cumulative"]["reconstructed_flows"], 1)
        self.assertTrue(list(self.output.glob("start_date=2026-10-01/part-*.parquet")))
        self.assert_full_equal()
        generation = json.loads((self.output / "manifest.json").read_text())[
            "generation"
        ]
        self.assertEqual(self.run_pipeline()["run"]["processed_files"], 0)
        self.assertEqual(
            json.loads((self.output / "manifest.json").read_text())["generation"],
            generation,
        )
        self.write("20260930", [event()])
        report = self.run_pipeline()
        self.assertEqual(report["run"]["retracted_flows"], 1)
        self.assertEqual(report["cumulative"]["duplicate_combinations"], 1)
        self.assert_full_equal()
        self.write("20260930", [])
        self.assertEqual(self.run_pipeline()["run"]["added_flows"], 1)
        self.write("20261009", [event(state="end", **{"values.netlink.rtt": 1e100})])
        self.assertEqual(self.run_pipeline()["run"]["updated_flows"], 1)
        self.assert_full_equal()
        self.assertEqual(
            self.run_pipeline(verify_input_hashes=True)["run"]["processed_files"], 0
        )
        self.assertTrue((self.state / "last_run.json").exists())

    def test_order_and_validation_semantics(self):
        rows = []
        for key, extra in [
            ("good", {}),
            ("negative", {"values.netlink.rtt": -10.0}),
            ("bad_rtt", {"values.netlink.rtt": float("inf")}),
            ("nan_rtt", {"values.netlink.rtt": float("nan")}),
            ("null_rtt", {"values.netlink.rtt": None}),
            ("bad_time", {"end": "bad"}),
            ("reversed_time", {"end": "2026-09-01T00:00:00Z"}),
            ("bad_start", {"start": "bad"}),
            ("missing", {"meta.id": None}),
            ("mismatch", {"meta.dst_ip": "3.3.3.3"}),
        ]:
            rows.append(
                [
                    event(key, **({"start": "bad"} if key == "bad_start" else {})),
                    event(key, "end", **extra),
                ]
            )
        rows += [
            [event("unknown"), event("unknown", "end"), event("unknown", "other")],
            [event("case", "START"), event("case", "end")],
            [
                event("offset", start="2026-10-02T00:30:00+02:00"),
                event("offset", "end", start="2026-10-02T00:30:00+02:00"),
            ],
        ]
        for start in ("2026-09-01T00:00:00Z", "2026-10-01T00:00:00Z", None):
            rows.append(
                [
                    event("reused_id", start=start),
                    event("reused_id", "end", start=start),
                ]
            )
        flat = [r for group in rows for r in group]
        for i in reversed(range(len(flat))):
            self.write(f"{i:03}", [flat[i]])
            self.run_pipeline()
        self.assert_full_equal()
        # Replacing a file can move a key and retract the old flow.
        self.write("000", [event("replacement", start="2026-09-01T00:00:00Z")])
        self.run_pipeline()
        self.assert_full_equal()

    def test_crashes(self):
        self.write("001", [event(), event(state="end")])
        self.run_pipeline()
        for point in (
            "after_output",
            "after_state_commit",
            "after_manifest",
            "after_finalize",
        ):
            with self.subTest(point=point):
                # Alternate valid and duplicate input, exercising both removal and insertion.
                rows = [event(), event(state="end")]
                if point in ("after_output", "after_manifest"):
                    rows.append(event())
                self.write("001", rows)
                command = [
                    sys.executable,
                    "-m",
                    RECONSTRUCT_MODULE,
                    "--input-dir",
                    str(self.inputs),
                    "--output-dir",
                    str(self.output),
                    "--state-dir",
                    str(self.state),
                    "--temp-dir",
                    str(self.temp),
                    "--threads",
                    "2",
                    "--memory-limit",
                    "256MB",
                ]
                run = subprocess.run(
                    command,
                    env={**os.environ, "FIREFLY_FAIL_AT": point},
                    capture_output=True,
                )
                self.assertEqual(run.returncode, 91, run.stderr.decode())
                self.run_pipeline()
                self.assert_full_equal()

    def test_first_publication_crash(self):
        self.write("001", [event(), event(state="end")])
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                RECONSTRUCT_MODULE,
                "--input-dir",
                str(self.inputs),
                "--output-dir",
                str(self.output),
                "--state-dir",
                str(self.state),
                "--temp-dir",
                str(self.temp),
                "--threads",
                "2",
                "--memory-limit",
                "256MB",
            ],
            env={**os.environ, "FIREFLY_FAIL_AT": "after_state_commit"},
            capture_output=True,
        )
        self.assertEqual(run.returncode, 91, run.stderr.decode())
        report = self.run_pipeline()
        self.assertEqual(report["run"]["recovered_batches"], 1)
        self.assertEqual(report["cumulative"]["reconstructed_flows"], 1)
        self.assert_full_equal()

    def test_fresh_state_does_not_overwrite_reference(self):
        self.write("001", [event(), event(state="end")])
        reconstruct_flows(self.inputs, self.output, self.temp, 2, "256MB")
        reference = self.output / "flows.parquet"
        before = reference.read_bytes()
        with self.assertRaisesRegex(ValueError, "fresh --output-dir"):
            self.run_pipeline()
        self.assertEqual(reference.read_bytes(), before)
        self.assertFalse((self.output / "manifest.json").exists())

    def test_missing_and_empty_input(self):
        self.write("empty", [])
        self.run_pipeline()
        self.assert_full_equal()
        (self.inputs / "firefly_empty.parquet").unlink()
        with self.assertRaises(FileNotFoundError):
            self.run_pipeline()

    def test_arrival_permutations(self):
        contents = [
            [event("a"), event("b", "end")],
            [event("a", "end")],
            [event("b")],
            [event("a")],
        ]
        orders = [list(range(4)), list(reversed(range(4)))]
        rng = random.Random(123)
        for _ in range(3):
            order = list(range(4))
            rng.shuffle(order)
            orders.append(order)
        for index, order in enumerate(orders):
            with self.subTest(order=order):
                root = self.root / str(index)
                self.inputs = root / "events"
                self.inputs.mkdir(parents=True)
                self.output = root / "flows"
                self.state = root / "state"
                for hour in order:
                    self.write(f"{hour:03}", contents[hour])
                    self.run_pipeline()
                self.assert_full_equal()

    def test_reproducible_order_command(self):
        self.write("001", [event()])
        self.write("002", [event(state="end")])
        reconstruct_flows(self.inputs, self.root / "full", self.temp, 2, "256MB")
        work = self.root / "replay"
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "scripts.verification.verify_incremental_order",
                "--input-dir",
                str(self.inputs),
                "--reference",
                str(self.root / "full" / "flows.parquet"),
                "--work-dir",
                str(work),
                "--order",
                "reverse",
                "--batch-size",
                "1",
                "--threads",
                "2",
                "--memory-limit",
                "256MB",
            ],
            capture_output=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertTrue(json.loads((work / "comparison.json").read_text())["equal"])
        self.assertEqual(len(list(work.glob("run_*.json"))), 2)

    def test_manifest_readers_ignore_unpublished_files(self):
        from scripts.dataset.validate_flows import inspect_flows

        self.write("001", [event(), event(state="end")])
        self.run_pipeline()
        # Neither old generations nor the legacy baseline may enter active reads.
        pq.write_table(pa.table({"wrong": [1]}), self.output / "flows.parquet")
        pq.write_table(
            pa.table({"wrong": [1]}),
            self.output / "start_date=2026-10-01" / "part-orphan.parquet",
        )
        report = inspect_flows(
            self.output, self.root / "validation.json", self.temp, 2, "256MB"
        )
        self.assertEqual(report["dataset"]["flow_count"], 1)

    def test_comparison_detects_value_change(self):
        self.write("001", [event(), event(state="end")])
        self.run_pipeline()
        reconstruct_flows(self.inputs, self.root / "full", self.temp, 2, "256MB")
        self.write("001", [event(), event(state="end", **{"values.netlink.rtt": 50.0})])
        self.run_pipeline()
        result = compare(
            self.root / "full" / "flows.parquet", self.output, 2, "256MB", self.temp
        )
        self.assertFalse(result["equal"])
        self.assertEqual(result["different_records"], 1)
        self.assertEqual(result["field_mismatches"]["end_rtt"], 1)


if __name__ == "__main__":
    unittest.main()
