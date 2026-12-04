import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.dataset.validate_flows import inspect_flows


class TransferValidationTest(unittest.TestCase):
    def test_nullable_extremes_and_conditional_comparisons(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            rows = []
            for i in range(3):
                rows.append(
                    dict(
                        flow_id=str(i),
                        flow_start="2026-10-01T00:00:00Z",
                        flow_end="2026-10-01T00:00:10Z",
                        start_rtt=1.0,
                        end_rtt=2.0,
                        delta_rtt=1.0,
                        start_bytes_sent=2**60,
                        start_bytes_received=1,
                        end_bytes_sent=2**60 + 1,
                        end_bytes_received=4,
                        total_bytes=2**60 + 5,
                        reported_duration=10000,
                        throughput=[-1.0, float("inf"), None][i],
                    )
                )
            path = root / "flows.parquet"
            pq.write_table(pa.Table.from_pylist(rows), path)
            before = path.read_bytes()
            result = inspect_flows(
                path, root / "validation.json", root / "tmp", 2, "256MB"
            )
            report = result["transfer_measurements"]
            self.assertEqual(report["fields"]["throughput"]["negative_count"], 1)
            self.assertEqual(report["fields"]["throughput"]["non_finite_count"], 1)
            self.assertEqual(report["fields"]["throughput"]["missing_count"], 1)
            hypotheses = report["reported_duration_comparison"]["unit_hypotheses"]
            self.assertEqual(hypotheses["milliseconds"]["different_count"], 0)
            self.assertEqual(hypotheses["seconds"]["different_count"], 3)
            self.assertEqual(
                report["byte_counter_comparisons"]["total_equals_end_counter_sum"][
                    "equal_count"
                ],
                3,
            )
            self.assertEqual(
                report["byte_counter_comparisons"][
                    "total_equals_counter_difference_sum"
                ]["equal_count"],
                0,
            )
            self.assertEqual(result["validation"]["error_count"], 0)
            self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
