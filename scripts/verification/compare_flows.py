"""Compare flow keys and every stored value, without loading rows into Python."""

import argparse
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from scripts.dataset.flow_dataset import flow_snapshot, parquet_source
from scripts.dataset.reconstruct_flows import quote_identifier


def compare(
    reference: Path,
    candidate: Path,
    threads: int = 4,
    memory_limit: str = "4GB",
    temp_dir: Path = Path("data/analysis/.tmp/duckdb"),
    reference_columns: bool = False,
) -> dict:
    temp_dir.mkdir(parents=True, exist_ok=True)
    with flow_snapshot(reference) as left, flow_snapshot(candidate) as right:
        left_schema, right_schema = pq.read_schema(left[0]), pq.read_schema(right[0])
        schema_equal = left_schema.equals(right_schema)
        comparison_schema_equal = (
            all(
                f.name in right_schema.names and f.equals(right_schema.field(f.name))
                for f in left_schema
            )
            if reference_columns
            else schema_equal
        )
        if not comparison_schema_equal:
            return {
                "equal": False,
                "schema_equal": False,
                "reference_schema": str(left_schema),
                "candidate_schema": str(right_schema),
            }
        con = duckdb.connect()
        try:
            con.execute(f"SET threads = {threads}")
            con.execute("SET memory_limit = ?", [memory_limit])
            con.execute("SET temp_directory = ?", [str(temp_dir.resolve())])
            con.execute("SET preserve_insertion_order = false")
            con.execute(
                f"CREATE VIEW reference AS SELECT * FROM {parquet_source(left)}"
            )
            con.execute(
                f"CREATE VIEW candidate AS SELECT * FROM {parquet_source(right)}"
            )
            result = {
                "schema_equal": schema_equal,
                "comparison_schema_equal": True,
                "scope": "reference_columns" if reference_columns else "all_columns",
                "compared_fields": left_schema.names,
                "additional_candidate_fields": sorted(
                    set(right_schema.names) - set(left_schema.names)
                ),
            }
            for name in ("reference", "candidate"):
                result[name + "_rows"] = con.execute(
                    f"SELECT count(*) FROM {name}"
                ).fetchone()[0]
                result[name + "_duplicate_keys"] = con.execute(
                    f"SELECT count(*) FROM (SELECT flow_id, flow_start FROM {name} GROUP BY ALL HAVING count(*) > 1)"
                ).fetchone()[0]
                result[name + "_null_keys"] = con.execute(
                    f"SELECT count(*) FROM {name} WHERE flow_id IS NULL OR flow_start IS NULL"
                ).fetchone()[0]
            if any(
                result[name + suffix]
                for name in ("reference", "candidate")
                for suffix in ("_duplicate_keys", "_null_keys")
            ):
                result["equal"] = False
                return result
            join = "l.flow_id = r.flow_id AND l.flow_start = r.flow_start"
            result["missing_candidate_keys"] = con.execute(
                f"SELECT count(*) FROM reference l ANTI JOIN candidate r ON {join}"
            ).fetchone()[0]
            result["extra_candidate_keys"] = con.execute(
                f"SELECT count(*) FROM candidate r ANTI JOIN reference l ON {join}"
            ).fetchone()[0]
            fields = left_schema.names
            expressions = [
                f"l.{quote_identifier(f)} IS DISTINCT FROM r.{quote_identifier(f)}"
                for f in fields
            ]
            con.execute(
                "CREATE TEMP VIEW differences AS SELECT l.flow_id, l.flow_start, "
                + ", ".join(
                    f"({expr}) AS difference_{i}" for i, expr in enumerate(expressions)
                )
                + f" FROM reference l JOIN candidate r ON {join}"
            )
            mismatch = " OR ".join(f"difference_{i}" for i in range(len(fields)))
            row = con.execute(
                "SELECT count(*) FILTER (WHERE "
                + mismatch
                + "), "
                + ", ".join(
                    f"count(*) FILTER (WHERE difference_{i})"
                    for i in range(len(fields))
                )
                + " FROM differences"
            ).fetchone()
            result["different_records"] = row[0]
            result["field_mismatches"] = dict(zip(fields, row[1:]))
            result["different_key_examples"] = (
                con.execute(
                    f"SELECT flow_id, flow_start FROM differences WHERE {mismatch} LIMIT 10"
                ).fetchall()
                if row[0]
                else []
            )
            result["equal"] = not any(
                result[k]
                for k in (
                    "reference_duplicate_keys",
                    "candidate_duplicate_keys",
                    "reference_null_keys",
                    "candidate_null_keys",
                    "missing_candidate_keys",
                    "extra_candidate_keys",
                    "different_records",
                )
            )
            return result
        finally:
            con.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument(
        "--temp-dir", type=Path, default=Path("data/analysis/.tmp/duckdb")
    )
    parser.add_argument("--report", type=Path)
    parser.add_argument(
        "--reference-columns",
        action="store_true",
        help="Compare every reference column; explicitly allow additional candidate columns",
    )
    args = parser.parse_args()
    result = compare(
        args.reference,
        args.candidate,
        args.threads,
        args.memory_limit,
        args.temp_dir,
        args.reference_columns,
    )
    report = json.dumps(result, indent=2)
    print(report)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(report + "\n")
    if not result["equal"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
