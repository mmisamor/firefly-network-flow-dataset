"""Compare each new flow measurement directly with its raw lifecycle event."""

import argparse
import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from scripts.dataset.flow_dataset import flow_snapshot, parquet_source
from scripts.dataset.reconstruct_flows import TRANSFER_FIELDS, quote_identifier


def verify(
    input_dir,
    candidate,
    threads=4,
    memory_limit="4GB",
    temp_dir=Path("data/analysis/.tmp/duckdb"),
):
    raw = sorted(input_dir.glob("firefly_*.parquet"))
    if not raw:
        raise ValueError("No raw hourly files")
    temp_dir.mkdir(parents=True, exist_ok=True)
    with flow_snapshot(candidate) as paths, duckdb.connect() as con:
        con.execute("SET threads = ?", [threads])
        con.execute("SET memory_limit = ?", [memory_limit])
        con.execute("SET temp_directory = ?", [str(temp_dir.resolve())])
        con.execute("SET preserve_insertion_order = false")
        output_schema = pq.read_schema(paths[0])
        raw_schema = pq.read_schema(raw[0])
        for path in raw:
            for _, source in TRANSFER_FIELDS.values():
                if (
                    pq.read_schema(path).field(source).type
                    != raw_schema.field(source).type
                ):
                    raise ValueError(f"Inconsistent raw measurement type in {path}")
        types_match = {
            name: name in output_schema.names
            and output_schema.field(name).type == raw_schema.field(source).type
            for name, (_, source) in TRANSFER_FIELDS.items()
        }
        if not all(types_match.values()):
            return {"equal": False, "types_match": types_match}
        con.execute(f"CREATE VIEW flows AS SELECT * FROM {parquet_source(paths)}")
        con.execute(f"CREATE VIEW raw AS SELECT * FROM {parquet_source(raw)}")
        count = con.execute("SELECT count(*) FROM flows").fetchone()[0]
        duplicate_keys = con.execute(
            "SELECT count(*) FROM (SELECT flow_id, flow_start FROM flows GROUP BY ALL HAVING count(*) > 1)"
        ).fetchone()[0]
        null_keys = con.execute(
            "SELECT count(*) FROM flows WHERE flow_id IS NULL OR flow_start IS NULL"
        ).fetchone()[0]
        result = {
            "flow_count": count,
            "duplicate_keys": duplicate_keys,
            "null_keys": null_keys,
            "types_match": types_match,
            "lifecycle": {},
        }
        for state in ("start", "end"):
            fields = {
                name: source
                for name, (event, source) in TRANSFER_FIELDS.items()
                if event == state
            }
            expressions = [
                f"count(*) FILTER (WHERE f.{quote_identifier(name)} IS DISTINCT FROM r.{quote_identifier(source)})"
                for name, source in fields.items()
            ]
            row = con.execute(
                f"""SELECT count(*), count(*) FILTER (WHERE r."meta.id" IS NULL),
                {', '.join(expressions)} FROM flows f LEFT JOIN raw r
                ON f.flow_id = r."meta.id" AND f.flow_start = r."start" AND r."meta.state" = '{state}'"""
            ).fetchone()
            result["lifecycle"][state] = {
                "joined_rows": row[0],
                "missing_source_events": row[1],
                "field_mismatches": dict(zip(fields, row[2:])),
            }
        result["equal"] = (
            not duplicate_keys
            and not null_keys
            and all(
                record["joined_rows"] == count
                and record["missing_source_events"] == 0
                and not any(record["field_mismatches"].values())
                for record in result["lifecycle"].values()
            )
        )
        result["method"] = (
            "Exact null-safe equality, including NaN/infinity; each unique output key must match exactly one event of each lifecycle state. No conversion or arithmetic applied to measurements. Inputs must remain unchanged during this audit."
        )
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data/firefly_events"))
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument(
        "--temp-dir", type=Path, default=Path("data/analysis/.tmp/duckdb")
    )
    args = parser.parse_args()
    result = verify(
        args.input_dir, args.candidate, args.threads, args.memory_limit, args.temp_dir
    )
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    if not result["equal"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
