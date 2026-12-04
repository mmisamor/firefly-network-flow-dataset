import argparse
import json
import logging
import time
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from scripts.dataset.flow_dataset import performance_metrics

INPUT_DIR = Path("data/firefly_events")
OUTPUT_DIR = Path("data/firefly_flows")
TEMP_DIR = Path("data/analysis/.tmp/duckdb")

CONTEXT_FIELDS = [
    "meta.src_ip",
    "meta.dst_ip",
    "meta.src_port",
    "meta.dst_port",
    "meta.cric.src.name",
    "meta.cric.dst.name",
    "meta.cric.src.asn",
    "meta.cric.dst.asn",
    "meta.application",
    "meta.experiment_name",
    "meta.activity_id",
    "meta.protocol",
    "meta.ip_version",
    "meta.syslog.hostname",
]


FLOW_SCHEMA_VERSION = 2
TRANSFER_FIELDS = {
    "start_bytes_sent": ("start", "values.usage.sent"),
    "start_bytes_received": ("start", "values.usage.received"),
    "end_bytes_sent": ("end", "values.usage.sent"),
    "end_bytes_received": ("end", "values.usage.received"),
    "total_bytes": ("end", "total_bytes"),
    "throughput": ("end", "throughput"),
    "reported_duration": ("end", "duration"),
}


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def build_reconstruction(con: duckdb.DuckDBPyConnection) -> dict:
    logging.info(
        "Finding (meta.id, start) combinations with exactly one start "
        "and one end event"
    )
    con.execute("""
        CREATE OR REPLACE TEMP TABLE valid_combinations AS
        SELECT "meta.id" AS flow_id,
               "start" AS flow_start
        FROM events
        WHERE "meta.id" IS NOT NULL AND "start" IS NOT NULL
        GROUP BY "meta.id", "start"
        HAVING count(*) = 2
           AND count(*) FILTER (WHERE "meta.state" = 'start') = 1
           AND count(*) FILTER (WHERE "meta.state" = 'end') = 1
    """)
    count = con.execute("SELECT count(*) FROM valid_combinations").fetchone()[0]
    logging.info("Unambiguous (meta.id, start) combinations: %s", f"{count:,}")

    logging.info("Materializing start and end events")
    start_columns = [
        f"{quote_identifier(field)} AS {quote_identifier(field)}"
        for field in CONTEXT_FIELDS
    ]
    start_columns += [
        f"e.{quote_identifier(source)} AS {quote_identifier(name)}"
        for name, (state, source) in TRANSFER_FIELDS.items()
        if state == "start"
    ]
    end_columns = ", ".join(
        f"e.{quote_identifier(source)} AS {quote_identifier(name)}"
        for name, (state, source) in TRANSFER_FIELDS.items()
        if state == "end"
    )
    transfer_columns = ", ".join(
        f'{"s" if state == "start" else "e"}.{quote_identifier(name)}'
        for name, (state, _) in TRANSFER_FIELDS.items()
    )
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE starts AS
        SELECT e."meta.id" AS flow_id,
               e."start" AS flow_start,
               e."values.netlink.rtt" AS start_rtt,
               {', '.join(start_columns)}
        FROM events e
        SEMI JOIN valid_combinations v
            ON e."meta.id" = v.flow_id AND e."start" = v.flow_start
        WHERE e."meta.state" = 'start'
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE ends AS
        SELECT e."meta.id" AS flow_id,
               e."start" AS end_record_start,
               e."end" AS flow_end,
               e."values.netlink.rtt" AS end_rtt,
               e."meta.src_ip" AS end_src_ip,
               e."meta.dst_ip" AS end_dst_ip,
               e."meta.src_port" AS end_src_port,
               e."meta.dst_port" AS end_dst_port,
               {end_columns}
        FROM events e
        SEMI JOIN valid_combinations v
            ON e."meta.id" = v.flow_id AND e."start" = v.flow_start
        WHERE e."meta.state" = 'end'
    """)

    # Keep exported timestamp strings; TRY_CAST turns invalid values into NULL.
    select_context = ",\n               ".join(
        f"s.{quote_identifier(field)}" for field in CONTEXT_FIELDS
    )
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW paired AS
        SELECT s.flow_id,
               s.flow_start,
               e.flow_end,
               s.start_rtt,
               e.end_rtt,
               e.end_rtt - s.start_rtt AS delta_rtt,
               {select_context},
               {transfer_columns},
               TRY_CAST(s.flow_start AS TIMESTAMPTZ) AS start_time,
               TRY_CAST(e.flow_end AS TIMESTAMPTZ) AS end_time,
               (s."meta.src_ip" IS NOT DISTINCT FROM e.end_src_ip
                AND s."meta.dst_ip" IS NOT DISTINCT FROM e.end_dst_ip
                AND s."meta.src_port" IS NOT DISTINCT FROM e.end_src_port
                AND s."meta.dst_port" IS NOT DISTINCT FROM e.end_dst_port) AS endpoints_match,
               (s."meta.src_ip" IS NOT DISTINCT FROM e.end_dst_ip
                AND s."meta.dst_ip" IS NOT DISTINCT FROM e.end_src_ip
                AND s."meta.src_port" IS NOT DISTINCT FROM e.end_dst_port
                AND s."meta.dst_port" IS NOT DISTINCT FROM e.end_src_port) AS endpoints_reversed,
               (TRY_CAST(s.flow_start AS TIMESTAMPTZ)
                IS NOT DISTINCT FROM TRY_CAST(e.end_record_start AS TIMESTAMPTZ)) AS start_fields_match
        FROM starts s
        JOIN ends e ON s.flow_id = e.flow_id
                   AND s.flow_start = e.end_record_start
    """)

    stats = con.execute("""
        SELECT count(*) AS paired_combinations,
               count(*) FILTER (WHERE start_time IS NULL OR end_time IS NULL) AS invalid_flow_time,
               count(*) FILTER (WHERE start_time > end_time) AS reversed_flow_time,
               count(*) FILTER (WHERE start_rtt IS NULL OR end_rtt IS NULL
                                  OR NOT isfinite(start_rtt) OR NOT isfinite(end_rtt)) AS invalid_rtt,
               count(*) FILTER (WHERE endpoints_match) AS same_endpoints,
               count(*) FILTER (WHERE endpoints_reversed) AS reversed_endpoints,
               count(*) FILTER (WHERE NOT endpoints_match AND NOT endpoints_reversed) AS other_endpoints,
               count(*) FILTER (WHERE NOT start_fields_match) AS differing_start_fields
        FROM paired
    """).fetchone()
    labels = [
        "paired_combinations",
        "invalid_flow_time",
        "reversed_flow_time",
        "invalid_rtt",
        "same_endpoints",
        "reversed_endpoints",
        "other_endpoints",
        "differing_start_fields",
    ]
    for label, value in zip(labels, stats):
        logging.info("%s: %s", label, f"{value:,}")

    # Preserve start-event context; endpoint differences remain visible in the output.
    columns = [
        "flow_id",
        "flow_start",
        "flow_end",
        "start_rtt",
        "end_rtt",
        "delta_rtt",
        *[quote_identifier(field) for field in CONTEXT_FIELDS],
        "endpoints_match",
        "endpoints_reversed",
        "start_fields_match",
        *TRANSFER_FIELDS,
    ]
    where = """start_time IS NOT NULL AND end_time IS NOT NULL
               AND start_time <= end_time
               AND start_rtt IS NOT NULL AND end_rtt IS NOT NULL
               AND isfinite(start_rtt) AND isfinite(end_rtt)"""

    con.execute(
        f"CREATE OR REPLACE TEMP VIEW reconstructed AS "
        f"SELECT {', '.join(columns)} FROM paired WHERE {where}"
    )
    return dict(zip(labels, stats))


def reconstruct_flows(
    input_dir: Path,
    output_dir: Path,
    temp_dir: Path,
    threads: int,
    memory_limit: str,
) -> None:
    started = time.monotonic()
    output_dir.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)

    output = output_dir / "flows.parquet"
    partial = output_dir / "flows.parquet.partial"
    con = duckdb.connect()

    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"SET threads = {threads}")
        con.execute("SET memory_limit = ?", [memory_limit])
        con.execute("SET temp_directory = ?", [str(temp_dir)])

        source = str(input_dir / "firefly_*.parquet").replace("'", "''")
        con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{source}')")

        build_reconstruction(con)

        partial.unlink(missing_ok=True)
        logging.info("Writing validated flows to %s", output)
        path = str(partial).replace("'", "''")
        con.execute(f"""
            COPY (SELECT * FROM reconstructed)
            TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        pq.read_metadata(partial)
        partial.replace(output)
    finally:
        try:
            partial.unlink(missing_ok=True)
        finally:
            con.close()

    metadata = pq.read_metadata(output)
    logging.info(
        "Saved %s flows (%.2f GB)",
        f"{metadata.num_rows:,}",
        output.stat().st_size / 1e9,
    )

    metrics = performance_metrics(started, [], [output])
    metrics["flow_schema_version"] = FLOW_SCHEMA_VERSION
    (output_dir / "full_run.json").write_text(json.dumps(metrics, indent=2) + "\n")
    logging.info("Run report: %s", json.dumps(metrics, sort_keys=True))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Reconstruct unambiguous Firefly flows."
    )
    parser.add_argument("--input-dir", type=Path, default=INPUT_DIR)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    parser.add_argument("--temp-dir", type=Path, default=TEMP_DIR)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument(
        "--mode", choices=("incremental", "full"), default="incremental"
    )
    parser.add_argument("--state-dir", type=Path, default=Path("data/pipeline_state"))
    parser.add_argument("--batch-size", type=int, default=24)
    parser.add_argument("--verify-input-hashes", action="store_true")
    args = parser.parse_args()
    if args.threads < 1 or args.batch_size < 1:
        parser.error("threads and batch-size must be positive")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    files = sorted(args.input_dir.glob("firefly_*.parquet"))
    if not files:
        parser.error(f"No Parquet files found in {args.input_dir}")

    if args.mode == "incremental":
        from scripts.dataset.incremental_flows import run_incremental

        run_incremental(
            args.input_dir,
            args.output_dir,
            args.state_dir,
            args.temp_dir,
            args.threads,
            args.memory_limit,
            args.batch_size,
            args.verify_input_hashes,
        )
        return

    reconstruct_flows(
        args.input_dir,
        args.output_dir,
        args.temp_dir,
        args.threads,
        args.memory_limit,
    )


if __name__ == "__main__":
    main()
