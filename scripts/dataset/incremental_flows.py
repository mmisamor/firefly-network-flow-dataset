"""Incremental reconstruction with source provenance and recoverable publication.

DuckDB owns event state. Immutable Parquet files are published by one atomic
manifest switch.
"""

import hashlib
import json
import logging
import os
import shutil
import sys
import time
import uuid
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from scripts.dataset.fetch_data import SCHEMA
from scripts.dataset.flow_dataset import (
    file_lock,
    parquet_source,
    performance_metrics,
    sql_string,
)
from scripts.dataset.reconstruct_flows import (
    CONTEXT_FIELDS,
    FLOW_SCHEMA_VERSION,
    TRANSFER_FIELDS,
    build_reconstruction,
    quote_identifier,
)

EVENT_FIELDS = [
    "meta.id",
    "meta.state",
    "start",
    "end",
    "values.netlink.rtt",
    *CONTEXT_FIELDS,
    *dict.fromkeys(source for _, source in TRANSFER_FIELDS.values()),
]
KEY_JOIN = 'e."meta.id" IS NOT DISTINCT FROM k.flow_id AND e."start" IS NOT DISTINCT FROM k.flow_start'
FLOW_JOIN = "f.flow_id = k.flow_id AND f.flow_start = k.flow_start"


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path: Path, value: dict) -> None:
    partial = path.with_suffix(path.suffix + ".partial")
    with partial.open("w") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    partial.replace(path)
    sync_directory(path.parent)


def failpoint(name: str) -> None:
    # Test-only subprocess crash injection, including unclosed database/WAL.
    if os.environ.get("FIREFLY_FAIL_AT") == name:
        os._exit(91)


def fingerprint(path: Path) -> dict:
    stat = path.stat()
    return {
        "size": stat.st_size,
        "inode": stat.st_ino,
        "device": stat.st_dev,
        "mtime_ns": stat.st_mtime_ns,
        "ctime_ns": stat.st_ctime_ns,
    }


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def initialize(con, input_dir: Path, output_dir: Path) -> None:
    config = {
        "version": FLOW_SCHEMA_VERSION,
        "input_dir": str(input_dir),
        "output_dir": str(output_dir),
    }
    con.execute(
        "CREATE TABLE IF NOT EXISTS control (config JSON, generation VARCHAR, pending JSON)"
    )
    row = con.execute("SELECT config FROM control").fetchone()
    if row is None:
        if (output_dir / "manifest.json").exists() or next(
            output_dir.rglob("*.parquet"), None
        ) is not None:
            raise ValueError(
                "Output already contains a dataset but this state has no history; use a fresh --output-dir to preserve the reference"
            )
        con.execute("INSERT INTO control VALUES (?, NULL, NULL)", [json.dumps(config)])
    elif json.loads(row[0]) != config:
        raise ValueError(
            "Pipeline state schema version or input/output roots do not match. "
            "Schema v2 requires raw transfer fields absent from v1 state. "
            "Preserve the existing dataset and rebuild all raw inputs using fresh "
            "--state-dir and --output-dir; do not reuse or relabel v1 state."
        )
    con.execute(
        "CREATE TABLE IF NOT EXISTS processed_files (path VARCHAR PRIMARY KEY, record JSON)"
    )
    schema = pa.schema([SCHEMA.field(name) for name in EVENT_FIELDS])
    con.register("empty_events", pa.Table.from_batches([], schema=schema))
    con.execute(
        "CREATE TABLE IF NOT EXISTS event_store AS SELECT NULL::VARCHAR AS source_file, * FROM empty_events"
    )
    con.unregister("empty_events")


def recover(con, output_dir: Path) -> dict | None:
    generation, pending = con.execute(
        "SELECT generation, pending FROM control"
    ).fetchone()
    path = output_dir / "manifest.json"
    current = json.loads(path.read_text()) if path.exists() else None
    if pending is None:
        if (current["generation"] if current else None) != generation:
            raise ValueError("Published output and database generation disagree")
        return current

    pending = json.loads(pending)
    manifest = pending["manifest"]
    if current is not None and current["generation"] not in (
        generation,
        manifest["generation"],
    ):
        raise ValueError("Output generation does not match pending state")
    for name in list(manifest["partitions"].values()) + [manifest["empty_file"]]:
        pq.read_metadata(output_dir / name)
    atomic_json(path, manifest)
    failpoint("after_manifest")
    con.execute("BEGIN")
    try:
        for record in pending["files"]:
            con.execute(
                "INSERT OR REPLACE INTO processed_files VALUES (?, ?)",
                [record["path"], json.dumps(record)],
            )
        con.execute(
            "UPDATE control SET generation = ?, pending = NULL",
            [manifest["generation"]],
        )
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    failpoint("after_finalize")
    return manifest


def cleanup(output_dir: Path, manifest: dict | None) -> None:
    active = set(manifest["partitions"].values()) if manifest else set()
    for path in output_dir.glob("start_date=*/part-*"):
        if str(path.relative_to(output_dir)) not in active:
            path.unlink()
    (output_dir / "manifest.json.partial").unlink(missing_ok=True)


def event_statistics(con) -> dict:
    row = con.execute("""
        WITH counts AS (
            SELECT "meta.id", "start", count(*) AS n,
                   count(*) FILTER (WHERE "meta.state" = 'start') AS s,
                   count(*) FILTER (WHERE "meta.state" = 'end') AS e,
                   count(*) FILTER (WHERE "meta.state" IS NULL OR "meta.state" NOT IN ('start', 'end')) AS other
            FROM events GROUP BY "meta.id", "start"
        )
        SELECT coalesce(sum(n), 0) AS processed_events,
               count(*) FILTER (WHERE s > 1 OR e > 1) AS duplicate_combinations,
               count(*) FILTER (WHERE "meta.id" IS NOT NULL AND "start" IS NOT NULL
                                AND ((s > 0 AND e = 0) OR (e > 0 AND s = 0))) AS unmatched_combinations,
               coalesce(sum(n) FILTER (WHERE "meta.id" IS NOT NULL AND "start" IS NOT NULL
                                AND ((s > 0 AND e = 0) OR (e > 0 AND s = 0))), 0) AS unmatched_events,
               coalesce(sum(n) FILTER (WHERE "meta.id" IS NULL OR "start" IS NULL), 0) AS invalid_key_events,
               coalesce(sum(other), 0) AS unexpected_state_events,
               count(*) FILTER (WHERE "meta.id" IS NOT NULL AND "start" IS NOT NULL
                                AND NOT (n = 2 AND s = 1 AND e = 1)) AS incomplete_or_ambiguous_combinations
        FROM counts
    """).fetchone()
    result = dict(zip([item[0] for item in con.description], row))
    result.update(build_reconstruction(con))
    result["reconstructed_flows"] = con.execute(
        "SELECT count(*) FROM reconstructed"
    ).fetchone()[0]
    result["rejected_flows"] = (
        result["paired_combinations"] - result["reconstructed_flows"]
    )
    return result


def write_parquet(con, query: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".parquet.partial")
    partial.unlink(missing_ok=True)
    con.execute(
        f"COPY ({query}) TO {sql_string(str(partial))} (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    pq.read_metadata(partial)
    with partial.open("rb") as stream:
        os.fsync(stream.fileno())
    partial.replace(path)
    sync_directory(path.parent)
    sync_directory(path.parent.parent)


def process_batch(
    con,
    records: list[dict],
    staged: list[Path],
    output_dir: Path,
    manifest: dict | None,
) -> dict:
    generation = uuid.uuid4().hex
    fields = ", ".join(quote_identifier(name) for name in EVENT_FIELDS)
    con.execute("BEGIN")
    try:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE incoming AS SELECT * FROM event_store WHERE false"
        )
        for record, path in zip(records, staged):
            con.execute(
                f"INSERT INTO incoming SELECT ?, {fields} FROM {parquet_source([path])}",
                [record["path"]],
            )
        con.execute("CREATE OR REPLACE TEMP TABLE replaced_files (path VARCHAR)")
        con.executemany(
            "INSERT INTO replaced_files VALUES (?)", [(r["path"],) for r in records]
        )
        con.execute("""CREATE OR REPLACE TEMP TABLE affected_keys AS
            SELECT "meta.id" AS flow_id, "start" AS flow_start FROM incoming
            UNION SELECT "meta.id", "start" FROM event_store
            WHERE source_file IN (SELECT path FROM replaced_files)""")
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW events AS SELECT e.* FROM event_store e SEMI JOIN affected_keys k ON {KEY_JOIN}"
        )
        old_stats = event_statistics(con)
        con.execute(
            "CREATE OR REPLACE TEMP TABLE old_flows AS SELECT * FROM reconstructed"
        )
        con.execute(
            "DELETE FROM event_store WHERE source_file IN (SELECT path FROM replaced_files)"
        )
        con.execute("INSERT INTO event_store SELECT * FROM incoming")
        new_stats = event_statistics(con)
        con.execute(
            "CREATE OR REPLACE TEMP TABLE new_flows AS SELECT * FROM reconstructed"
        )
        changes = con.execute("""SELECT
            (SELECT count(*) FROM new_flows n ANTI JOIN old_flows o USING (flow_id, flow_start)),
            (SELECT count(*) FROM old_flows o ANTI JOIN new_flows n USING (flow_id, flow_start)),
            (SELECT count(*) FROM (SELECT * FROM new_flows EXCEPT SELECT * FROM old_flows) d
             SEMI JOIN old_flows o USING (flow_id, flow_start))""").fetchone()
        partitions = dict(manifest["partitions"]) if manifest else {}
        # Include old dates so a replacement moving/removing keys also retracts output.
        dates = con.execute(
            """SELECT DISTINCT CAST(TRY_CAST(flow_start AS TIMESTAMPTZ) AS DATE)::VARCHAR
                               FROM (SELECT flow_start FROM old_flows UNION SELECT flow_start FROM new_flows)"""
        ).fetchall()
        empty_file = "empty.parquet"
        if not (output_dir / empty_file).exists():
            write_parquet(
                con, "SELECT * FROM new_flows WHERE false", output_dir / empty_file
            )
        for (date,) in dates:
            predicate = f"CAST(TRY_CAST(flow_start AS TIMESTAMPTZ) AS DATE) = DATE {sql_string(date)}"
            query = f"SELECT * FROM new_flows WHERE {predicate}"
            if date in partitions:
                source = parquet_source([output_dir / partitions[date]])
                query += f" UNION ALL SELECT f.* FROM {source} f ANTI JOIN affected_keys k ON {FLOW_JOIN}"
            con.execute(f"CREATE OR REPLACE TEMP VIEW partition_flows AS {query}")
            duplicate = con.execute(
                "SELECT 1 FROM partition_flows GROUP BY flow_id, flow_start HAVING count(*) > 1 LIMIT 1"
            ).fetchone()
            if duplicate:
                raise ValueError("Duplicate flow keys in output partition")
            count = con.execute("SELECT count(*) FROM partition_flows").fetchone()[0]
            if count:
                name = f"start_date={date}/part-{generation}.parquet"
                write_parquet(con, "SELECT * FROM partition_flows", output_dir / name)
                partitions[date] = name
            else:
                partitions.pop(date, None)
        totals = dict(manifest["statistics"]) if manifest else {}
        for name, count in new_stats.items():
            totals[name] = totals.get(name, 0) + count - old_stats[name]
        result = {
            "version": 1,
            "schema_version": FLOW_SCHEMA_VERSION,
            "generation": generation,
            "partitions": partitions,
            "empty_file": empty_file,
            "statistics": totals,
            "last_batch": {
                "files": len(records),
                "events": sum(r["rows"] for r in records),
                "added_flows": changes[0],
                "retracted_flows": changes[1],
                "updated_flows": changes[2],
            },
        }
        failpoint("after_output")
        con.execute(
            "UPDATE control SET pending = ?",
            [json.dumps({"manifest": result, "files": records})],
        )
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    failpoint("after_state_commit")
    result = recover(con, output_dir)
    cleanup(output_dir, result)
    logging.info(
        "Committed batch: %s; cumulative: %s",
        result["last_batch"],
        result["statistics"],
    )
    return result


def run_incremental(
    input_dir: Path,
    output_dir: Path,
    state_dir: Path,
    temp_dir: Path,
    threads: int = 4,
    memory_limit: str = "4GB",
    batch_size: int = 24,
    verify_input_hashes: bool = False,
) -> dict:
    started = time.monotonic()
    input_dir, output_dir, state_dir, temp_dir = [
        p.resolve() for p in (input_dir, output_dir, state_dir, temp_dir)
    ]
    if threads < 1 or batch_size < 1:
        raise ValueError("threads and batch_size must be positive")
    for directory in (output_dir, state_dir, temp_dir):
        directory.mkdir(parents=True, exist_ok=True)
    if state_dir == output_dir:
        raise ValueError("state-dir and output-dir must be different directories")
    database = state_dir / "pipeline.duckdb"
    with (
        file_lock(state_dir / ".pipeline.lock"),
        file_lock(output_dir / ".pipeline.lock"),
    ):
        con = duckdb.connect(str(database))
        manifest = None
        run_counts = {
            "processed_files": 0,
            "processed_events": 0,
            "added_flows": 0,
            "retracted_flows": 0,
            "updated_flows": 0,
            "recovered_batches": 0,
        }
        try:
            con.execute(f"SET threads = {threads}")
            con.execute("SET memory_limit = ?", [memory_limit])
            con.execute("SET temp_directory = ?", [str(temp_dir)])
            con.execute("SET TimeZone = 'UTC'")
            con.execute("SET preserve_insertion_order = false")
            initialize(con, input_dir, output_dir)
            sync_directory(state_dir)
            run_counts["recovered_batches"] = int(
                con.execute("SELECT pending IS NOT NULL FROM control").fetchone()[0]
            )
            manifest = recover(con, output_dir)
            cleanup(output_dir, manifest)
            staging = state_dir / "staging"
            shutil.rmtree(staging, ignore_errors=True)
            staging.mkdir()
            known = {
                row[0]: json.loads(row[1])
                for row in con.execute(
                    "SELECT path, record FROM processed_files"
                ).fetchall()
            }
            files = sorted(input_dir.glob("firefly_*.parquet"))
            missing = set(known) - {path.name for path in files}
            if missing:
                raise FileNotFoundError(
                    f"Previously processed inputs are missing: {sorted(missing)[:10]}"
                )
            work = [
                path
                for path in files
                if verify_input_hashes
                or path.name not in known
                or fingerprint(path) != known[path.name]["fingerprint"]
            ]
            for offset in range(0, len(work), batch_size):
                records, staged = [], []
                for path in work[offset : offset + batch_size]:
                    before = fingerprint(path)
                    copy = staging / path.name
                    shutil.copyfile(path, copy)
                    digest = sha256(copy)
                    if fingerprint(path) != before:
                        raise RuntimeError(f"Input changed while staging: {path}")
                    parquet = pq.ParquetFile(copy)
                    expected = pa.schema([SCHEMA.field(name) for name in EVENT_FIELDS])
                    actual = pa.schema(
                        [parquet.schema_arrow.field(name) for name in EVENT_FIELDS]
                    )
                    if not actual.equals(expected):
                        raise ValueError(
                            f"Unexpected reconstruction field types: {path}"
                        )
                    record = {
                        "path": path.name,
                        "fingerprint": before,
                        "sha256": digest,
                        "rows": parquet.metadata.num_rows,
                    }
                    if path.name in known and digest == known[path.name]["sha256"]:
                        con.execute(
                            "UPDATE processed_files SET record = ? WHERE path = ?",
                            [json.dumps(record), path.name],
                        )
                        copy.unlink()
                        continue
                    records.append(record)
                    staged.append(copy)
                if records:
                    manifest = process_batch(con, records, staged, output_dir, manifest)
                    batch = manifest["last_batch"]
                    run_counts["processed_files"] += batch["files"]
                    run_counts["processed_events"] += batch["events"]
                    for name in ("added_flows", "retracted_flows", "updated_flows"):
                        run_counts[name] += batch[name]
                for path in staged:
                    path.unlink()
            con.execute("CHECKPOINT")
        finally:
            status = "failed" if sys.exc_info()[0] is not None else "success"
            con.close()
            manifest_path = output_dir / "manifest.json"
            published = (
                json.loads(manifest_path.read_text())
                if manifest_path.exists()
                else None
            )
            active = (
                (list(published["partitions"].values()) or [published["empty_file"]])
                if published
                else []
            )
            metrics = performance_metrics(
                started,
                list(state_dir.glob("pipeline.duckdb*")),
                [output_dir / name for name in active],
            )
            metrics.update(
                {
                    "status": status,
                    "run": run_counts,
                    "generation": published["generation"] if published else None,
                    "cumulative": published["statistics"] if published else {},
                }
            )
            atomic_json(state_dir / "last_run.json", metrics)
            logging.info("Run report: %s", json.dumps(metrics, sort_keys=True))
        return metrics
