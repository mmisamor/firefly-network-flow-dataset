import argparse
import json
import math
from datetime import date, datetime
from pathlib import Path

import duckdb

from scripts.dataset.flow_dataset import flow_snapshot, parquet_source

INPUT_FILE = Path("data/firefly_flows")
OUTPUT_FILE = Path("data/analysis/flows_validation.json")
TEMP_DIR = Path("data/analysis/.tmp/duckdb")

REQUIRED_FIELDS = (
    "flow_id",
    "flow_start",
    "flow_end",
    "start_rtt",
    "end_rtt",
    "delta_rtt",
)
KEY_FIELDS = ("flow_id", "flow_start")
RTT_FIELDS = ("start_rtt", "end_rtt", "delta_rtt")
NETWORK_FIELDS = (
    "meta.src_ip",
    "meta.dst_ip",
    "meta.src_port",
    "meta.dst_port",
    "meta.ip_version",
    "meta.cric.src.name",
    "meta.cric.dst.name",
    "meta.cric.src.asn",
    "meta.cric.dst.asn",
)
DISTRIBUTION_FIELDS = (
    "meta.application",
    "meta.experiment_name",
    "meta.protocol",
)
ENDPOINT_FLAGS = ("endpoints_match", "endpoints_reversed", "start_fields_match")
RTT_ABSOLUTE_TOLERANCE = 1e-9
RTT_RELATIVE_TOLERANCE = 1e-9
DURATION_TOLERANCE_SECONDS = 1.0
MAX_DISTRIBUTION_VALUES = 100


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def missing_condition(name: str, data_type: str) -> str:
    field = quote_identifier(name)
    if data_type.upper().startswith(("VARCHAR", "TEXT", "STRING", "CHAR")):
        return f"({field} IS NULL OR trim({field}) = '')"
    return f"{field} IS NULL"


def percentage(count: int | None, total: int) -> float | None:
    if count is None or total == 0:
        return None
    return round(100 * count / total, 4)


def add_finding(
    findings: list[dict],
    check: str,
    count: int | None,
    total: int,
    message: str,
) -> None:
    findings.append(
        {
            "check": check,
            "count": count,
            "percentage": percentage(count, total),
            "message": message,
        }
    )


def json_safe(value: object) -> object:
    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [json_safe(item) for item in value]
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def write_report(path: Path, report: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as output:
        json.dump(json_safe(report), output, indent=2, ensure_ascii=False)
        output.write("\n")


def missing_value_counts(
    con: duckdb.DuckDBPyConnection, schema: dict[str, str]
) -> tuple[int, dict[str, int]]:
    expressions = ["count(*) AS total_flows"]
    aliases = {}
    for index, (name, data_type) in enumerate(schema.items()):
        alias = f"missing_{index}"
        expressions.append(
            f"count(*) FILTER (WHERE {missing_condition(name, data_type)}) "
            f"AS {alias}"
        )
        aliases[name] = alias

    row = con.execute(f"SELECT {', '.join(expressions)} FROM flows").fetchone()
    values = dict(zip([column[0] for column in con.description], row))
    return values["total_flows"], {
        name: values[alias] for name, alias in aliases.items()
    }


def category_distribution(
    con: duckdb.DuckDBPyConnection,
    field: str,
    data_type: str,
    total_flows: int,
) -> dict:
    name = quote_identifier(field)
    missing = missing_condition(field, data_type)
    category = f"CASE WHEN {missing} THEN '(missing)' ELSE CAST({name} AS VARCHAR) END"
    rows = con.execute(
        f"""
        WITH grouped AS (
            SELECT {category} AS category, count(*) AS flow_count
            FROM flows
            GROUP BY 1
        )
        SELECT category,
               flow_count,
               100.0 * flow_count / NULLIF(?, 0) AS percentage,
               count(*) OVER () AS distinct_categories
        FROM grouped
        ORDER BY flow_count DESC, category
        LIMIT ?
        """,
        [total_flows, MAX_DISTRIBUTION_VALUES],
    ).fetchall()

    distinct_categories = rows[0][3] if rows else 0
    return {
        "distinct_categories": distinct_categories,
        "shown_categories": len(rows),
        "omitted_categories": distinct_categories - len(rows),
        "top_values": [
            {
                "value": row[0],
                "flow_count": row[1],
                "percentage": round(row[2], 4) if row[2] is not None else None,
            }
            for row in rows
        ],
    }


def transfer_diagnostics(con, schema, total, warnings):
    from scripts.dataset.reconstruct_flows import TRANSFER_FIELDS

    result = {
        "fields": {},
        "semantics_confirmed": False,
        "interpretation": "Diagnostics only; no measurements are removed. Counter scope and duration/throughput units are unverified.",
    }
    for field in TRANSFER_FIELDS:
        if field not in schema:
            result["fields"][field] = {"available": False}
            continue
        q = quote_identifier(field)
        row = con.execute(f"""SELECT count(*) FILTER (WHERE {q} IS NULL),
            count(*) FILTER (WHERE isfinite({q}) AND {q} < 0),
            count(*) FILTER (WHERE {q} IS NOT NULL AND NOT isfinite({q})),
            count(*) FILTER (WHERE {q} = 0) FROM flows""").fetchone()
        result["fields"][field] = dict(
            available=True,
            missing_count=row[0],
            missing_percentage=percentage(row[0], total),
            negative_count=row[1],
            non_finite_count=row[2],
            zero_count=row[3],
        )
        for label, n in (("negative", row[1]), ("non_finite", row[2])):
            if n:
                add_finding(
                    warnings,
                    f"transfer.{field}.{label}",
                    n,
                    total,
                    "Reported measurement retained; investigate source semantics and producer behavior.",
                )
    result["byte_counter_comparisons"] = {}
    comparisons = {
        "total_equals_end_counter_sum": ("end_bytes_sent", "end_bytes_received"),
        "total_equals_counter_difference_sum": (
            "start_bytes_sent",
            "start_bytes_received",
            "end_bytes_sent",
            "end_bytes_received",
        ),
    }
    for label, fields in comparisons.items():
        if not {"total_bytes", *fields} <= schema.keys():
            result["byte_counter_comparisons"][label] = {"available": False}
            continue
        # HUGEINT preserves int64 counters exactly and prevents int64 sum overflow.
        expression = (
            "cast(end_bytes_sent AS HUGEINT) + cast(end_bytes_received AS HUGEINT)"
        )
        if len(fields) == 4:
            expression += " - cast(start_bytes_sent AS HUGEINT) - cast(start_bytes_received AS HUGEINT)"
        valid = " AND ".join(f"{f} IS NOT NULL" for f in ("total_bytes", *fields))
        n, matches = con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE total_bytes = {expression}) FROM flows WHERE {valid}"
        ).fetchone()
        result["byte_counter_comparisons"][label] = {
            "available": True,
            "comparable_count": n,
            "equal_count": matches,
            "different_count": n - matches,
            "status": "conditional_diagnostic",
            "assumption": "Same per-flow scope and compatible endpoint counters; cumulative counter interpretation additionally required for the difference hypothesis. Not established by numerical agreement.",
        }
    result["reported_duration_comparison"] = {
        "available": "reported_duration" in schema,
        "unit": "source_unit_unverified",
        "status": "conditional_diagnostic",
    }
    if "reported_duration" in schema:
        hypotheses = {}
        for unit, divisor in (
            ("seconds", 1),
            ("milliseconds", 1000),
            ("microseconds", 1000000),
        ):
            n, differences = con.execute(
                f"""SELECT count(*), count(*) FILTER (
                WHERE abs(epoch(checked_end - checked_start) - reported_duration::DOUBLE / {divisor}) > 1)
                FROM typed_flows WHERE isfinite(checked_start) AND isfinite(checked_end)
                AND checked_end >= checked_start AND isfinite(reported_duration)"""
            ).fetchone()
            hypotheses[unit] = {
                "comparable_count": n,
                "different_count": differences,
                "tolerance_seconds": 1.0,
            }
        result["reported_duration_comparison"]["unit_hypotheses"] = hypotheses
        result["reported_duration_comparison"][
            "interpretation"
        ] = "No unit is selected or confirmed; count differences under each stated conversion hypothesis. Original values are unchanged."
    result["throughput_tail"] = {"available": "throughput" in schema}
    if "throughput" in schema:
        p99, p999, maximum = con.execute(
            "SELECT approx_quantile(throughput, 0.99), approx_quantile(throughput, 0.999), max(throughput) FROM flows WHERE isfinite(throughput)"
        ).fetchone()
        above99, above999 = con.execute(
            "SELECT count(*) FILTER (WHERE throughput > ?), count(*) FILTER (WHERE throughput > ?) FROM flows WHERE isfinite(throughput)",
            [p99, p999],
        ).fetchone()
        result["throughput_tail"].update(
            unit="source_unit_unverified",
            p99=p99,
            p999=p999,
            maximum=maximum,
            above_p99_count=above99,
            above_p999_count=above999,
            method="Approximate quantile thresholds; exact exceedance counts. Unusual does not mean invalid.",
        )
    return result


def inspect_flows(
    input_file: Path,
    output_file: Path,
    temp_dir: Path,
    threads: int,
    memory_limit: str,
) -> dict:
    temp_dir.mkdir(parents=True, exist_ok=True)
    with flow_snapshot(input_file) as paths, duckdb.connect() as con:
        source = parquet_source(paths)
        con.execute(f"SET threads = {threads}")
        con.execute(f"SET memory_limit = {quote_string(memory_limit)}")
        con.execute(f"SET temp_directory = {quote_string(str(temp_dir.resolve()))}")
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"CREATE VIEW flows AS SELECT * FROM {source}")

        schema_rows = con.execute("DESCRIBE SELECT * FROM flows").fetchall()
        schema = {row[0]: row[1] for row in schema_rows}
        schema_report = [
            {"name": name, "type": data_type} for name, data_type in schema.items()
        ]
        file_size = sum(path.stat().st_size for path in paths)
        dataset = {
            "path": str(input_file),
            "flow_count": None,
            "file_size_bytes": file_size,
            "file_size_gb": round(file_size / 1e9, 3),
            "schema": schema_report,
            "missing_values": {},
        }

        errors = []
        warnings = []
        absent_fields = sorted(set(REQUIRED_FIELDS) - schema.keys())
        if absent_fields:
            total_flows, missing_counts = missing_value_counts(con, schema)
            dataset["flow_count"] = total_flows
            dataset["missing_values"] = {
                name: {
                    "count": count,
                    "percentage": percentage(count, total_flows),
                }
                for name, count in missing_counts.items()
            }
            add_finding(
                errors,
                "required_schema_fields",
                len(absent_fields),
                total_flows,
                f"Required reconstructed-flow fields are missing: {absent_fields}",
            )
            report = {
                "dataset": dataset,
                "validation": {
                    "status": "ERROR",
                    "error_count": len(errors),
                    "warning_count": 0,
                    "errors": errors,
                    "warnings": [],
                },
            }
            write_report(output_file, report)
            return report

        start_missing = missing_condition("flow_start", schema["flow_start"])
        end_missing = missing_condition("flow_end", schema["flow_end"])
        valid_start = "checked_start IS NOT NULL AND isfinite(checked_start)"
        valid_end = "checked_end IS NOT NULL AND isfinite(checked_end)"
        valid_times = f"{valid_start} AND {valid_end}"
        valid_duration = f"{valid_times} AND checked_end >= checked_start"
        duration = "epoch(checked_end) - epoch(checked_start)"

        reported_duration = (
            f"try_cast({quote_identifier('duration')} AS DOUBLE)"
            if "duration" in schema
            else "NULL::DOUBLE"
        )
        con.execute(f"""
            CREATE TEMP VIEW typed_flows AS
            SELECT *,
                   try_cast("flow_start" AS TIMESTAMPTZ) AS checked_start,
                   try_cast("flow_end" AS TIMESTAMPTZ) AS checked_end,
                   {reported_duration} AS reported_duration_seconds
            FROM flows
            """)

        expressions = ["count(*) AS total_flows"]
        missing_aliases = {}
        for index, (name, data_type) in enumerate(schema.items()):
            alias = f"missing_{index}"
            expressions.append(
                f"count(*) FILTER (WHERE {missing_condition(name, data_type)}) "
                f"AS {alias}"
            )
            missing_aliases[name] = alias

        expressions.extend(
            [
                f"count(*) FILTER (WHERE {start_missing}) AS missing_start_time",
                f"count(*) FILTER (WHERE NOT {start_missing} AND "
                "(checked_start IS NULL OR NOT isfinite(checked_start))) "
                "AS invalid_start_time",
                f"count(*) FILTER (WHERE {end_missing}) AS missing_end_time",
                f"count(*) FILTER (WHERE NOT {end_missing} AND "
                "(checked_end IS NULL OR NOT isfinite(checked_end))) "
                "AS invalid_end_time",
                f"count(*) FILTER (WHERE {valid_times} "
                "AND checked_end < checked_start) "
                "AS end_before_start",
                f"count(*) FILTER (WHERE {valid_duration}) AS duration_count",
                f"min({duration}) FILTER (WHERE {valid_duration}) "
                "AS duration_min_seconds",
                f"max({duration}) FILTER (WHERE {valid_duration}) "
                "AS duration_max_seconds",
                f"avg({duration}) FILTER (WHERE {valid_duration}) "
                "AS duration_average_seconds",
                f"CAST(min(checked_start) FILTER (WHERE {valid_start}) AS VARCHAR) "
                "AS flow_start_minimum",
                f"CAST(max(checked_start) FILTER (WHERE {valid_start}) AS VARCHAR) "
                "AS flow_start_maximum",
            ]
        )

        for field in RTT_FIELDS:
            value = quote_identifier(field)
            finite = f"isfinite({value})"
            expressions.extend(
                [
                    f"count(*) FILTER (WHERE {value} IS NOT NULL AND NOT {finite}) "
                    f"AS {field}_non_finite",
                    f"count(*) FILTER (WHERE {finite} AND {value} < 0) "
                    f"AS {field}_negative",
                    f"count(*) FILTER (WHERE {finite} AND {value} = 0) "
                    f"AS {field}_zero",
                    f"approx_quantile({value}, 0.01) FILTER (WHERE {finite}) "
                    f"AS {field}_p01",
                    f"approx_quantile({value}, 0.99) FILTER (WHERE {finite}) "
                    f"AS {field}_p99",
                ]
            )

        start_rtt, end_rtt, delta_rtt = map(quote_identifier, RTT_FIELDS)
        finite_rtts = (
            f"isfinite({start_rtt}) AND isfinite({end_rtt}) AND isfinite({delta_rtt})"
        )
        delta_mismatch = (
            f"abs({delta_rtt} - ({end_rtt} - {start_rtt})) > "
            f"greatest({RTT_ABSOLUTE_TOLERANCE}, "
            f"{RTT_RELATIVE_TOLERANCE} * abs({end_rtt} - {start_rtt}))"
        )
        expressions.extend(
            [
                f"count(*) FILTER (WHERE NOT coalesce(({finite_rtts}), false)) "
                "AS invalid_rtt_change",
                f"count(*) FILTER (WHERE {finite_rtts} AND {delta_mismatch}) "
                "AS delta_rtt_mismatch",
            ]
        )

        for field in ("meta.src_port", "meta.dst_port"):
            if field in schema:
                value = quote_identifier(field)
                expressions.append(
                    f"count(*) FILTER (WHERE try_cast({value} AS BIGINT) < 0 "
                    f"OR try_cast({value} AS BIGINT) > 65535 "
                    f"OR (NOT {missing_condition(field, schema[field])} "
                    f"AND try_cast({value} AS BIGINT) IS NULL)) "
                    f"AS invalid_{field.replace('.', '_')}"
                )

        ip_fields_available = all(
            field in schema
            for field in ("meta.src_ip", "meta.dst_ip", "meta.ip_version")
        )
        if ip_fields_available:
            ip_version = 'try_cast("meta.ip_version" AS INTEGER)'
            for label, field in (
                ("source", "meta.src_ip"),
                ("destination", "meta.dst_ip"),
            ):
                ip = quote_identifier(field)
                missing_ip = missing_condition(field, schema[field])
                expressions.append(
                    f"count(*) FILTER (WHERE NOT {missing_ip} AND "
                    f"(({ip_version} = 4 AND strpos(CAST({ip} AS VARCHAR), ':') > 0) "
                    f"OR ({ip_version} = 6 "
                    f"AND strpos(CAST({ip} AS VARCHAR), ':') = 0))) "
                    f"AS {label}_ip_version_mismatch"
                )
            missing_src = missing_condition("meta.src_ip", schema["meta.src_ip"])
            missing_dst = missing_condition("meta.dst_ip", schema["meta.dst_ip"])
            expressions.append(
                f"count(*) FILTER (WHERE ({ip_version} IS NULL "
                f"OR {ip_version} NOT IN (4, 6)) "
                f"AND (NOT {missing_src} OR NOT {missing_dst})) AS unknown_ip_version"
            )

        for flag in ENDPOINT_FLAGS:
            if flag in schema:
                expressions.append(
                    f"count(*) FILTER (WHERE {quote_identifier(flag)} IS FALSE) "
                    f"AS {flag}_false"
                )
        if "endpoints_match" in schema and "endpoints_reversed" in schema:
            expressions.extend(
                [
                    "count(*) FILTER (WHERE endpoints_match IS FALSE "
                    "AND endpoints_reversed IS FALSE) AS endpoints_neither_match",
                    "count(*) FILTER (WHERE endpoints_match IS TRUE "
                    "AND endpoints_reversed IS TRUE) AS endpoints_both_match",
                ]
            )

        if "duration" in schema:
            duration_missing = missing_condition("duration", schema["duration"])
            expressions.extend(
                [
                    f"count(*) FILTER (WHERE NOT {duration_missing} AND "
                    "(reported_duration_seconds IS NULL OR "
                    "NOT isfinite(reported_duration_seconds))) "
                    "AS invalid_reported_duration",
                    f"count(*) FILTER (WHERE {valid_duration} AND "
                    "isfinite(reported_duration_seconds) AND "
                    f"abs({duration} - reported_duration_seconds) > "
                    f"{DURATION_TOLERANCE_SECONDS}) AS duration_mismatch",
                ]
            )

        con.execute(
            "CREATE TEMP TABLE summary AS SELECT "
            + ", ".join(expressions)
            + " FROM typed_flows"
        )
        summary_row = con.execute("SELECT * FROM summary").fetchone()
        summary = dict(zip([column[0] for column in con.description], summary_row))
        total_flows = summary["total_flows"]
        missing_counts = {
            name: summary[alias] for name, alias in missing_aliases.items()
        }
        dataset["flow_count"] = total_flows
        dataset["missing_values"] = {
            name: {
                "count": count,
                "percentage": percentage(count, total_flows),
            }
            for name, count in missing_counts.items()
        }

        duplicates = con.execute("""
            SELECT count(*) AS duplicate_combinations,
                   coalesce(sum(group_count - 1), 0) AS excess_rows,
                   coalesce(max(group_count), 0) AS maximum_multiplicity
            FROM (
                SELECT count(*) AS group_count
                FROM flows
                GROUP BY "flow_id", "flow_start"
                HAVING count(*) > 1
            ) duplicate_groups
            """).fetchone()

        percentile_counts = con.execute("""
            SELECT
                count(*) FILTER (WHERE isfinite(f.start_rtt)
                    AND f.start_rtt < s.start_rtt_p01) AS start_below_p01,
                count(*) FILTER (WHERE isfinite(f.start_rtt)
                    AND f.start_rtt > s.start_rtt_p99) AS start_above_p99,
                count(*) FILTER (WHERE isfinite(f.end_rtt)
                    AND f.end_rtt < s.end_rtt_p01) AS end_below_p01,
                count(*) FILTER (WHERE isfinite(f.end_rtt)
                    AND f.end_rtt > s.end_rtt_p99) AS end_above_p99,
                count(*) FILTER (WHERE isfinite(f.delta_rtt)
                    AND f.delta_rtt < s.delta_rtt_p01) AS delta_below_p01,
                count(*) FILTER (WHERE isfinite(f.delta_rtt)
                    AND f.delta_rtt > s.delta_rtt_p99) AS delta_above_p99
            FROM flows f CROSS JOIN summary s
            """).fetchone()

        for name, count in missing_counts.items():
            if count:
                target = errors if name in REQUIRED_FIELDS else warnings
                add_finding(
                    target,
                    f"missing_values.{name}",
                    count,
                    total_flows,
                    "Missing values were found in this field.",
                )

        if total_flows == 0:
            add_finding(
                errors,
                "dataset.empty",
                0,
                total_flows,
                "The Parquet file is empty.",
            )
        if duplicates[0]:
            add_finding(
                errors,
                "duplicate_flow_keys",
                duplicates[0],
                total_flows,
                "Duplicate (flow_id, flow_start) combinations were found.",
            )

        chronology = {
            "missing_start_timestamps": summary["missing_start_time"],
            "invalid_start_timestamps": summary["invalid_start_time"],
            "missing_end_timestamps": summary["missing_end_time"],
            "invalid_end_timestamps": summary["invalid_end_time"],
            "end_before_start": summary["end_before_start"],
            "calculated_duration_seconds": {
                "flow_count": summary["duration_count"],
                "minimum": summary["duration_min_seconds"],
                "maximum": summary["duration_max_seconds"],
                "average": summary["duration_average_seconds"],
            },
        }
        for check in (
            "missing_start_timestamps",
            "invalid_start_timestamps",
            "missing_end_timestamps",
            "invalid_end_timestamps",
            "end_before_start",
        ):
            if chronology[check]:
                add_finding(
                    errors,
                    f"chronology.{check}",
                    chronology[check],
                    total_flows,
                    "Flow timestamps failed chronology validation.",
                )

        if "duration" in schema:
            chronology["reported_duration_comparison"] = {
                "available": True,
                "unit": "seconds",
                "tolerance_seconds": DURATION_TOLERANCE_SECONDS,
                "mismatch_count": summary["duration_mismatch"],
                "invalid_reported_duration_count": summary["invalid_reported_duration"],
            }
            if summary["duration_mismatch"]:
                add_finding(
                    warnings,
                    "chronology.duration_mismatch",
                    summary["duration_mismatch"],
                    total_flows,
                    "Calculated and reported duration differ by more than one second.",
                )
            if summary["invalid_reported_duration"]:
                add_finding(
                    warnings,
                    "chronology.invalid_reported_duration",
                    summary["invalid_reported_duration"],
                    total_flows,
                    "Some reported durations are not finite numeric seconds.",
                )
        else:
            chronology["reported_duration_comparison"] = {
                "available": False,
                "reason": "The reconstructed flow schema does not contain duration.",
            }

        rtt = {}
        extreme_counts = dict(
            zip(
                (
                    "start_below_p01",
                    "start_above_p99",
                    "end_below_p01",
                    "end_above_p99",
                    "delta_below_p01",
                    "delta_above_p99",
                ),
                percentile_counts,
            )
        )
        for field, prefix in (
            ("start_rtt", "start"),
            ("end_rtt", "end"),
            ("delta_rtt", "delta"),
        ):
            rtt[field] = {
                "missing_count": missing_counts[field],
                "non_finite_count": summary[f"{field}_non_finite"],
                "negative_count": summary[f"{field}_negative"],
                "zero_count": summary[f"{field}_zero"],
                "extreme_below_p01_count": extreme_counts[f"{prefix}_below_p01"],
                "extreme_above_p99_count": extreme_counts[f"{prefix}_above_p99"],
                "approximate_p01": summary[f"{field}_p01"],
                "approximate_p99": summary[f"{field}_p99"],
            }
            if rtt[field]["non_finite_count"]:
                add_finding(
                    errors,
                    f"rtt.{field}.non_finite",
                    rtt[field]["non_finite_count"],
                    total_flows,
                    "Non-finite RTT values were found.",
                )
            if field in ("start_rtt", "end_rtt"):
                for kind in ("negative", "zero"):
                    count = rtt[field][f"{kind}_count"]
                    if count:
                        add_finding(
                            warnings,
                            f"rtt.{field}.{kind}",
                            count,
                            total_flows,
                            f"{kind.capitalize()} {field} values were found.",
                        )
            extreme_count = (
                rtt[field]["extreme_below_p01_count"]
                + rtt[field]["extreme_above_p99_count"]
            )
            if extreme_count:
                add_finding(
                    warnings,
                    f"rtt.{field}.extreme",
                    extreme_count,
                    total_flows,
                    "Values outside the approximate 1st and 99th percentiles "
                    "were found.",
                )

        rtt["delta_consistency"] = {
            "mismatch_count": summary["delta_rtt_mismatch"],
            "invalid_change_count": summary["invalid_rtt_change"],
            "absolute_tolerance": RTT_ABSOLUTE_TOLERANCE,
            "relative_tolerance": RTT_RELATIVE_TOLERANCE,
        }
        if summary["invalid_rtt_change"]:
            add_finding(
                errors,
                "rtt.invalid_change",
                summary["invalid_rtt_change"],
                total_flows,
                "At least one RTT value is missing or non-finite in these changes.",
            )
        if summary["delta_rtt_mismatch"]:
            add_finding(
                errors,
                "rtt.delta_rtt_mismatch",
                summary["delta_rtt_mismatch"],
                total_flows,
                "delta_rtt differs from end_rtt - start_rtt beyond tolerance.",
            )

        network_missing = {field: missing_counts.get(field) for field in NETWORK_FIELDS}
        network = {
            "missing_values": network_missing,
            "invalid_port_range": {
                "valid_inclusive_range": [0, 65535],
                "source_count": summary.get("invalid_meta_src_port"),
                "destination_count": summary.get("invalid_meta_dst_port"),
            },
            "ip_version": {
                "available": ip_fields_available,
                "method": "An IPv6 address contains a colon; an IPv4 address does not.",
                "source_mismatch_count": summary.get("source_ip_version_mismatch"),
                "destination_mismatch_count": summary.get(
                    "destination_ip_version_mismatch"
                ),
                "unknown_version_count": summary.get("unknown_ip_version"),
            },
            "endpoint_flags": {
                flag: {
                    "available": flag in schema,
                    "false_count": summary.get(f"{flag}_false"),
                }
                for flag in ENDPOINT_FLAGS
            },
        }

        for direction in ("source", "destination"):
            count = network["invalid_port_range"][f"{direction}_count"]
            if count:
                add_finding(
                    warnings,
                    f"network.invalid_{direction}_port",
                    count,
                    total_flows,
                    f"{direction.capitalize()} ports outside 0–65535 were found.",
                )
        if ip_fields_available:
            for direction in ("source", "destination"):
                count = network["ip_version"][f"{direction}_mismatch_count"]
                if count:
                    add_finding(
                        warnings,
                        f"network.{direction}_ip_version_mismatch",
                        count,
                        total_flows,
                        f"{direction.capitalize()} IP addresses disagree with "
                        "meta.ip_version.",
                    )
            if network["ip_version"]["unknown_version_count"]:
                add_finding(
                    warnings,
                    "network.unknown_ip_version",
                    network["ip_version"]["unknown_version_count"],
                    total_flows,
                    "IP version is not 4 or 6 for flows with an IP address.",
                )

        if "endpoints_match" in schema and "endpoints_reversed" in schema:
            network["endpoint_flags"]["neither_match_nor_reversed_count"] = summary[
                "endpoints_neither_match"
            ]
            network["endpoint_flags"]["both_match_and_reversed_count"] = summary[
                "endpoints_both_match"
            ]
            conflicts = (
                summary["endpoints_neither_match"] + summary["endpoints_both_match"]
            )
            if conflicts:
                add_finding(
                    warnings,
                    "network.endpoint_flags_conflict",
                    conflicts,
                    total_flows,
                    "Endpoint flags are contradictory or neither orientation matches.",
                )
        if summary.get("start_fields_match_false", 0):
            add_finding(
                warnings,
                "network.start_fields_match_false",
                summary["start_fields_match_false"],
                total_flows,
                "Some paired events differ in fields copied from the start event.",
            )

        flows_per_day_rows = con.execute("""
            SELECT CAST(checked_start AS DATE) AS flow_date, count(*) AS flow_count
            FROM typed_flows
            WHERE checked_start IS NOT NULL AND isfinite(checked_start)
            GROUP BY 1
            ORDER BY 1
            """).fetchall()
        flows_per_day = [
            {
                "date": row[0].isoformat(),
                "flow_count": row[1],
                "percentage": percentage(row[1], total_flows),
            }
            for row in flows_per_day_rows
        ]

        distributions = {}
        for field in DISTRIBUTION_FIELDS:
            if field in schema:
                distributions[field] = category_distribution(
                    con, field, schema[field], total_flows
                )
            else:
                distributions[field] = {"available": False}
                add_finding(
                    warnings,
                    f"coverage.{field}_unavailable",
                    None,
                    total_flows,
                    "This category field is missing from the Parquet schema.",
                )

        dataset["duplicate_flow_keys"] = {
            "fields": list(KEY_FIELDS),
            "duplicate_combinations": duplicates[0],
            "excess_rows": duplicates[1],
            "maximum_multiplicity": duplicates[2],
        }
        transfer = transfer_diagnostics(con, schema, total_flows, warnings)
        if "reported_duration" in schema:
            chronology["reported_duration_comparison"] = transfer[
                "reported_duration_comparison"
            ]
        report = {
            "transfer_measurements": transfer,
            "dataset": dataset,
            "chronology": chronology,
            "rtt": rtt,
            "network": network,
            "coverage": {
                "timezone": "UTC",
                "minimum_flow_start": summary["flow_start_minimum"],
                "maximum_flow_start": summary["flow_start_maximum"],
                "flows_per_day": flows_per_day,
                "distributions": distributions,
            },
            "validation": {
                "status": "ERROR" if errors else "WARNING" if warnings else "PASS",
                "error_count": len(errors),
                "warning_count": len(warnings),
                "errors": errors,
                "warnings": warnings,
            },
        }
        write_report(output_file, report)
        return report


def print_summary(report: dict, report_path: Path) -> None:
    dataset = report["dataset"]
    validation = report["validation"]
    print(f"Validation status: {validation['status']}")
    print(f"Flows: {dataset['flow_count']:,}")
    print(f"Parquet size: {dataset['file_size_gb']:.3f} GB")
    print(
        f"Errors: {validation['error_count']}; "
        f"warnings: {validation['warning_count']}"
    )
    for level, findings in (
        ("ERROR", validation["errors"]),
        ("WARNING", validation["warnings"]),
    ):
        for finding in findings[:5]:
            count = finding["count"]
            if count is None or finding["percentage"] is None:
                detail = finding["message"]
            else:
                detail = f"{count:,} ({finding['percentage']:.4f}%)"
            print(f"{level} {finding['check']}: {detail}")
    print(f"JSON report: {report_path}")


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate reconstructed Firefly flows with DuckDB."
    )
    parser.add_argument("--input", type=Path, default=INPUT_FILE)
    parser.add_argument("--output", type=Path, default=OUTPUT_FILE)
    parser.add_argument("--temp-dir", type=Path, default=TEMP_DIR)
    parser.add_argument("--threads", type=positive_int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    args = parser.parse_args()

    if not args.input.exists():
        parser.error(f"Flow dataset not found: {args.input}")

    report = inspect_flows(
        args.input,
        args.output,
        args.temp_dir,
        args.threads,
        args.memory_limit,
    )
    print_summary(report, args.output)
    if report["validation"]["status"] == "ERROR":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
