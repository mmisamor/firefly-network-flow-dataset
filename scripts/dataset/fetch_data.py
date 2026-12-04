import argparse
import logging
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from scripts.dataset.flow_dataset import file_lock

ES_URL = "https://el.gc1.prod.stardust.es.net:9200"
INDEX = "stardust_firefly"
OUTPUT_DIR = Path("data/firefly_events")

BATCH_SIZE = 10_000
ROW_GROUP_SIZE = 200_000
HOUR_PAUSE_SECONDS = 5
PIT_KEEP_ALIVE = "2m"
EXPECTED_ROWS_KEY = b"firefly.expected_rows"

# Use UTC timestamps for the export interval.
START_DATE = "2026-10-08T00:00:00Z"
END_DATE = "2026-10-15T00:00:00Z"

FIELDS = [
    "meta.id",
    "meta.state",
    "@timestamp",
    "start",
    "end",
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
    "values.netlink.rtt",
    "duration",
    "throughput",
    "values.usage.sent",
    "values.usage.received",
    "total_bytes",
]

INTEGER_FIELDS = {
    "meta.src_port",
    "meta.dst_port",
    "meta.cric.src.asn",
    "meta.cric.dst.asn",
    "meta.activity_id",
    "meta.ip_version",
    "duration",
    "values.usage.sent",
    "values.usage.received",
    "total_bytes",
}

FLOAT_FIELDS = {
    "values.netlink.rtt",
    "throughput",
}

FIELD_PATHS = {field: field.split(".") for field in FIELDS}


class PointInTimeExpired(RuntimeError):
    pass


def create_session() -> requests.Session:
    session = requests.Session()

    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST", "DELETE"],
    )

    session.mount("https://", HTTPAdapter(max_retries=retry))

    return session


def request(
    session: requests.Session,
    method: str,
    endpoint: str,
    body: dict | None = None,
) -> dict:
    response = session.request(
        method,
        f"{ES_URL}{endpoint}",
        json=body,
        timeout=120,
    )
    retries = getattr(getattr(response, "raw", None), "retries", None)
    if retries and retries.history:
        outcomes = [
            entry.status or type(entry.error).__name__ for entry in retries.history
        ]
        logging.warning("Elasticsearch retried %s %s: %s", method, endpoint, outcomes)
    if not response.ok:
        message = f"Elasticsearch HTTP {response.status_code}: {response.text[:2000]}"
        if endpoint.startswith("/_search") and (
            "search_context_missing_exception" in response.text
            or "point_in_time_missing_exception" in response.text
        ):
            raise PointInTimeExpired(message)
        raise RuntimeError(message)

    result = response.json()

    if "error" in result:
        raise RuntimeError(result["error"])

    return result


def get_nested(record: dict, path: list[str]):
    value = record

    for key in path:
        if not isinstance(value, dict):
            return None

        value = value.get(key)

        if value is None:
            return None

    return value


def get_field_type(field: str) -> pa.DataType:
    if field in INTEGER_FIELDS:
        return pa.int64()

    if field in FLOAT_FIELDS:
        return pa.float64()

    return pa.string()


SCHEMA = pa.schema([pa.field(field, get_field_type(field)) for field in FIELDS])


def to_arrow_table(hits: list[dict]) -> pa.Table:
    sources = [hit["_source"] for hit in hits]
    columns = {
        field: [get_nested(source, path) for source in sources]
        for field, path in FIELD_PATHS.items()
    }

    return pa.Table.from_pydict(columns, schema=SCHEMA)


def build_query(start: datetime, end: datetime) -> dict:
    return {
        "bool": {
            "filter": [
                {
                    "range": {
                        "@timestamp": {
                            "gte": start.isoformat(),
                            "lt": end.isoformat(),
                        }
                    }
                },
                {"term": {"meta.syslog.app_name.keyword": "xrootd"}},
            ]
        }
    }


def hourly_path(output_dir: Path, start: datetime, end: datetime) -> Path:
    start_label = start.strftime("%Y%m%dT%H%M%S")
    end_label = end.strftime("%Y%m%dT%H%M%S")
    return output_dir / f"firefly_{start_label}_{end_label}.parquet"


def inspect_hour(path: Path, expected: int | None = None) -> tuple[int, bool]:
    metadata = pq.read_metadata(path)
    if not metadata.schema.to_arrow_schema().equals(SCHEMA, check_metadata=False):
        raise ValueError(f"{path}: unexpected Parquet schema")
    saved_count = (metadata.metadata or {}).get(EXPECTED_ROWS_KEY)
    if saved_count is not None and metadata.num_rows != int(saved_count):
        raise ValueError(f"{path}: Parquet row count differs from saved source count")
    if expected is not None and (saved_count is None or metadata.num_rows != expected):
        raise ValueError(
            f"{path}: Parquet validation failed for {expected:,} expected rows"
        )
    return metadata.num_rows, saved_count is not None


def write_hour(
    session: requests.Session,
    start: datetime,
    end: datetime,
    path: Path,
    page_size: int,
    row_group_size: int,
    stop: Event | None,
) -> int:
    hour = start.isoformat()
    begun = time.monotonic()
    search_seconds = arrow_seconds = parquet_seconds = 0.0
    pages = total = buffered_rows = 0
    next_progress = 50_000
    buffer: list[pa.Table] = []
    expected = None
    pit_id = None
    search_after = None
    try:
        response = request(
            session,
            "POST",
            f"/{INDEX}/_pit?keep_alive={PIT_KEEP_ALIVE}",
        )
        pit_id = response["id"]
        shards = response.get("_shards", {})
        if shards.get("failed", 0):
            raise RuntimeError(f"Elasticsearch PIT shard failures: {shards}")
        query = build_query(start, end)
        with pq.ParquetWriter(path, SCHEMA, compression="zstd") as writer:
            while expected is None or total < expected:
                if stop is not None and stop.is_set():
                    raise CancelledError()
                body = {
                    "size": page_size,
                    "query": query,
                    "_source": FIELDS,
                    "pit": {"id": pit_id, "keep_alive": PIT_KEEP_ALIVE},
                    "sort": [{"_shard_doc": "asc"}],
                    "track_total_hits": expected is None,
                }
                if search_after is not None:
                    body["search_after"] = search_after

                phase = time.monotonic()
                response = request(
                    session, "POST", "/_search?allow_partial_search_results=false", body
                )
                search_seconds += time.monotonic() - phase
                pages += 1
                pit_id = response.get("pit_id", pit_id)
                if response.get("timed_out") or response.get("terminated_early"):
                    raise RuntimeError(
                        f"Elasticsearch returned an incomplete page for {hour}"
                    )
                shards = response["_shards"]
                if shards["failed"]:
                    raise RuntimeError(f"Elasticsearch shard failures: {shards}")

                result = response["hits"]
                if expected is None:
                    count = result.get("total")
                    if (
                        not isinstance(count, dict)
                        or count.get("relation") != "eq"
                        or type(count.get("value")) is not int
                        or count["value"] < 0
                    ):
                        raise RuntimeError(
                            f"Elasticsearch did not return an exact count for {hour}"
                        )
                    expected = count["value"]
                    writer.add_key_value_metadata({EXPECTED_ROWS_KEY: str(expected)})

                hits = result["hits"]
                if total + len(hits) > expected or (not hits and total < expected):
                    raise RuntimeError(
                        f"{hour}: got {total + len(hits):,} rows, expected {expected:,}"
                    )
                if not hits:
                    break

                phase = time.monotonic()
                for hit in hits:
                    sort = hit["sort"]
                    if (
                        len(sort) != 1
                        or type(sort[0]) is not int
                        or (search_after is not None and sort <= search_after)
                    ):
                        raise RuntimeError(
                            f"{hour}: invalid or repeated PIT sort value"
                        )
                    search_after = sort
                buffer.append(to_arrow_table(hits))
                buffered_rows += len(hits)
                total += len(hits)
                arrow_seconds += time.monotonic() - phase

                if buffered_rows >= row_group_size:
                    phase = time.monotonic()
                    table = pa.concat_tables(buffer)
                    complete = buffered_rows // row_group_size * row_group_size
                    writer.write_table(table.slice(0, complete), row_group_size)
                    buffered_rows -= complete
                    buffer = [table.slice(complete)] if buffered_rows else []
                    parquet_seconds += time.monotonic() - phase
                if total >= next_progress:
                    logging.info(
                        "%s: %s / %s records", hour, f"{total:,}", f"{expected:,}"
                    )
                    next_progress = (total // 50_000 + 1) * 50_000

            if buffer:
                phase = time.monotonic()
                writer.write_table(pa.concat_tables(buffer), row_group_size)
                parquet_seconds += time.monotonic() - phase
        inspect_hour(path, expected)
    finally:
        if pit_id is not None:
            try:
                request(session, "DELETE", "/_pit", {"id": pit_id})
            except Exception as exc:
                logging.warning("Could not close PIT for %s: %s", hour, exc)

    elapsed = time.monotonic() - begun
    logging.info(
        "%s: verified %s rows in %d pages, %.1f MB, %.1fs (%.0f rows/s; "
        "search + JSON %.1fs, Arrow %.1fs, Parquet writes %.1fs)",
        hour,
        f"{total:,}",
        pages,
        path.stat().st_size / 1e6,
        elapsed,
        total / elapsed,
        search_seconds,
        arrow_seconds,
        parquet_seconds,
    )
    return total


def download_hour(
    session: requests.Session,
    start: datetime,
    end: datetime,
    *,
    output_dir: Path = OUTPUT_DIR,
    page_size: int = BATCH_SIZE,
    row_group_size: int = ROW_GROUP_SIZE,
    stop: Event | None = None,
) -> int | None:
    output = hourly_path(output_dir, start, end)
    if output.exists():
        count, verified = inspect_hour(output)
        if count:
            status = (
                "verified source count"
                if verified
                else "legacy file, no saved source count"
            )
            logging.info("Skipping %s (%s rows; %s)", output.name, f"{count:,}", status)
            return None
        logging.info("Rechecking previously empty hour %s", start.isoformat())

    partial = output.with_suffix(".parquet.partial")
    for attempt in range(2):
        try:
            logging.info("Downloading %s", start.isoformat())
            total = write_hour(
                session, start, end, partial, page_size, row_group_size, stop
            )
            if not total:
                raise RuntimeError(
                    f"No matching XRootD events for [{start.isoformat()}, "
                    f"{end.isoformat()}). Check Stardust coverage or retention. "
                    "Rerun to retry this hour."
                )
            partial.replace(output)
            return total
        except PointInTimeExpired:
            if attempt:
                raise
            logging.warning(
                "PIT expired for %s; restarting the whole hour", start.isoformat()
            )
        finally:
            partial.unlink(missing_ok=True)


def utc_hour(value: str) -> datetime:
    try:
        if len(value) == 10:
            value += "T00:00:00Z"
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if instant.tzinfo is not None:
            instant = instant.astimezone(timezone.utc)
            if not (instant.minute or instant.second or instant.microsecond):
                return instant
    except ValueError:
        pass
    raise argparse.ArgumentTypeError(
        "use a UTC date (2026-10-15) or hour boundary (2026-10-15T13:00:00Z)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export XRootD Firefly events to Parquet.",
        epilog="With neither date supplied, use the October 8–14, 2026 reference week.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--start", type=utc_hour, help="inclusive UTC date or hour")
    parser.add_argument("--end", type=utc_hour, help="exclusive UTC date or hour")
    parser.add_argument(
        "--output-dir", type=Path, default=OUTPUT_DIR, help="hourly file directory"
    )
    tuning = parser.add_argument_group("optional performance tuning")
    tuning.add_argument(
        "--workers", type=int, default=2, help="concurrent hourly exports"
    )
    tuning.add_argument(
        "--page-size", type=int, default=BATCH_SIZE, help="events per API page"
    )
    tuning.add_argument(
        "--row-group-size",
        type=int,
        default=ROW_GROUP_SIZE,
        help="rows per Parquet row group",
    )
    args = parser.parse_args()
    if (args.start is None) != (args.end is None):
        parser.error("provide --start and --end together")
    window_start = args.start or utc_hour(START_DATE)
    window_end = args.end or utc_hour(END_DATE)
    if window_end <= window_start:
        parser.error("--end must be after --start")
    if args.workers < 1 or args.row_group_size < 1:
        parser.error("--workers and --row-group-size must be positive")
    if not 1 <= args.page_size <= 10_000:
        parser.error("--page-size must be between 1 and 10000")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    step = timedelta(hours=1)
    hours = [
        window_start + i * step for i in range((window_end - window_start) // step)
    ]
    workers = min(args.workers, len(hours))
    stop = Event()

    def run_hours(starts: list[datetime]) -> None:
        with create_session() as session:
            for start in starts:
                if stop.is_set():
                    return
                try:
                    rows = download_hour(
                        session,
                        start,
                        start + step,
                        output_dir=args.output_dir,
                        page_size=args.page_size,
                        row_group_size=args.row_group_size,
                        stop=stop,
                    )
                except CancelledError:
                    return
                if rows is not None:
                    stop.wait(HOUR_PAUSE_SECONDS)

    started = time.monotonic()
    with file_lock(args.output_dir / ".fetch.lock"):
        logging.info(
            "Exporting %d UTC hours [%s, %s) with %d workers, page size %d, "
            "row group size %d, output %s",
            len(hours),
            window_start.isoformat(),
            window_end.isoformat(),
            workers,
            args.page_size,
            args.row_group_size,
            args.output_dir,
        )
        if workers == 1:
            run_hours(hours)
        else:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [
                    executor.submit(run_hours, hours[i::workers])
                    for i in range(workers)
                ]
                try:
                    for future in as_completed(futures):
                        future.result()
                finally:
                    stop.set()
        paths = [hourly_path(args.output_dir, start, start + step) for start in hours]
        total_size = sum(path.stat().st_size for path in paths)
    logging.info(
        "Export complete: %d hourly files (%.2f GB) in %.1fs",
        len(paths),
        total_size / 1e9,
        time.monotonic() - started,
    )


if __name__ == "__main__":
    main()
