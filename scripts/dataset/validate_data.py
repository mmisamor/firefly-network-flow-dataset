import argparse
import logging
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from scripts.dataset.fetch_data import FIELDS, OUTPUT_DIR

FILE_PATTERN = re.compile(r"^firefly_(\d{8}T\d{6})_(\d{8}T\d{6})\.parquet$")


def validate_files(directory: Path) -> tuple[list[Path], list[tuple[str, str]]]:
    files = sorted(directory.glob("firefly_*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Parquet files found in {directory}")

    null_counts = Counter()
    states = Counter()
    total_rows = 0
    total_bytes = 0
    intervals = []
    bad_files = []
    schema = None

    for index, path in enumerate(files, 1):
        match = FILE_PATTERN.fullmatch(path.name)
        if not match:
            logging.warning("Unexpected filename: %s", path.name)
        else:
            start, end = (
                datetime.strptime(value, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
                for value in match.groups()
            )
            if end <= start:
                logging.warning("Invalid interval: %s", path.name)
            else:
                intervals.append((start, end, path.name))

        try:
            parquet = pq.ParquetFile(path)
            current_schema = parquet.schema_arrow
            missing = set(FIELDS) - set(current_schema.names)
            if missing:
                raise ValueError(f"Missing expected fields: {sorted(missing)}")
            if schema is None:
                schema = current_schema
            elif not current_schema.equals(schema):
                logging.warning("Schema mismatch: %s", path.name)

            total_rows += parquet.metadata.num_rows
            total_bytes += path.stat().st_size

            # Read only fields used for missing-value and lifecycle statistics.
            for batch in parquet.iter_batches(
                batch_size=100_000,
                columns=FIELDS,
            ):
                for name, column in zip(batch.schema.names, batch.columns):
                    null_counts[name] += column.null_count

                state_index = batch.schema.get_field_index("meta.state")
                states.update(batch.column(state_index).to_pylist())
        except Exception as exc:
            bad_files.append((path.name, str(exc)))
            logging.error("Failed to validate %s: %s", path.name, exc)

        if index % 10 == 0 or index == len(files):
            logging.info("Validated %d/%d files", index, len(files))

    intervals.sort()
    gaps = []
    overlaps = []
    for previous, current in zip(intervals, intervals[1:]):
        if current[0] > previous[1]:
            gaps.append((previous[1], current[0]))
        elif current[0] < previous[1]:
            overlaps.append((previous[2], current[2]))

    # Empty Parquet exports are valid, but their percentages have no denominator.
    percentage_denominator = max(total_rows, 1)

    print("\nParquet export summary")
    print(f"Files: {len(files):,}")
    print(f"Rows (metadata): {total_rows:,}")
    print(f"Size: {total_bytes / 1e9:.2f} GB")
    print(f"Unreadable/invalid files: {len(bad_files)}")
    if intervals:
        interval_end = max(interval[1] for interval in intervals)
        print(
            f"Filename interval: {intervals[0][0].isoformat()} "
            f"to {interval_end.isoformat()}"
        )
    print(f"Gaps between available intervals: {len(gaps)}")
    print(f"Overlapping intervals: {len(overlaps)}")
    for start, end in gaps[:10]:
        print(f"  Gap: {start.isoformat()} to {end.isoformat()}")
    for name, reason in bad_files[:10]:
        print(f"  Invalid: {name}: {reason}")

    print("\nLifecycle state counts")
    for state, count in states.most_common():
        percentage = count / percentage_denominator * 100
        print(f"{str(state):20s} {count:>15,} ({percentage:.2f}%)")

    print("\nMissing values by field")
    for field in FIELDS:
        count = null_counts[field]
        percentage = count / percentage_denominator * 100
        print(f"{field:30s} {count:>15,} ({percentage:6.2f}%)")

    return files, bad_files


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate exported XRootD Firefly Parquet files"
    )
    parser.add_argument("--input", type=Path, default=OUTPUT_DIR)
    parser.add_argument(
        "--expected-files",
        type=int,
        help="warn if the file count differs from this value",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    files, bad_files = validate_files(args.input)
    if args.expected_files is not None and len(files) != args.expected_files:
        logging.warning(
            "Expected %d files; found %d",
            args.expected_files,
            len(files),
        )

    if bad_files:
        raise SystemExit(
            "Some Parquet files failed validation; fix these before flow analysis"
        )


if __name__ == "__main__":
    main()
