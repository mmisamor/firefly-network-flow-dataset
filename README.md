# FireflyFlow

FireflyFlow v1.0.0 contains 312,313,046 TCP flow records reconstructed from
626,299,271 SciTags Firefly events reported by XRootD and collected through
ESnet Stardust. The dataset has 28 fields and is distributed as 32 Parquet
partitions by UTC flow start date. Download the data, field dictionary, and
validation results from [Zenodo](https://doi.org/10.5281/zenodo.24744888).

## Technical Report

Misa Moreira, C. (2026). **FireflyFlow: A Month of Scientific Network Flow Telemetry.** Zenodo. https://doi.org/10.5281/zenodo.24837849

## Read the release

With Python 3.10 or later and [uv](https://docs.astral.sh/uv/) on Linux or macOS,
install the pinned dependencies from the repository root.

```bash
uv sync --locked
```

Save the downloaded sample as `data/fireflyflow-v1/sample.parquet` and inspect it
with DuckDB.

```bash
uv run --locked python - <<'PY'
import duckdb

duckdb.sql("""
    SELECT "meta.ip_version", start_rtt, end_rtt, delta_rtt
    FROM read_parquet('data/fireflyflow-v1/sample.parquet')
    LIMIT 5
""").show()
PY
```

The sample contains the first 1,024 stored rows from each nominal day. For
monthly statistics, read the `flows-*.parquet` files from the Zenodo release.
Use `sha256sum -c SHA256SUMS` in the download directory to verify the release
files, or `shasum -a 256 -c SHA256SUMS` on macOS.

## Reconstruct and validate the month

The collection query selects `meta.syslog.app_name.keyword = xrootd` from the
Stardust `stardust_firefly` index by event `@timestamp`. The start date is
inclusive and the end date is exclusive, both in UTC. A fresh export requires
access to the source index and its historical events. If you have the original
hourly event Parquet files, place them in `data/firefly_events/` and start with
`validate_data`. Use a fresh checkout for a clean reconstruction.

```bash
uv run --locked python -m scripts.dataset.fetch_data --start 2026-10-08 --end 2026-11-08
uv run --locked python -m scripts.dataset.validate_data
uv run --locked python -m scripts.dataset.reconstruct_flows --memory-limit 8GB
uv run --locked python -m scripts.dataset.validate_flows --memory-limit 8GB
```

Reconstruction pairs one start and one end event per `(meta.id, start)`,
requires ordered timestamps and finite RTTs, and computes
`delta_rtt = end_rtt - start_rtt`. It keeps original transfer fields and
produces a 30-field snapshot. Read the active partitions from
`data/firefly_flows/manifest.json`. The validator writes
`data/analysis/flows_validation.json`. The full month requires disk space for
the hourly data, the reconstruction state, the flow files, and DuckDB's
temporary files.

The Zenodo release projects the same rows onto 28 fields by dropping
`endpoints_match` and `endpoints_reversed`. Once reconstruction is complete,
the following command applies that projection to the manifest's partitions.
Use the Zenodo files and checksums for the archived release.

```bash
uv run --locked python - <<'PY'
import json
from pathlib import Path

import duckdb

root = Path("data/firefly_flows")
out = Path("data/fireflyflow-projection")
out.mkdir()
partitions = json.loads((root / "manifest.json").read_text())["partitions"]
with duckdb.connect() as con:
    for day, path in sorted(partitions.items()):
        con.read_parquet(str(root / path), hive_partitioning=False).project(
            "* EXCLUDE (endpoints_match, endpoints_reversed)"
        ).write_parquet(str(out / f"flows-{day}.parquet"))
PY
```

The source revision recorded in the Zenodo manifest is
`4e95614da4192ac76efa9ac06de93a2353a1bd41`. This repository preserves the
collection, reconstruction, and validation modules from that revision.

## Run the tests

```bash
uv run --locked python -m unittest discover -s tests
```

## Documentation

[FireflyFlow: A Month of Scientific Network Flow Telemetry](docs/FireflyFlow_Dataset.pdf)

## License

The code is licensed under the [GNU Affero General Public License v3.0](LICENSE).
The dataset is licensed under [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/).
