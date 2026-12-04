"""Read one published snapshot."""

import fcntl
import json
from contextlib import contextmanager
from pathlib import Path


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def parquet_source(paths: list[Path]) -> str:
    names = ", ".join(sql_string(str(path)) for path in paths)
    return f"read_parquet([{names}], hive_partitioning=false)"


@contextmanager
def file_lock(path: Path, exclusive: bool = True):
    with path.open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


@contextmanager
def flow_snapshot(path: Path):
    path = path.resolve()
    if path.is_file():
        yield [path]
        return
    with file_lock(path / ".pipeline.lock", exclusive=False):
        manifest_file = path / "manifest.json"
        if not manifest_file.exists():
            legacy = path / "flows.parquet"
            if not legacy.exists():
                raise FileNotFoundError(f"No published flow dataset in {path}")
            yield [legacy]
            return
        manifest = json.loads(manifest_file.read_text())
        if manifest["version"] != 1:
            raise ValueError("Unsupported flow manifest version")
        names = list(manifest["partitions"].values()) or [manifest["empty_file"]]
        yield [path / name for name in names]


def performance_metrics(
    started: float, state_files: list[Path], output_files: list[Path]
) -> dict:
    """RSS includes native DuckDB/Arrow allocations; it is not a Python heap metric."""
    import sys
    import time

    try:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_bytes = peak if sys.platform == "darwin" else peak * 1024
    except (ImportError, AttributeError):
        peak_bytes = None
    return {
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "peak_process_memory_bytes": peak_bytes,
        "peak_memory_scope": "process lifetime; ru_maxrss includes native allocations",
        "duckdb_state_bytes": sum(path.stat().st_size for path in state_files),
        "active_parquet_bytes": sum(path.stat().st_size for path in output_files),
    }
