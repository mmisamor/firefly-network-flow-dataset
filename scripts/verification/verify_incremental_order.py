"""Replay hourly files in a chosen arrival order and compare with a full reference."""

import argparse
import json
import random
import shutil
import subprocess
import sys
from pathlib import Path

from scripts.verification.compare_flows import compare


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data/firefly_events"))
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument(
        "--order", choices=("forward", "reverse", "random"), default="reverse"
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch-size", type=int, default=24)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    args = parser.parse_args()
    if args.threads < 1 or args.batch_size < 1:
        parser.error("threads and batch-size must be positive")
    files = sorted(args.input_dir.glob("firefly_*.parquet"))
    if not files:
        parser.error("No hourly Parquet files found")
    if args.work_dir.exists() and any(args.work_dir.iterdir()):
        parser.error(
            "work-dir must be new or empty; each verification starts from scratch"
        )
    if args.order == "reverse":
        files.reverse()
    elif args.order == "random":
        random.Random(args.seed).shuffle(files)
    inputs = args.work_dir / "events"
    inputs.mkdir(parents=True)
    command = [
        sys.executable,
        "-m",
        "scripts.dataset.reconstruct_flows",
        "--input-dir",
        str(inputs),
        "--output-dir",
        str(args.work_dir / "flows"),
        "--state-dir",
        str(args.work_dir / "state"),
        "--temp-dir",
        str(args.work_dir / "tmp"),
        "--batch-size",
        str(args.batch_size),
        "--threads",
        str(args.threads),
        "--memory-limit",
        args.memory_limit,
    ]
    (args.work_dir / "arrival_order.json").write_text(
        json.dumps([p.name for p in files], indent=2) + "\n"
    )
    for offset in range(0, len(files), args.batch_size):
        for source in files[offset : offset + args.batch_size]:
            # Copying avoids changing source inode metadata during other pipeline runs.
            shutil.copyfile(source, inputs / source.name)
        subprocess.run(command, check=True)
        shutil.copyfile(
            args.work_dir / "state" / "last_run.json",
            args.work_dir / f"run_{offset // args.batch_size + 1:04}.json",
        )
    result = compare(
        args.reference,
        args.work_dir / "flows",
        args.threads,
        args.memory_limit,
        args.work_dir / "tmp",
    )
    report = json.dumps(result, indent=2)
    (args.work_dir / "comparison.json").write_text(report + "\n")
    print(report)
    if not result["equal"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
