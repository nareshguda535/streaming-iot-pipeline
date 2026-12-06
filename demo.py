"""End-to-end demo: produce synthetic IoT events, stream-process them with
1-minute windowed aggregations, and show the Parquet sink contents.

    python demo.py              # Spark if JVM+pyspark present, else local engine
    python demo.py --engine local
    python demo.py --engine spark
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent
DATA = ROOT / "data"


def spark_available() -> bool:
    if shutil.which("java") is None:
        return False
    try:
        import pyspark  # noqa: F401
        return True
    except ImportError:
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=["auto", "spark", "local"], default="auto")
    args = parser.parse_args()
    engine = args.engine
    if engine == "auto":
        engine = "spark" if spark_available() else "local"
    print(f"=== Streaming IoT demo (engine: {engine}) ===")

    if DATA.exists():
        shutil.rmtree(DATA)

    subprocess.run(
        [sys.executable, "producer.py", "--mode", "file", "--batches", "5",
         "--per-batch", "200", "--flush-events", "20"],
        check=True, cwd=ROOT,
    )

    if engine == "spark":
        import streaming_spark
        result = streaming_spark.run(
            str(DATA / "events"), str(DATA / "sink"), str(DATA / "checkpoint-spark")
        )
    else:
        import streaming_local
        result = streaming_local.run(
            str(DATA / "events"), str(DATA / "sink"), str(DATA / "checkpoint-local.txt")
        )
        # Second run proves checkpointing: nothing new is processed.
        again = streaming_local.run(
            str(DATA / "events"), str(DATA / "sink"), str(DATA / "checkpoint-local.txt")
        )
        assert len(again) == len(result), "checkpoint reprocessed files!"

    print("\nWindowed aggregates (per 1-minute window, per device type):")
    print(result.head(12).to_string(index=False))
    print(f"\nTotal window rows: {len(result)} | total events aggregated: {int(result['events'].sum())}")
    print(f"Anomalous readings flagged: {int(result['anomalies'].sum())}")
    print("Demo complete: Parquet sink is under data/sink/")


if __name__ == "__main__":
    main()
