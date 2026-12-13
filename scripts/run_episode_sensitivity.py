"""Sweep episode thresholds on the materialized 36-month hourly Spark output."""

import argparse
import json
from pathlib import Path
import time

from pm25_pipeline.cli import create_spark_session
from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.episodes import detect_high_pm25_episodes

CLEAN = Path("docs/data/clean")
RESULTS = CLEAN / "metrics" / "episode_sensitivity.json"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--threshold", type=float, nargs="+", default=[50, 75, 100, 150])
    parser.add_argument("--min-hours", type=int, nargs="+", default=[6, 12, 24])
    args = parser.parse_args()
    spark = create_spark_session(PipelineConfig(spark_master="local[8]", shuffle_partitions=48))
    results = []
    try:
        hourly = spark.read.parquet(str(CLEAN / "hourly_pm25_weather.parquet"))
        for threshold in args.threshold:
            for min_hours in args.min_hours:
                start = time.perf_counter_ns()
                count = detect_high_pm25_episodes(hourly, threshold, min_hours).count()
                row = {"threshold_ugm3": threshold, "min_hours": min_hours,
                       "grid_cell_episodes": count, "wall_sec": (time.perf_counter_ns() - start) / 1_000_000_000}
                results.append(row)
                print(row, flush=True)
        RESULTS.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
