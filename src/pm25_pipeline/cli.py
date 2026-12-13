import argparse
from dataclasses import asdict
import os
from pathlib import Path
import sys
import time
from typing import Any, Optional

from pyspark.sql import SparkSession

from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.episodes import detect_high_pm25_episodes
from pm25_pipeline.joiner import build_hourly_table
from pm25_pipeline.quality import collect_quality_metrics, write_quality_report
from pm25_pipeline.readers import read_raw_era5, read_raw_geos_cf, read_vn_grid_mask
from pm25_pipeline.transforms import (
    apply_vietnam_mask,
    clean_pm25,
    clean_weather,
    prepare_vn_land_mask,
)


def create_spark_session(cfg: PipelineConfig) -> SparkSession:
    """Create a SparkSession enforced to UTC with Arrow vectorization enabled."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_pipeline(cfg: PipelineConfig, spark: Optional[SparkSession] = None) -> dict[str, Any]:
    """Execute the end-to-end Storage -> Processing pipeline (raw/ -> clean/) streaming-safe for 100M+ rows."""
    owns_spark = spark is None
    if spark is None:
        spark = create_spark_session(cfg)
    else:
        spark.conf.set("spark.sql.session.timeZone", "UTC")

    timings: dict[str, float] = {}
    t_total = time.perf_counter()

    hourly_parquet_dir = cfg.clean_dir / "hourly_pm25_weather.parquet"
    episodes_parquet_dir = cfg.clean_dir / "high_pm25_episodes.parquet"
    episodes_csv_dir = cfg.clean_dir / "high_pm25_episodes_csv"

    try:
        # 1. Build lazy Arrow-vectorized readers over raw Storage + broadcastable Vietnam land mask
        t0 = time.perf_counter()
        raw_pm25_df = read_raw_geos_cf(spark, cfg.raw_geos_dir, cfg.months)
        raw_weather_df = read_raw_era5(spark, cfg.raw_era5_dir, cfg.months)
        vn_mask_df = read_vn_grid_mask(spark, cfg.vn_mask_path)
        vn_land_mask_df = prepare_vn_land_mask(vn_mask_df).cache()
        _ = vn_land_mask_df.count()
        timings["init_readers_and_mask"] = time.perf_counter() - t0

        # 2. Tier-2 Vietnam Broadcast Join first (filters 76% sea/foreign rows before shuffle!),
        #    physical unit derivations, complete hourly spine join, and partitioned Parquet write
        t0 = time.perf_counter()
        pm25_vn_raw = apply_vietnam_mask(raw_pm25_df, vn_land_mask_df)
        weather_vn_raw = apply_vietnam_mask(raw_weather_df, vn_land_mask_df)

        pm25_clean = clean_pm25(pm25_vn_raw, sentinel_cutoff=cfg.pm25_sentinel_cutoff)
        weather_clean = clean_weather(weather_vn_raw)

        hourly_df = build_hourly_table(spark, pm25_clean, weather_clean, vn_land_mask_df)
        (
            hourly_df.write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(str(hourly_parquet_dir))
        )
        timings["clean_mask_join_and_write_hourly"] = time.perf_counter() - t0

        # 3. Read back materialized clean hourly Parquet and detect consecutive high-PM2.5 episodes
        t0 = time.perf_counter()
        persisted_hourly_df = spark.read.parquet(str(hourly_parquet_dir))
        episodes_df = detect_high_pm25_episodes(
            persisted_hourly_df,
            threshold_ugm3=cfg.episode_threshold_ugm3,
            min_hours=cfg.episode_min_hours,
        )
        episodes_df.write.mode("overwrite").parquet(str(episodes_parquet_dir))
        persisted_episodes_df = spark.read.parquet(str(episodes_parquet_dir))
        (
            persisted_episodes_df.coalesce(1)
            .write.mode("overwrite")
            .option("header", True)
            .csv(str(episodes_csv_dir))
        )
        timings["detect_and_write_episodes"] = time.perf_counter() - t0

        # 4. Collect before/after data quality audit
        t0 = time.perf_counter()
        cfg_serializable = {
            k: (str(v) if isinstance(v, Path) else list(v) if isinstance(v, tuple) else v)
            for k, v in asdict(cfg).items()
        }
        timings["total_processing_before_audit"] = time.perf_counter() - t_total
        metrics = collect_quality_metrics(
            raw_pm25_df=raw_pm25_df,
            raw_weather_df=raw_weather_df,
            hourly_df=persisted_hourly_df,
            episodes_df=persisted_episodes_df,
            sentinel_cutoff=cfg.pm25_sentinel_cutoff,
            stage_timings_sec=timings,
            config_dict=cfg_serializable,
        )
        metrics["timings_sec"]["quality_audit"] = round(time.perf_counter() - t0, 3)
        metrics["timings_sec"]["total_pipeline"] = round(time.perf_counter() - t_total, 3)
        write_quality_report(metrics, cfg.clean_dir / "metrics" / "run_report.json")

        vn_land_mask_df.unpersist()
        return metrics
    finally:
        if owns_spark and spark is not None:
            spark.stop()


def parse_args() -> PipelineConfig:
    parser = argparse.ArgumentParser(
        description="Run the Storage -> Processing PySpark job on Vietnam PM2.5 + ERA5 raw data."
    )
    parser.add_argument("--raw-geos-dir", type=Path, default=Path("docs/data/raw/geos_cf"))
    parser.add_argument("--raw-era5-dir", type=Path, default=Path("docs/data/raw/era5"))
    parser.add_argument("--vn-mask-path", type=Path, default=Path("docs/data/reference/vn_grid_mask.csv"))
    parser.add_argument("--clean-dir", type=Path, default=Path("docs/data/clean"))
    parser.add_argument(
        "--months",
        nargs="*",
        default=None,
        help="Optional YYYY-MM filter(s), e.g. --months 2025-01. Omit to process all months.",
    )
    parser.add_argument("--threshold", type=float, default=100.0, help="PM2.5 threshold in ug/m3.")
    parser.add_argument("--min-hours", type=int, default=12, help="Minimum consecutive hours for an episode.")
    parser.add_argument("--shuffle-partitions", type=int, default=36)
    args = parser.parse_args()

    return PipelineConfig(
        raw_geos_dir=args.raw_geos_dir,
        raw_era5_dir=args.raw_era5_dir,
        vn_mask_path=args.vn_mask_path,
        clean_dir=args.clean_dir,
        months=tuple(args.months) if args.months else None,
        episode_threshold_ugm3=args.threshold,
        episode_min_hours=args.min_hours,
        shuffle_partitions=args.shuffle_partitions,
    )


def main() -> None:
    cfg = parse_args()
    metrics = run_pipeline(cfg)
    print("=== PIPELINE COMPLETED SUCCESSFULLY ===")
    print(f"Raw PM2.5 rows      : {metrics['raw_input']['pm25_raw_rows']:,}")
    print(f"Raw ERA5 rows       : {metrics['raw_input']['weather_raw_rows']:,}")
    print(f"Vietnam grid cells  : {metrics['clean_hourly']['vn_grid_cells']} ({metrics['clean_hourly']['vn_provinces']} provinces)")
    print(f"Clean hourly rows   : {metrics['clean_hourly']['spine_rows']:,} (coverage={metrics['clean_hourly']['pm25_coverage_pct']}%)")
    print(f"Detected episodes   : {metrics['episodes']['episode_count']:,} (max duration={metrics['episodes']['max_duration_hours']}h)")
    print(f"Total runtime (sec) : {metrics['timings_sec']['total_pipeline']}s")


if __name__ == "__main__":
    main()
