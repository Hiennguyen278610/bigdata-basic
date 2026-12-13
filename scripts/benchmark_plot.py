#!/usr/bin/env python3
"""Auxiliary post-run reporter: summarize run_report.json and top episodes from docs/data/clean/."""

import argparse
import csv
import glob
import json
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize Storage -> Processing metrics and top episodes.")
    parser.add_argument("--clean-dir", type=Path, default=Path("docs/data/clean"))
    parser.add_argument("--top-n", type=int, default=10)
    args = parser.parse_args()

    report_file = args.clean_dir / "metrics" / "run_report.json"
    if not report_file.exists():
        raise FileNotFoundError(f"Metrics file not found: {report_file}")

    metrics = json.loads(report_file.read_text(encoding="utf-8"))
    raw = metrics["raw_input"]
    hr = metrics["clean_hourly"]
    ep = metrics["episodes"]
    tm = metrics["timings_sec"]

    print("=== STORAGE -> PROCESSING QUALITY & RUNTIME SUMMARY ===")
    print(f"Period (UTC)             : {hr['start_hour_utc']} -> {hr['end_hour_utc']}")
    print(f"Raw PM2.5 rows (bbox)    : {raw['pm25_raw_rows']:,} (bbox mean={raw['pm25_bbox_mean_ugm3']} ug/m3, max={raw['pm25_bbox_max_ugm3']})")
    print(f"Raw ERA5 rows (bbox)     : {raw['weather_raw_rows']:,}")
    print(f"Tier-2 VN Grid Cells     : {hr['vn_grid_cells']} cells across {hr['vn_provinces']} provinces")
    print(f"Clean Hourly Spine Rows  : {hr['spine_rows']:,} (VN mean={hr['vn_mean_pm25_ugm3']} ug/m3, max={hr['vn_max_pm25_ugm3']})")
    print(f"PM2.5 Valid Coverage     : {hr['pm25_coverage_pct']}% (longest missing gap={hr['longest_missing_pm25_gap_hours']}h)")
    print(f"Weather Join Coverage    : {hr['weather_join_rate_on_valid_pm25_pct']}%")
    print(f"High-PM2.5 Episodes      : {ep['episode_count']:,} episodes across {ep['cells_with_episodes']} cells (mean={ep['mean_duration_hours']}h, max={ep['max_duration_hours']}h)")
    print(f"Stage Timings (seconds)  : {tm}")

    csv_files = sorted(glob.glob(str(args.clean_dir / "high_pm25_episodes_csv" / "part-*.csv")))
    if csv_files:
        print(f"\n=== TOP {args.top_n} LONGEST HIGH-PM2.5 EPISODES ===")
        with open(csv_files[0], "r", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
            rows.sort(key=lambda r: (-int(r["duration_hours"]), -float(r["max_pm25_ugm3"]), r["grid_id"]))
            for idx, row in enumerate(rows[: args.top_n]):
                print(
                    f"  {idx+1:2d}. {row['province_name']:14s} [{row['lat']},{row['lon']}] | "
                    f"{row['duration_hours']:4s}h ({row['start_hour_vn']} -> {row['end_hour_vn']}) | "
                    f"max={row['max_pm25_ugm3']} mean={row['mean_pm25_ugm3']} ug/m3 | "
                    f"T={row['mean_temp_c']}C, W={row['mean_wind_speed_ms']}m/s, RH={row['mean_rh_pct']}%, BLH={row['mean_blh_m']}m"
                )


if __name__ == "__main__":
    main()
