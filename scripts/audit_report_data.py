"""Extract traceable raw/clean examples, exact annual P95, and episode-day counts."""

from datetime import date
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.readers import read_era5_batches, read_geos_batches

CLEAN = Path("docs/data/clean")
LAT, LON = 21.25, 105.50
DAY = "2025-01-12"
GRID = "VN025_21p25N_105p50E"


def raw_example(files, decode, columns):
    first_hour = pd.Timestamp(f"{DAY}T09:00Z")
    last_hour = first_hour + pd.Timedelta(hours=1)
    for path in sorted(files):
        batch = pa.record_batch([pa.array([str(path)])], names=["file_path"])
        selected = []
        for records in decode(iter([batch])):
            frame = records.to_pandas(use_threads=False)
            selected.append(frame.loc[
                frame["lat"].eq(LAT) & frame["lon"].eq(LON) & frame["hour_utc"].between(first_hour, last_hour),
                columns,
            ])
        frame = pd.concat(selected)
        if len(frame) == 2:
            return {"file": str(path), "rows": frame.to_dict(orient="records")}
    raise ValueError("The example hours were not present in a single source file")


def spatial_summary(episodes):
    days = set()
    for row in episodes.itertuples():
        start = date.fromisoformat(row.start_hour_vn[:10]).toordinal()
        end = date.fromisoformat(row.end_hour_vn[:10]).toordinal()
        days.update(range(start, end + 1))
    top = episodes.sort_values(
        ["duration_hours", "max_pm25_ugm3", "grid_id"], ascending=[False, False, True],
    ).head(6).reset_index(drop=True)
    visited, queue = {0}, [0]
    for i in queue:
        left = top.iloc[i]
        for j, right in top.iterrows():
            if j in visited:
                continue
            distance = max(abs(left.lat - right.lat), abs(left.lon - right.lon))
            overlap = max(left.start_hour_vn, right.start_hour_vn) <= min(left.end_hour_vn, right.end_hour_vn)
            if distance <= 0.25 and overlap:
                visited.add(j)
                queue.append(j)
    return {
        "episode_count": len(episodes), "days_with_at_least_one_episode": len(days),
        "timezone": "Asia/Ho_Chi_Minh", "top_six_connected": len(visited) == len(top),
        "top_six_common_start_vn": top.start_hour_vn.max(), "top_six_common_end_vn": top.end_hour_vn.min(),
        "top_six": top.to_dict(orient="records"),
    }


def main():
    cfg = PipelineConfig()
    hourly = CLEAN / "hourly_pm25_weather.parquet"
    clean = pq.read_table(
        hourly / "year=2025" / "month=1",
        filters=[("grid_id", "=", GRID)], use_threads=False,
    ).to_pandas()
    clean["hour_utc"] = pd.to_datetime(clean["hour_utc"], utc=True)
    output = clean.loc[
        clean["hour_utc"].between(pd.Timestamp(f"{DAY}T09:00Z"), pd.Timestamp(f"{DAY}T10:00Z")),
        ["grid_id", "hour_utc", "hour_vn", "pm25_ugm3", "temp_c", "wind_speed_ms", "blh_m",
         "is_missing_pm25", "is_missing_weather"],
    ].sort_values("hour_utc").to_dict(orient="records")
    p95 = {}
    for year in (2023, 2024, 2025):
        data = pq.read_table(hourly / f"year={year}", columns=["pm25_ugm3"], use_threads=False)
        values = data.column(0).to_numpy()
        p95[str(year)] = float(np.nanquantile(values, 0.95, method="inverted_cdf"))

    episodes = pd.read_csv(next((CLEAN / "high_pm25_episodes_csv").glob("part-*.csv")))
    results = {
        "annual_p95_method": "empirical nearest rank, ceil(0.95*n), after dropping nulls",
        "annual_p95_ugm3": p95,
        "spatial": spatial_summary(episodes),
        "trace": {
            "grid": GRID, "lat": LAT, "lon": LON,
            "geos_cf": raw_example(cfg.raw_geos_dir.glob("2025-01/*.dods"), read_geos_batches,
                                   ["raw_time_utc", "hour_utc", "pm25_raw_ugm3"]),
            "era5": raw_example(cfg.raw_era5_dir.glob("2025-01/*.h5"), read_era5_batches,
                                ["hour_utc", "t2m_k", "d2m_k", "u10_ms", "v10_ms", "blh_m"]),
            "clean": output,
        },
    }
    (CLEAN / "metrics" / "report_data_audit.json").write_text(
        json.dumps(results, default=str, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
