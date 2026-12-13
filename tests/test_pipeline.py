import os
from pathlib import Path
import sys
import h5py
import numpy as np
import pytest
from pyspark.sql import SparkSession

from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.cli import run_pipeline
from pm25_pipeline.readers import grads_ordinal_to_utc


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.appName("pm25-pipeline-unit-tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_grads_ordinal_to_utc():
    dt = grads_ordinal_to_utc(739253.0208333334)
    assert dt.year == 2025
    assert dt.month == 1
    assert dt.day == 1
    assert dt.hour == 0
    assert dt.minute == 30


def test_end_to_end_hand_calculated_pipeline(tmp_path: Path, spark: SparkSession):
    """Hand-calculated test verifying Tier-2 masking, Kelvin->C, Magnus RH, vector wind, BLH, and episodes."""
    raw_geos = tmp_path / "raw" / "geos_cf" / "2025-01"
    raw_era5 = tmp_path / "raw" / "era5" / "2025-01"
    ref_dir = tmp_path / "reference"
    clean_dir = tmp_path / "clean"
    raw_geos.mkdir(parents=True)
    raw_era5.mkdir(parents=True)
    ref_dir.mkdir(parents=True)

    # 1. Static mask: 1 Vietnam cell (21.0, 105.75 - Hà Nội) and 1 non-Vietnam sea cell (21.0, 108.0)
    mask_csv = ref_dir / "vn_grid_mask.csv"
    mask_csv.write_text(
        "grid_id,lat,lon,in_vietnam,province_name,region_name\n"
        "VN025_21p00N_105p75E,21.00,105.75,true,Hà Nội,Đồng bằng sông Hồng\n"
        "VN025_21p00N_108p00E,21.00,108.00,false,,\n",
        encoding="utf-8",
    )

    # 2. Raw GEOS-CF 4D OPeNDAP slice: 8 hours (00:30Z .. 07:30Z on 2025-01-01)
    pm_hanoi = [120.0, 150.0, 110.0, 1.0e15, 130.0, 140.0, 40.0, -5.0]
    times_grads = [739253.0208333334 + h / 24.0 for h in range(8)]
    dods_lines = ["pm25_rh35_gcc, [8][1][1][2]"]
    for t_idx, pm_val in enumerate(pm_hanoi):
        dods_lines.append(f"[{t_idx}][0][0], {pm_val}, 999.0")
    dods_lines.extend(
        [
            "",
            "time, [8]",
            ", ".join(f"{tv:.10f}" for tv in times_grads),
            "lev, [1]",
            "72.0",
            "lat, [1]",
            "21.0",
            "lon, [2]",
            "105.75, 108.0",
        ]
    )
    (raw_geos / "geos_cf_test.dods.txt").write_text("\n".join(dods_lines) + "\n", encoding="utf-8")

    # 3. Raw ERA5 HDF5 (.h5): 2025-01-01 00:00Z is 1095744 hours since 1900-01-01 00:00Z
    # T2M = 289.15 K -> 16.0 C; D2M = 289.15 K -> 16.0 C -> RH = 100.0%
    # U10 = -3.0 m/s, V10 = -4.0 m/s -> wind_speed = 5.0 m/s, wind_dir = 36.87 deg (NE wind)
    # BLH = 350.0 m
    with h5py.File(raw_era5 / "era5_sfc_2025_01.h5", "w") as hf:
        hf.create_dataset("time", data=np.array([1095744 + h for h in range(8)], dtype=np.int32))
        hf.create_dataset("latitude", data=np.array([21.0], dtype=np.float64))
        hf.create_dataset("longitude", data=np.array([105.75, 108.0], dtype=np.float64))
        hf.create_dataset("VAR_2T", data=np.full((8, 1, 2), 289.15, dtype=np.float32))
        hf.create_dataset("VAR_2D", data=np.full((8, 1, 2), 289.15, dtype=np.float32))
        hf.create_dataset("VAR_10U", data=np.full((8, 1, 2), -3.0, dtype=np.float32))
        hf.create_dataset("VAR_10V", data=np.full((8, 1, 2), -4.0, dtype=np.float32))
        hf.create_dataset("BLH", data=np.full((8, 1, 2), 350.0, dtype=np.float32))

    cfg = PipelineConfig(
        raw_geos_dir=tmp_path / "raw" / "geos_cf",
        raw_era5_dir=tmp_path / "raw" / "era5",
        vn_mask_path=mask_csv,
        clean_dir=clean_dir,
        months=("2025-01",),
        episode_threshold_ugm3=100.0,
        episode_min_hours=3,
        shuffle_partitions=2,
    )

    metrics = run_pipeline(cfg, spark=spark)

    assert metrics["raw_input"]["pm25_raw_rows"] == 16
    assert metrics["raw_input"]["pm25_sentinel_rows"] == 1
    assert metrics["raw_input"]["pm25_negative_rows"] == 1
    assert metrics["clean_hourly"]["vn_grid_cells"] == 1
    assert metrics["clean_hourly"]["spine_rows"] == 8
    assert metrics["clean_hourly"]["valid_pm25_rows"] == 6
    assert metrics["clean_hourly"]["pm25_coverage_pct"] == 75.0
    assert metrics["clean_hourly"]["longest_missing_pm25_gap_hours"] == 1

    ep_df = spark.read.parquet(str(clean_dir / "high_pm25_episodes.parquet"))
    rows = ep_df.collect()
    assert len(rows) == 1
    ep = rows[0]
    assert ep["province_name"] == "Hà Nội"
    assert ep["duration_hours"] == 3
    assert ep["start_hour_vn"] == "2025-01-01T07:00:00+07:00"
    assert ep["end_hour_vn"] == "2025-01-01T09:00:00+07:00"
    assert ep["max_pm25_ugm3"] == pytest.approx(150.0, abs=1e-3)
    assert ep["mean_pm25_ugm3"] == pytest.approx(126.667, abs=1e-3)
    assert ep["mean_temp_c"] == pytest.approx(16.0, abs=1e-3)
    assert ep["mean_rh_pct"] == pytest.approx(100.0, abs=1e-3)
    assert ep["mean_wind_speed_ms"] == pytest.approx(5.0, abs=1e-3)
    assert ep["mean_blh_m"] == pytest.approx(350.0, abs=1e-1)
    assert ep["touch_missing_boundary"] is True
