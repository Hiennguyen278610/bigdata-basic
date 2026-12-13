from datetime import datetime, timedelta, timezone
import math
import os
from pathlib import Path
import re
import struct
from typing import Iterable, Iterator, Optional

import h5py
import numpy as np
import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession

from pm25_pipeline.schemas import RAW_PM25_SCHEMA, RAW_WEATHER_SCHEMA, VN_MASK_SCHEMA

# GrADS ordinal day corresponding to Unix epoch 1970-01-01T00:00:00Z
GRADS_UNIX_EPOCH_DAYS = 719164.0
# Hours between 1900-01-01T00:00:00Z and 1970-01-01T00:00:00Z
ERA5_UNIX_EPOCH_HOURS = 613608


def grads_ordinal_to_utc(val: float) -> datetime:
    """Convert GrADS fractional days ('days since 1-1-1 00:00:0.0') to UTC datetime."""
    whole = int(math.floor(val))
    frac = val - whole
    base_dt = datetime.fromordinal(whole - 1)
    secs = round(frac * 86400)
    return (base_dt + timedelta(seconds=secs)).replace(tzinfo=timezone.utc)


def _resolve_month_files(base_dir: Path, patterns: tuple[str, ...], months: Optional[Iterable[str]]) -> list[str]:
    files: list[Path] = []
    if months:
        for m in months:
            for pat in patterns:
                files.extend(sorted((base_dir / m).glob(pat)))
    else:
        for pat in patterns:
            files.extend(sorted(base_dir.glob(f"*/{pat}")))
        if not files:
            for pat in patterns:
                files.extend(sorted(base_dir.glob(pat)))
    resolved = sorted({str(p.resolve()) for p in files if p.is_file()})
    if not resolved:
        raise FileNotFoundError(f"No raw files matching {patterns} found in {base_dir} (months={months})")
    return resolved


def read_geos_batches(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
    arrow_schema = pa.schema(
        [
            pa.field("raw_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("hour_utc", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("lat", pa.float64(), nullable=False),
            pa.field("lon", pa.float64(), nullable=False),
            pa.field("pm25_raw_ugm3", pa.float64(), nullable=True),
            pa.field("source_file", pa.string(), nullable=False),
        ]
    )

    dim_re = re.compile(
        r"\[time\s*=\s*(\d+)\]\[lev\s*=\s*(\d+)\]\[lat\s*=\s*(\d+)\]\[lon\s*=\s*(\d+)\]"
    )

    def _xdr_unpack(buf: bytes, pos: int, dt: str) -> tuple[np.ndarray, int]:
        c1, c2 = struct.unpack_from(">II", buf, pos)
        if c1 != c2:
            raise ValueError(f"XDR array count header mismatch: {c1} != {c2}")
        arr = np.frombuffer(buf, dtype=dt, count=c1, offset=pos + 8)
        return arr, pos + 8 + c1 * arr.dtype.itemsize

    for batch in batches:
        for fp in batch.column(0).to_pylist():
            fname = os.path.basename(fp)
            if fp.endswith(".dods"):
                raw_bytes = Path(fp).read_bytes()
                hdr_bytes, body = raw_bytes.split(b"\nData:\n", 1)
                m = dim_re.search(hdr_bytes.decode("ascii", errors="replace"))
                if not m:
                    raise ValueError(f"Cannot parse DODS dimensions in {fname}")
                n_t, n_lev, n_lat, n_lon = (int(m.group(i)) for i in range(1, 5))
                pos = 0
                pm_raw, pos = _xdr_unpack(body, pos, ">f4")
                times_raw, pos = _xdr_unpack(body, pos, ">f8")
                _, pos = _xdr_unpack(body, pos, ">f8")  # lev
                lats_raw, pos = _xdr_unpack(body, pos, ">f8")
                lons_raw, pos = _xdr_unpack(body, pos, ">f8")
                pm_3d = pm_raw.astype(np.float64).reshape((n_t, n_lat, n_lon))
                times_arr = times_raw.astype(np.float64)
                lats_arr = np.round(lats_raw.astype(np.float64), 4)
                lons_arr = np.round(lons_raw.astype(np.float64), 4)
            else:
                with open(fp, "r", encoding="utf-8") as fh:
                    lines = [ln.strip() for ln in fh if ln.strip()]
                dims = [int(x.strip("[]")) for x in lines[0].split(",", 1)[1].strip().split("][")]
                n_t, _, n_lat, n_lon = dims
                pm_3d = np.empty((n_t, n_lat, n_lon), dtype=np.float64)
                idx = 1
                while idx < len(lines) and lines[idx].startswith("["):
                    parts = lines[idx].split(",")
                    c_parts = [int(x.strip("[]")) for x in parts[0].strip().split("][")]
                    pm_3d[c_parts[0], c_parts[2], :] = [float(v) for v in parts[1:]]
                    idx += 1
                times_l, lats_l, lons_l = [], [], []
                while idx < len(lines):
                    if lines[idx].startswith("time,"):
                        times_l = [float(x) for x in lines[idx + 1].split(",")]
                        idx += 2
                    elif lines[idx].startswith("lat,"):
                        lats_l = [round(float(x), 4) for x in lines[idx + 1].split(",")]
                        idx += 2
                    elif lines[idx].startswith("lon,"):
                        lons_l = [round(float(x), 4) for x in lines[idx + 1].split(",")]
                        idx += 2
                    else:
                        idx += 1
                times_arr = np.array(times_l, dtype=np.float64)
                lats_arr = np.array(lats_l, dtype=np.float64)
                lons_arr = np.array(lons_l, dtype=np.float64)

            raw_sec = np.rint((times_arr - GRADS_UNIX_EPOCH_DAYS) * 86400.0).astype(np.int64)
            hour_sec = (raw_sec // 3600) * 3600
            lat_grid, lon_grid = np.meshgrid(lats_arr, lons_arr, indexing="ij")
            lat_cell = lat_grid.ravel()
            lon_cell = lon_grid.ravel()
            n_cells = n_lat * n_lon

            step = 120
            for t0 in range(0, n_t, step):
                t1 = min(t0 + step, n_t)
                k = t1 - t0
                raw_us = np.repeat(raw_sec[t0:t1] * 1_000_000, n_cells)
                hr_us = np.repeat(hour_sec[t0:t1] * 1_000_000, n_cells)
                la_col = np.tile(lat_cell, k)
                lo_col = np.tile(lon_cell, k)
                pm_col = pm_3d[t0:t1].ravel()
                nan_mask = np.isnan(pm_col)
                yield pa.RecordBatch.from_arrays(
                    [
                        pa.array(raw_us, type=pa.timestamp("us", tz="UTC")),
                        pa.array(hr_us, type=pa.timestamp("us", tz="UTC")),
                        pa.array(la_col, type=pa.float64()),
                        pa.array(lo_col, type=pa.float64()),
                        pa.array(pm_col, mask=nan_mask, type=pa.float64()),
                        pa.array([fname] * (k * n_cells), type=pa.string()),
                    ],
                    schema=arrow_schema,
                )


def read_raw_geos_cf(
    spark: SparkSession,
    raw_geos_dir: Path,
    months: Optional[Iterable[str]] = None,
) -> DataFrame:
    """Read raw NASA GEOS-CF 4D OPeNDAP binary (.dods) or ASCII (.dods.txt) files via vectorized Arrow batches."""
    files = _resolve_month_files(raw_geos_dir, ("*.dods", "*.dods.txt"), months)
    file_df = spark.createDataFrame([(fp,) for fp in files], ["file_path"]).repartition(len(files))

    return file_df.mapInArrow(read_geos_batches, schema=RAW_PM25_SCHEMA)


def read_era5_batches(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
    arrow_schema = pa.schema(
        [
            pa.field("hour_utc", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("lat", pa.float64(), nullable=False),
            pa.field("lon", pa.float64(), nullable=False),
            pa.field("t2m_k", pa.float64(), nullable=True),
            pa.field("d2m_k", pa.float64(), nullable=True),
            pa.field("u10_ms", pa.float64(), nullable=True),
            pa.field("v10_ms", pa.float64(), nullable=True),
            pa.field("blh_m", pa.float64(), nullable=True),
        ]
    )

    for batch in batches:
        for fp in batch.column(0).to_pylist():
            with h5py.File(fp, "r") as hf:
                time_h = hf["time"][:].astype(np.int64)
                lats_arr = np.round(hf["latitude"][:].astype(np.float64), 4)
                lons_arr = np.round(hf["longitude"][:].astype(np.float64), 4)
                t2m = hf["VAR_2T"][:].astype(np.float64)
                d2m = hf["VAR_2D"][:].astype(np.float64)
                u10 = hf["VAR_10U"][:].astype(np.float64)
                v10 = hf["VAR_10V"][:].astype(np.float64)
                blh = hf["BLH"][:].astype(np.float64)

            n_t, n_lat, n_lon = t2m.shape
            n_cells = n_lat * n_lon
            hour_us_1d = (time_h - ERA5_UNIX_EPOCH_HOURS) * 3_600_000_000
            lat_grid, lon_grid = np.meshgrid(lats_arr, lons_arr, indexing="ij")
            lat_cell = lat_grid.ravel()
            lon_cell = lon_grid.ravel()

            step = 120
            for t0 in range(0, n_t, step):
                t1 = min(t0 + step, n_t)
                k = t1 - t0
                hr_us = np.repeat(hour_us_1d[t0:t1], n_cells)
                la_col = np.tile(lat_cell, k)
                lo_col = np.tile(lon_cell, k)
                c_t2m = t2m[t0:t1].ravel()
                c_d2m = d2m[t0:t1].ravel()
                c_u10 = u10[t0:t1].ravel()
                c_v10 = v10[t0:t1].ravel()
                c_blh = blh[t0:t1].ravel()
                yield pa.RecordBatch.from_arrays(
                    [
                        pa.array(hr_us, type=pa.timestamp("us", tz="UTC")),
                        pa.array(la_col, type=pa.float64()),
                        pa.array(lo_col, type=pa.float64()),
                        pa.array(c_t2m, mask=np.isnan(c_t2m), type=pa.float64()),
                        pa.array(c_d2m, mask=np.isnan(c_d2m), type=pa.float64()),
                        pa.array(c_u10, mask=np.isnan(c_u10), type=pa.float64()),
                        pa.array(c_v10, mask=np.isnan(c_v10), type=pa.float64()),
                        pa.array(c_blh, mask=np.isnan(c_blh), type=pa.float64()),
                    ],
                    schema=arrow_schema,
                )


def read_raw_era5(
    spark: SparkSession,
    raw_era5_dir: Path,
    months: Optional[Iterable[str]] = None,
) -> DataFrame:
    """Read raw NSF-NCAR Copernicus ERA5 HDF5 (.h5) files from Storage via vectorized Arrow batches."""
    files = _resolve_month_files(raw_era5_dir, ("*.h5",), months)
    file_df = spark.createDataFrame([(fp,) for fp in files], ["file_path"]).repartition(len(files))

    return file_df.mapInArrow(read_era5_batches, schema=RAW_WEATHER_SCHEMA)


def read_vn_grid_mask(spark: SparkSession, vn_mask_path: Path) -> DataFrame:
    """Read static Vietnam 0.25-deg grid boundary lookup table from Storage."""
    if not vn_mask_path.exists():
        raise FileNotFoundError(
            f"Vietnam grid mask not found at {vn_mask_path}. Run scripts/build_vn_mask.py first."
        )
    return spark.read.option("header", True).schema(VN_MASK_SCHEMA).csv(str(vn_mask_path.resolve()))
