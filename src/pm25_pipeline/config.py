from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration for the Storage -> Processing PySpark pipeline."""

    raw_geos_dir: Path = Path("docs/data/raw/geos_cf")
    raw_era5_dir: Path = Path("docs/data/raw/era5")
    vn_mask_path: Path = Path("docs/data/reference/vn_grid_mask.csv")
    clean_dir: Path = Path("docs/data/clean")

    # Optional list of YYYY-MM strings (e.g., ["2025-01"]); None processes all available months in raw/
    months: Optional[tuple[str, ...]] = None

    # High-PM2.5 episode detection rules
    episode_threshold_ugm3: float = 100.0
    episode_min_hours: int = 12

    # Data cleaning thresholds
    pm25_sentinel_cutoff: float = 1.0e14

    # Spark execution settings
    app_name: str = "Vietnam-PM25-Weather-Storage-To-Processing"
    spark_master: str = "local[*]"
    shuffle_partitions: int = 16
