import math
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def prepare_vn_land_mask(vn_mask_df: DataFrame) -> DataFrame:
    """Filter reference grid mask to cells strictly inside Vietnam's land boundary (Tier-2 mask)."""
    return (
        vn_mask_df.filter(F.col("in_vietnam") == F.lit(True))
        .select(
            F.col("grid_id"),
            F.round(F.col("lat"), 2).alias("lat"),
            F.round(F.col("lon"), 2).alias("lon"),
            F.trim(F.col("province_name")).alias("province_name"),
            F.trim(F.col("region_name")).alias("region_name"),
        )
        .dropDuplicates(["lat", "lon"])
    )


def apply_vietnam_mask(df: DataFrame, vn_land_mask_df: DataFrame) -> DataFrame:
    """Tier-2 spatial filtering using Spark Broadcast Join against Vietnam's 0.25-deg land mask."""
    normalized = df.withColumn("lat", F.round(F.col("lat"), 2)).withColumn("lon", F.round(F.col("lon"), 2))
    return normalized.join(F.broadcast(vn_land_mask_df), on=["lat", "lon"], how="inner")


def clean_pm25(pm25_df: DataFrame, sentinel_cutoff: float = 1.0e14) -> DataFrame:
    """Clean GEOS-CF PM2.5 records, invalidate sentinels/negatives, and aggregate by (grid_id, hour_utc)."""
    valid_pm = F.when(
        F.col("pm25_raw_ugm3").isNotNull()
        & (~F.isnan("pm25_raw_ugm3"))
        & (F.col("pm25_raw_ugm3") >= 0.0)
        & (F.col("pm25_raw_ugm3") < F.lit(sentinel_cutoff)),
        F.col("pm25_raw_ugm3"),
    ).otherwise(F.lit(None).cast("double"))

    return (
        pm25_df.withColumn("pm25_valid", valid_pm)
        .groupBy("grid_id", "hour_utc")
        .agg(
            F.avg("pm25_valid").alias("pm25_ugm3"),
            F.count("pm25_valid").cast("int").alias("valid_pm25_count"),
        )
    )


def clean_weather(weather_df: DataFrame) -> DataFrame:
    """Derive standardized meteorological variables from raw ECMWF ERA5 fields in Spark SQL:
    - Kelvin -> Celsius: temp_c = t2m_k - 273.15, dewpoint_c = d2m_k - 273.15
    - WMO August-Roche-Magnus Relative Humidity (%): 100 * es(Td) / es(T)
    - Vector wind (u10, v10) -> speed (m/s) and meteorological direction (0..360 deg from which wind blows)
    - Boundary layer height blh_m >= 0
    """
    t_c = F.when(
        F.col("t2m_k").isNotNull() & (~F.isnan("t2m_k")) & F.col("t2m_k").between(180.0, 340.0),
        F.col("t2m_k") - F.lit(273.15),
    )
    td_c = F.when(
        F.col("d2m_k").isNotNull() & (~F.isnan("d2m_k")) & F.col("d2m_k").between(180.0, 340.0),
        F.col("d2m_k") - F.lit(273.15),
    )

    rh_raw = (
        F.lit(100.0)
        * F.exp((F.lit(17.625) * td_c) / (F.lit(243.04) + td_c))
        / F.exp((F.lit(17.625) * t_c) / (F.lit(243.04) + t_c))
    )
    rh_pct = F.when(
        t_c.isNotNull() & td_c.isNotNull(),
        F.least(F.lit(100.0), F.greatest(F.lit(0.0), rh_raw)),
    )

    valid_uv = (
        F.col("u10_ms").isNotNull()
        & (~F.isnan("u10_ms"))
        & F.col("v10_ms").isNotNull()
        & (~F.isnan("v10_ms"))
    )
    wspd_ms = F.when(
        valid_uv,
        F.sqrt(F.col("u10_ms") * F.col("u10_ms") + F.col("v10_ms") * F.col("v10_ms")),
    )
    # Meteorological wind direction: direction FROM which wind blows (0=North, 90=East, 180=South, 270=West)
    wdir_deg = F.when(
        valid_uv,
        F.pmod(
            F.lit(180.0) + F.atan2(F.col("u10_ms"), F.col("v10_ms")) * F.lit(180.0 / math.pi),
            F.lit(360.0),
        ),
    )

    valid_blh = F.when(
        F.col("blh_m").isNotNull() & (~F.isnan("blh_m")) & (F.col("blh_m") >= 0.0),
        F.col("blh_m"),
    )

    return (
        weather_df.select(
            "grid_id",
            "hour_utc",
            t_c.alias("temp_c"),
            td_c.alias("dewpoint_c"),
            rh_pct.alias("rh_pct"),
            wspd_ms.alias("wind_speed_ms"),
            wdir_deg.alias("wind_dir_deg"),
            valid_blh.alias("blh_m"),
        )
        .groupBy("grid_id", "hour_utc")
        .agg(
            F.avg("temp_c").alias("temp_c"),
            F.avg("dewpoint_c").alias("dewpoint_c"),
            F.avg("rh_pct").alias("rh_pct"),
            F.avg("wind_speed_ms").alias("wind_speed_ms"),
            F.first("wind_dir_deg", ignorenulls=True).alias("wind_dir_deg"),
            F.avg("blh_m").alias("blh_m"),
        )
    )
