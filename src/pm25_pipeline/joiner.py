from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pm25_pipeline.schemas import HOURLY_OUTPUT_COLUMNS


def build_hourly_table(
    spark: SparkSession,
    pm25_vn_df: DataFrame,
    weather_vn_df: DataFrame,
    vn_land_mask_df: DataFrame,
) -> DataFrame:
    """Build complete hourly grid spine for Vietnam cells and left-join PM2.5 + meteorology."""
    bounds_df = (
        pm25_vn_df.select("hour_utc")
        .unionByName(weather_vn_df.select("hour_utc"))
        .agg(
            F.min("hour_utc").alias("min_h"),
            F.max("hour_utc").alias("max_h"),
        )
    )
    if bounds_df.filter(F.col("min_h").isNotNull()).count() == 0:
        raise ValueError("Cannot build hourly spine: both PM2.5 and weather datasets are empty after masking.")

    hours_df = bounds_df.select(
        F.explode(F.sequence(F.col("min_h"), F.col("max_h"), F.expr("INTERVAL 1 HOUR"))).alias("hour_utc")
    )

    # Complete (grid_id x hour_utc) spine preserves missing hours explicitly for coverage auditing
    spine_df = hours_df.crossJoin(F.broadcast(vn_land_mask_df))

    pm_cols = pm25_vn_df.select("grid_id", "hour_utc", "pm25_ugm3", "valid_pm25_count")
    wx_cols = weather_vn_df.select(
        "grid_id",
        "hour_utc",
        "temp_c",
        "dewpoint_c",
        "rh_pct",
        "wind_speed_ms",
        "wind_dir_deg",
        "blh_m",
    )

    joined = (
        spine_df.join(pm_cols, on=["grid_id", "hour_utc"], how="left")
        .join(wx_cols, on=["grid_id", "hour_utc"], how="left")
        .withColumn("valid_pm25_count", F.coalesce(F.col("valid_pm25_count"), F.lit(0)))
        .withColumn("is_missing_pm25", F.col("pm25_ugm3").isNull())
        .withColumn(
            "is_missing_weather",
            F.col("temp_c").isNull() | F.col("wind_speed_ms").isNull() | F.col("blh_m").isNull(),
        )
        .withColumn(
            "hour_vn",
            F.date_format(
                F.from_utc_timestamp(F.col("hour_utc"), "Asia/Ho_Chi_Minh"),
                "yyyy-MM-dd'T'HH:mm:ss'+07:00'",
            ),
        )
        .withColumn("year", F.year(F.col("hour_utc")))
        .withColumn("month", F.month(F.col("hour_utc")))
    )

    return joined.select(*HOURLY_OUTPUT_COLUMNS)
