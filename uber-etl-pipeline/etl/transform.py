"""Transform: clean, validate and enrich the raw ride data with PySpark."""
import logging
from pyspark.sql import DataFrame, functions as F
from etl import config as C

log = logging.getLogger(__name__)


def _haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.pow(F.sin(dlat / 2), 2) + (
        F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(dlon / 2), 2)
    )
    return 2 * r * F.asin(F.sqrt(a))


def standardise(df: DataFrame) -> DataFrame:
    """Rename columns, fix types, drop the index column and exact duplicates."""
    if "Unnamed: 0" in df.columns:
        df = df.drop("Unnamed: 0")
    df = df.withColumnRenamed("key", "ride_key")
    df = df.withColumn(
        "pickup_ts",
        F.to_timestamp(F.regexp_replace("pickup_datetime", " UTC$", "")),
    ).drop("pickup_datetime")
    for c in ["fare_amount", "pickup_longitude", "pickup_latitude",
              "dropoff_longitude", "dropoff_latitude"]:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = df.withColumn("passenger_count", F.col("passenger_count").cast("int"))
    return df.dropDuplicates(["ride_key"])


def add_features(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "distance_km",
        F.round(_haversine_km(
            F.col("pickup_latitude"), F.col("pickup_longitude"),
            F.col("dropoff_latitude"), F.col("dropoff_longitude")), 3),
    )
    df = (
        df.withColumn("year", F.year("pickup_ts"))
        .withColumn("month", F.month("pickup_ts"))
        .withColumn("day", F.dayofmonth("pickup_ts"))
        .withColumn("hour", F.hour("pickup_ts"))
        .withColumn("day_of_week", F.dayofweek("pickup_ts"))  # 1 = Sunday
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .withColumn("date_key", F.col("year") * 10000 + F.col("month") * 100 + F.col("day"))
        .withColumn("fare_per_km",
                    F.when(F.col("distance_km") > 0,
                           F.round(F.col("fare_amount") / F.col("distance_km"), 3)))
    )
    return df


def split_valid_invalid(df: DataFrame):
    """Apply data quality rules. Returns (valid_df, rejected_df)."""
    rules = (
        F.col("ride_key").isNotNull()
        & F.col("pickup_ts").isNotNull()
        & F.col("fare_amount").between(C.MIN_FARE, C.MAX_FARE)
        & F.col("passenger_count").between(C.MIN_PASSENGERS, C.MAX_PASSENGERS)
        & F.col("pickup_latitude").between(*C.LAT_RANGE)
        & F.col("dropoff_latitude").between(*C.LAT_RANGE)
        & F.col("pickup_longitude").between(*C.LON_RANGE)
        & F.col("dropoff_longitude").between(*C.LON_RANGE)
        & (F.col("distance_km") > 0)
        & (F.col("distance_km") <= C.MAX_DISTANCE_KM)
    )
    # coalesce so rows with NULLs in any rule count as rejected, not silently dropped
    flag = F.coalesce(rules, F.lit(False))
    return df.filter(flag), df.filter(~flag)


def transform(df: DataFrame) -> DataFrame:
    df = add_features(standardise(df))
    valid, rejected = split_valid_invalid(df)
    total, good = df.count(), valid.count()
    log.info("Transform: %s rows in, %s valid, %s rejected", total, good, total - good)
    if good == 0:
        raise ValueError("Transform produced zero valid rows; check the input file.")
    rejected.write.mode("overwrite").parquet(str(C.REJECTED_DIR))
    valid.write.mode("overwrite").parquet(str(C.PROCESSED_DIR))
    return valid
