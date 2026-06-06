from pyspark.sql import functions as f
from pyspark.sql.window import Window

from src.config import (
    TIME_BUCKET_SECONDS,
    TIME_BUCKET_NEIGHBORHOOD,
    CLOSE_DISTANCE_THRESHOLD_M,
)
from src.geo import haversine_distance_expr
from src.h3_indexing import add_h3_index, add_h3_neighbors


def add_time_bucket(df):
    return df.withColumn(
        "time_bucket",
        f.floor(f.unix_timestamp("timestamp") / TIME_BUCKET_SECONDS).cast("long")
    )


def keep_one_point_per_vessel_bucket(df):
    with_bucket_center = (
        df
        .withColumn(
            "bucket_center_ts",
            (f.col("time_bucket") * TIME_BUCKET_SECONDS + f.lit(TIME_BUCKET_SECONDS / 2)).cast("long")
        )
        .withColumn(
            "seconds_to_bucket_center",
            f.abs(f.unix_timestamp("timestamp") - f.col("bucket_center_ts"))
        )
    )

    w = Window.partitionBy("mmsi", "time_bucket").orderBy(
        f.col("seconds_to_bucket_center").asc(),
        f.col("timestamp").asc()
    )

    return (
        with_bucket_center
        .withColumn("rn", f.row_number().over(w))
        .filter(f.col("rn") == 1)
        .drop("rn")
    )


def prepare_candidate_points(df):
    return (
        df
        .transform(add_time_bucket)
        .transform(keep_one_point_per_vessel_bucket)
        .transform(add_h3_index)
    )


def generate_candidate_pairs(df_points):
    left = add_h3_neighbors(df_points).alias("a")
    right = df_points.alias("b")

    joined = left.join(
        right,
        on=[
            f.abs(f.col("a.time_bucket") - f.col("b.time_bucket")) <= TIME_BUCKET_NEIGHBORHOOD,
            f.col("a.h3_neighbor_cell") == f.col("b.h3_cell"),
            f.col("a.mmsi") < f.col("b.mmsi"),
        ],
        how="inner",
    )

    distance_km = haversine_distance_expr(
        "a.latitude",
        "a.longitude",
        "b.latitude",
        "b.longitude",
    )

    return (
        joined
        .withColumn("distance_between_m", distance_km * 1000.0)
        .select(
            f.col("a.time_bucket").alias("time_bucket_a"),
            f.col("b.time_bucket").alias("time_bucket_b"),

            f.col("a.timestamp").alias("timestamp_a"),
            f.col("b.timestamp").alias("timestamp_b"),

            f.col("a.mmsi").alias("mmsi_a"),
            f.col("b.mmsi").alias("mmsi_b"),

            f.col("a.latitude").alias("lat_a"),
            f.col("a.longitude").alias("lon_a"),
            f.col("b.latitude").alias("lat_b"),
            f.col("b.longitude").alias("lon_b"),

            f.col("a.sog").alias("sog_a"),
            f.col("b.sog").alias("sog_b"),
            f.col("a.reported_moving").alias("reported_moving_a"),
            f.col("b.reported_moving").alias("reported_moving_b"),

            f.col("a.vessel_name").alias("vessel_name_a"),
            f.col("b.vessel_name").alias("vessel_name_b"),
            f.col("a.ship_type").alias("ship_type_a"),
            f.col("b.ship_type").alias("ship_type_b"),

            f.col("distance_between_m"),
        )
    )


def summarize_close_pairs(candidate_pairs):
    close_pairs = candidate_pairs.filter(
        f.col("distance_between_m") <= CLOSE_DISTANCE_THRESHOLD_M
    )

    return (
        close_pairs
        .groupBy(
            "mmsi_a",
            "mmsi_b",
            "vessel_name_a",
            "vessel_name_b",
            "ship_type_a",
            "ship_type_b",
        )
        .agg(
            f.count("*").alias("close_observations"),
            f.min("distance_between_m").alias("min_distance_m"),
            f.avg("distance_between_m").alias("avg_distance_m"),
            f.max(
                f.when(
                    f.col("reported_moving_a") | f.col("reported_moving_b"),
                    f.lit(1)
                ).otherwise(f.lit(0))
            ).alias("any_reported_moving"),
            f.min(f.least("timestamp_a", "timestamp_b")).alias("first_close_time"),
            f.max(f.greatest("timestamp_a", "timestamp_b")).alias("last_close_time"),
        )
        .withColumn(
            "close_duration_minutes",
            (f.unix_timestamp("last_close_time") - f.unix_timestamp("first_close_time")) / 60.0
        )
    )
