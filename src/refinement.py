from pyspark.sql import functions as f
from pyspark.sql.window import Window

from src.geo import haversine_distance_expr


def refine_candidate_pairs(clean_points, event_like_pairs, max_time_diff_seconds=30):
    """
    For shortlisted vessel pairs, re-check all original cleaned AIS points
    within a temporal tolerance. This avoids losing the true closest point
    because of time bucketing / representative-point selection.
    """
    pairs = event_like_pairs.select("mmsi_a", "mmsi_b").distinct()

    a_points = clean_points.alias("a")
    b_points = clean_points.alias("b")

    joined = (
        pairs.alias("p")
        .join(a_points, f.col("a.mmsi") == f.col("p.mmsi_a"), "inner")
        .join(
            b_points,
            (f.col("b.mmsi") == f.col("p.mmsi_b"))
            & (
                f.abs(
                    f.unix_timestamp(f.col("a.timestamp"))
                    - f.unix_timestamp(f.col("b.timestamp"))
                )
                <= max_time_diff_seconds
            ),
            "inner",
        )
    )

    distance_km = haversine_distance_expr(
        "a.latitude",
        "a.longitude",
        "b.latitude",
        "b.longitude",
    )

    refined = (
        joined
        .withColumn("distance_between_m", distance_km * 1000.0)
        .withColumn(
            "event_timestamp",
            f.to_timestamp(
                (
                    (
                        f.unix_timestamp(f.col("a.timestamp"))
                        + f.unix_timestamp(f.col("b.timestamp"))
                    ) / 2
                ).cast("long")
            )
        )
        .withColumn("event_latitude", (f.col("a.latitude") + f.col("b.latitude")) / 2.0)
        .withColumn("event_longitude", (f.col("a.longitude") + f.col("b.longitude")) / 2.0)
        .select(
            f.col("p.mmsi_a").alias("mmsi_a"),
            f.col("p.mmsi_b").alias("mmsi_b"),

            f.col("a.timestamp").alias("timestamp_a"),
            f.col("b.timestamp").alias("timestamp_b"),
            f.col("event_timestamp"),

            f.col("a.imo").alias("imo_a"),
            f.col("b.imo").alias("imo_b"),
            f.col("a.vessel_name").alias("vessel_name_a"),
            f.col("b.vessel_name").alias("vessel_name_b"),
            f.col("a.ship_type").alias("ship_type_a"),
            f.col("b.ship_type").alias("ship_type_b"),

            f.col("a.latitude").alias("lat_a"),
            f.col("a.longitude").alias("lon_a"),
            f.col("b.latitude").alias("lat_b"),
            f.col("b.longitude").alias("lon_b"),

            f.col("a.sog").alias("sog_a"),
            f.col("b.sog").alias("sog_b"),
            f.col("a.cog").alias("cog_a"),
            f.col("b.cog").alias("cog_b"),
            f.col("a.heading").alias("heading_a"),
            f.col("b.heading").alias("heading_b"),

            f.col("event_latitude"),
            f.col("event_longitude"),
            f.col("distance_between_m"),
        )
    )

    w = Window.partitionBy("mmsi_a", "mmsi_b").orderBy(
        f.col("distance_between_m").asc(),
        f.abs(
            f.unix_timestamp("timestamp_a") - f.unix_timestamp("timestamp_b")
        ).asc(),
    )

    return (
        refined
        .withColumn("rn", f.row_number().over(w))
        .filter(f.col("rn") == 1)
        .drop("rn")
    )


def get_best_refined_event(refined_events):
    return refined_events.orderBy("distance_between_m").limit(1)
