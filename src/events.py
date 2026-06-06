from datetime import timedelta

from pyspark.sql.window import Window
from pyspark.sql import functions as f

from src.config import (
    CLOSE_DISTANCE_THRESHOLD_M,
    MAX_PERSISTENT_CLOSE_DURATION_MINUTES,
    TRAJECTORY_WINDOW_MINUTES,
    SERVICE_SHIP_TYPES,
    ALWAYS_EXCLUDE_SHIP_TYPES,
    SERVICE_NAME_PATTERNS,
    MIN_CLOSE_OBSERVATIONS,
)


def filter_event_like_pairs(pair_summary):
    """
    Keep close vessel pairs that look like localized close-approach events
    rather than persistent stationary adjacency.

    This is not the final collision timestamp yet. It only removes pairs
    that remain close for a long time.
    """
    return pair_summary.filter(
        (f.col("min_distance_m") <= CLOSE_DISTANCE_THRESHOLD_M)
        & (f.col("close_duration_minutes") <= MAX_PERSISTENT_CLOSE_DURATION_MINUTES)
        & (f.col("any_reported_moving") == 1)
        & (f.col("close_observations") >= MIN_CLOSE_OBSERVATIONS)
    )


def get_best_event_like_pairs(pair_summary, limit=30):
    return (
        filter_event_like_pairs(pair_summary)
        .orderBy(
            f.col("min_distance_m").asc(),
            f.col("close_observations").asc(),
            f.col("close_duration_minutes").asc(),
        )
        .limit(limit)
    )




def get_event_rows(candidate_pairs, event_like_pairs):
    """
    Join pair-level shortlist back to candidate rows and keep the exact
    closest timestamp for each candidate vessel pair.
    """
    shortlisted_pairs = event_like_pairs.select("mmsi_a", "mmsi_b").distinct()

    candidate_rows = candidate_pairs.join(
        shortlisted_pairs,
        on=["mmsi_a", "mmsi_b"],
        how="inner",
    )

    w = Window.partitionBy("mmsi_a", "mmsi_b").orderBy(
        f.col("distance_between_m").asc(),
        f.abs(f.unix_timestamp("timestamp_a") - f.unix_timestamp("timestamp_b")).asc(),
    )

    return (
        candidate_rows
        .withColumn("rn", f.row_number().over(w))
        .filter(f.col("rn") == 1)
        .drop("rn")
        .withColumn(
            "event_timestamp",
            f.to_timestamp(
                (
                    (
                        f.unix_timestamp("timestamp_a")
                        + f.unix_timestamp("timestamp_b")
                    ) / 2
                ).cast("long")
            )
        )
        .withColumn("event_latitude", (f.col("lat_a") + f.col("lat_b")) / 2.0)
        .withColumn("event_longitude", (f.col("lon_a") + f.col("lon_b")) / 2.0)
    )


def get_best_event_rows(candidate_pairs, event_like_pairs, limit=20):
    return (
        get_event_rows(candidate_pairs, event_like_pairs)
        .orderBy("distance_between_m")
        .limit(limit)
    )


def get_top_event(event_rows):
    return event_rows.orderBy("distance_between_m").limit(1)


def filter_operational_service_events(events):
    """
    Remove operational close-proximity events that are likely caused by
    pilot boarding, SAR, patrol, or other service operations rather than
    vessel collision.

    Pilot vessels are excluded even when paired with cargo/tanker vessels,
    because close approach is part of normal pilot transfer operations.
    """
    name_a = f.upper(f.coalesce(f.col("vessel_name_a"), f.lit("")))
    name_b = f.upper(f.coalesce(f.col("vessel_name_b"), f.lit("")))

    has_service_name = f.lit(False)

    for pattern in SERVICE_NAME_PATTERNS:
        has_service_name = (
            has_service_name
            | name_a.contains(pattern)
            | name_b.contains(pattern)
        )

    has_always_excluded_type = (
        f.col("ship_type_a").isin(ALWAYS_EXCLUDE_SHIP_TYPES)
        | f.col("ship_type_b").isin(ALWAYS_EXCLUDE_SHIP_TYPES)
    )

    both_service_types = (
        f.col("ship_type_a").isin(SERVICE_SHIP_TYPES)
        & f.col("ship_type_b").isin(SERVICE_SHIP_TYPES)
    )

    return events.filter(
        ~(has_always_excluded_type | has_service_name | both_service_types)
    )


def extract_trajectory_window(clean_points, final_event_row):
    event_time = final_event_row["event_timestamp"]
    mmsi_a = final_event_row["mmsi_a"]
    mmsi_b = final_event_row["mmsi_b"]

    start_time = event_time - timedelta(minutes=TRAJECTORY_WINDOW_MINUTES)
    end_time = event_time + timedelta(minutes=TRAJECTORY_WINDOW_MINUTES)

    return (
        clean_points
        .filter(f.col("mmsi").isin([mmsi_a, mmsi_b]))
        .filter(
            (f.col("timestamp") >= f.lit(start_time))
            & (f.col("timestamp") <= f.lit(end_time))
        )
        .select(
            "timestamp",
            "mmsi",
            "imo",
            "vessel_name",
            "ship_type",
            "latitude",
            "longitude",
            "sog",
            "cog",
            "heading",
            "reported_moving",
        )
        .orderBy("mmsi", "timestamp")
    )


def add_event_trajectory_support(clean_points, refined_events):
    """
    For each refined event, count how many AIS points each vessel has
    in the ± trajectory window. This removes one-point AIS ghosts.
    """
    events = refined_events.alias("e")
    points = clean_points.alias("p")

    joined = events.join(
        points,
        (
            (
                (f.col("p.mmsi") == f.col("e.mmsi_a"))
                | (f.col("p.mmsi") == f.col("e.mmsi_b"))
            )
            & (
                f.col("p.timestamp")
                >= f.col("e.event_timestamp") - f.expr(f"INTERVAL {TRAJECTORY_WINDOW_MINUTES} MINUTES")
            )
            & (
                f.col("p.timestamp")
                <= f.col("e.event_timestamp") + f.expr(f"INTERVAL {TRAJECTORY_WINDOW_MINUTES} MINUTES")
            )
        ),
        "left",
    )

    event_keys = [
        "mmsi_a",
        "mmsi_b",
        "timestamp_a",
        "timestamp_b",
        "event_timestamp",
        "imo_a",
        "imo_b",
        "vessel_name_a",
        "vessel_name_b",
        "ship_type_a",
        "ship_type_b",
        "lat_a",
        "lon_a",
        "lat_b",
        "lon_b",
        "sog_a",
        "sog_b",
        "cog_a",
        "cog_b",
        "heading_a",
        "heading_b",
        "event_latitude",
        "event_longitude",
        "distance_between_m",
    ]

    return (
        joined
        .groupBy([f.col(f"e.{c}").alias(c) for c in event_keys])
        .agg(
            f.sum(
                f.when(f.col("p.mmsi") == f.col("e.mmsi_a"), 1).otherwise(0)
            ).alias("trajectory_points_a"),
            f.sum(
                f.when(f.col("p.mmsi") == f.col("e.mmsi_b"), 1).otherwise(0)
            ).alias("trajectory_points_b"),
        )
    )


def filter_valid_collision_events(refined_events_with_support):
    """
    Keep events that have enough trajectory support for both vessels.
    """
    return refined_events_with_support.filter(
        (f.col("trajectory_points_a") >= 3)
        & (f.col("trajectory_points_b") >= 3)
        & f.col("vessel_name_a").isNotNull()
        & f.col("vessel_name_b").isNotNull()
        & f.col("ship_type_a").isNotNull()
        & f.col("ship_type_b").isNotNull()
    )


def get_final_collision_event(refined_events_with_support):
    return (
        filter_operational_service_events(
            filter_valid_collision_events(refined_events_with_support)
        )
        .orderBy("distance_between_m")
        .limit(1)
    )
