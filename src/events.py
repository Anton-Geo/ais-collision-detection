from datetime import timedelta

from pyspark.sql.window import Window
from pyspark.sql import functions as f

from src.config import (
    CLOSE_DISTANCE_THRESHOLD_M,
    MAX_PERSISTENT_CLOSE_DURATION_MINUTES,
    TRAJECTORY_WINDOW_MINUTES,
)


SERVICE_SHIP_TYPES = ["SAR", "Law enforcement", "Pilot"]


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


def extract_trajectory_window(df, event_row):
    """
    Extract AIS points for both vessels in ±TRAJECTORY_WINDOW_MINUTES
    around the selected event timestamp.

    event_row should be a Python Row collected from get_top_event().
    """
    from datetime import timedelta
    from src.config import TRAJECTORY_WINDOW_MINUTES

    event_time = event_row["event_timestamp"]
    mmsi_a = event_row["mmsi_a"]
    mmsi_b = event_row["mmsi_b"]

    start_time = event_time - timedelta(minutes=TRAJECTORY_WINDOW_MINUTES)
    end_time = event_time + timedelta(minutes=TRAJECTORY_WINDOW_MINUTES)

    return (
        df
        .filter(f.col("mmsi").isin([mmsi_a, mmsi_b]))
        .filter(
            (f.col("timestamp") >= f.lit(start_time))
            & (f.col("timestamp") <= f.lit(end_time))
        )
        .select(
            "timestamp",
            "mmsi",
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


def filter_service_only_events(refined_events):
    """
    Remove close-proximity events where both vessels are operational/service craft.
    These pairs often represent rescue, patrol, pilot, or harbor operations rather
    than collision events between commercial vessels.
    """
    return refined_events.filter(
        ~(
            f.col("ship_type_a").isin(SERVICE_SHIP_TYPES)
            & f.col("ship_type_b").isin(SERVICE_SHIP_TYPES)
        )
    )


def get_final_collision_event(refined_events):
    return (
        filter_service_only_events(refined_events)
        .orderBy("distance_between_m")
        .limit(1)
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
