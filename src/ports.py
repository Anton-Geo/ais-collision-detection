from pyspark.sql import functions as f
from pyspark.sql.functions import broadcast

from src.config import (
    CENTER_LAT,
    CENTER_LON,
    RADIUS_KM,
    EARTH_RADIUS_KM,
)


def _haversine_expr(lat1, lon1, lat2, lon2):
    lat1_rad = f.radians(lat1)
    lon1_rad = f.radians(lon1)
    lat2_rad = f.radians(lat2)
    lon2_rad = f.radians(lon2)

    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad

    a = (
        f.pow(f.sin(dlat / 2), 2)
        + f.cos(lat1_rad) * f.cos(lat2_rad) * f.pow(f.sin(dlon / 2), 2)
    )

    return 2 * f.lit(EARTH_RADIUS_KM) * f.asin(f.sqrt(a))


def load_port_zones(spark, ports_path, default_port_exclusion_radius_km):
    """
    Load port coordinates and create exclusion zones.

    If the CSV contains radius_km, it is used as port_radius_km.
    If radius_km is missing or null, default_port_exclusion_radius_km is used.
    """
    ports = (
        spark.read
        .option("header", True)
        .csv(ports_path)
        .select(
            f.col("port_name"),
            f.col("country"),
            f.col("latitude").cast("double").alias("port_latitude"),
            f.col("longitude").cast("double").alias("port_longitude"),
            f.col("radius_km").cast("double").alias("port_radius_km"),
        )
        .filter(
            f.col("port_latitude").isNotNull()
            & f.col("port_longitude").isNotNull()
        )
        .withColumn(
            "port_radius_km",
            f.coalesce(
                f.col("port_radius_km"),
                f.lit(float(default_port_exclusion_radius_km))
            )
        )
        .dropDuplicates(["port_name", "country", "port_latitude", "port_longitude"])
    )

    return ports


def filter_ports_near_assignment_area(ports_df, margin_km=5.0):
    """
    Keep only ports that may affect the assignment area.
    This avoids broadcasting all European ports unnecessarily.
    """
    distance_to_assignment_center_km = _haversine_expr(
        f.lit(CENTER_LAT),
        f.lit(CENTER_LON),
        f.col("port_latitude"),
        f.col("port_longitude"),
    )

    return (
        ports_df
        .withColumn("distance_to_assignment_center_km", distance_to_assignment_center_km)
        .filter(
            f.col("distance_to_assignment_center_km")
            <= f.lit(RADIUS_KM + margin_km + 10.0)
        )
    )


def remove_port_zone_points(df, ports_df):
    """
    Remove AIS points located inside any port exclusion zone.

    Ports are small enough to broadcast.
    """
    vessel_points = df.withColumn("_point_id", f.monotonically_increasing_id()).alias("v")
    ports = broadcast(ports_df).alias("p")

    distance_to_port_km = _haversine_expr(
        f.col("v.latitude"),
        f.col("v.longitude"),
        f.col("p.port_latitude"),
        f.col("p.port_longitude"),
    )

    port_point_ids = (
        vessel_points
        .join(
            ports,
            on=distance_to_port_km <= f.col("p.port_radius_km"),
            how="inner",
        )
        .select(f.col("v._point_id").alias("_point_id"))
        .distinct()
    )

    return (
        vessel_points
        .join(port_point_ids, on="_point_id", how="left_anti")
        .drop("_point_id")
    )
