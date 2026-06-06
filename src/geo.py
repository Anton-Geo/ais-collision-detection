import math

from pyspark.sql import functions as f

from src.config import EARTH_RADIUS_KM


def add_haversine_distance_to_point(
    df,
    lat_col,
    lon_col,
    target_lat,
    target_lon,
    output_col,
):
    lat1 = f.radians(f.lit(target_lat))
    lon1 = f.radians(f.lit(target_lon))
    lat2 = f.radians(f.col(lat_col))
    lon2 = f.radians(f.col(lon_col))

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        f.pow(f.sin(dlat / 2), 2)
        + f.cos(lat1) * f.cos(lat2) * f.pow(f.sin(dlon / 2), 2)
    )

    distance_km = 2 * f.lit(EARTH_RADIUS_KM) * f.asin(f.sqrt(a))

    return df.withColumn(output_col, distance_km)


def haversine_distance_expr(lat1_col, lon1_col, lat2_col, lon2_col):
    lat1 = f.radians(f.col(lat1_col))
    lon1 = f.radians(f.col(lon1_col))
    lat2 = f.radians(f.col(lat2_col))
    lon2 = f.radians(f.col(lon2_col))

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        f.pow(f.sin(dlat / 2), 2)
        + f.cos(lat1) * f.cos(lat2) * f.pow(f.sin(dlon / 2), 2)
    )

    return 2 * f.lit(EARTH_RADIUS_KM) * f.asin(f.sqrt(a))


def bounding_box(center_lat, center_lon, radius_nm):
    lat_delta = radius_nm / 60.0
    lon_delta = radius_nm / (60.0 * math.cos(math.radians(center_lat)))

    return {
        "lat_min": center_lat - lat_delta,
        "lat_max": center_lat + lat_delta,
        "lon_min": center_lon - lon_delta,
        "lon_max": center_lon + lon_delta,
    }
