from pyspark.sql import functions as f
from pyspark.sql.window import Window

from src.config import (
    CENTER_LAT,
    CENTER_LON,
    RADIUS_NM,
    RADIUS_KM,
    VESSEL_MOBILE_TYPES,
    MAX_REASONABLE_SPEED_KNOTS,
    MIN_GPS_JUMP_DISTANCE_KM,
    PORT_EXCLUSION_RADIUS_KM,
)
from src.geo import add_haversine_distance_to_point, bounding_box, haversine_distance_expr
from src.ports import (
    load_port_zones,
    filter_ports_near_assignment_area,
    remove_port_zone_points,
)


UNKNOWN_TEXT_VALUES = ["Unknown", "Undefined", "Unknown value", ""]


TEXT_COLUMNS = [
    "type_of_mobile",
    "navigational_status",
    "imo",
    "callsign",
    "vessel_name",
    "ship_type",
    "cargo_type",
    "position_fixing_device",
    "destination",
    "eta",
    "data_source_type",
]


def load_raw_ais(spark, input_path, schema):
    return (
        spark.read
        .option("header", True)
        .option("enforceSchema", True)
        .schema(schema)
        .csv(input_path)
    )


def parse_timestamp(df):
    return df.withColumn(
        "timestamp",
        f.to_timestamp(f.col("timestamp_raw"), "dd/MM/yyyy HH:mm:ss")
    )


def normalize_text_placeholders(df):
    result = df

    for column_name in TEXT_COLUMNS:
        result = result.withColumn(
            column_name,
            f.when(
                f.trim(f.col(column_name)).isin(UNKNOWN_TEXT_VALUES),
                f.lit(None)
            ).otherwise(f.trim(f.col(column_name)))
        )

    return result


def clean_ais_values(df):
    return (
        normalize_text_placeholders(df)
        .withColumn(
            "rot",
            f.when(f.col("rot") == -128, f.lit(None)).otherwise(f.col("rot"))
        )
        .withColumn(
            "sog",
            f.when(
                (f.col("sog") < 0) | (f.col("sog") >= 102.3),
                f.lit(None)
            ).otherwise(f.col("sog"))
        )
        .withColumn(
            "cog",
            f.when(
                (f.col("cog") < 0) | (f.col("cog") >= 360),
                f.lit(None)
            ).otherwise(f.col("cog"))
        )
        .withColumn(
            "heading",
            f.when(f.col("heading") == 511, f.lit(None)).otherwise(f.col("heading"))
        )
        .filter(
            (f.col("timestamp").isNotNull())
            & (f.col("mmsi").isNotNull())
            & (f.col("latitude").between(-90.0, 90.0))
            & (f.col("longitude").between(-180.0, 180.0))
        )
    )


def filter_vessels(df):
    return df.filter(f.col("type_of_mobile").isin(VESSEL_MOBILE_TYPES))


def filter_assignment_area(df):
    bbox = bounding_box(CENTER_LAT, CENTER_LON, RADIUS_NM)

    df_bbox = df.filter(
        (f.col("latitude").between(bbox["lat_min"], bbox["lat_max"]))
        & (f.col("longitude").between(bbox["lon_min"], bbox["lon_max"]))
    )

    return (
        add_haversine_distance_to_point(
            df_bbox,
            lat_col="latitude",
            lon_col="longitude",
            target_lat=CENTER_LAT,
            target_lon=CENTER_LON,
            output_col="distance_to_center_km",
        )
        .filter(f.col("distance_to_center_km") <= RADIUS_KM)
    )


def add_reported_moving_flag(df, min_sog_knots=1.0):
    return df.withColumn(
        "reported_moving",
        f.when(
            f.col("sog").isNotNull() & (f.col("sog") >= min_sog_knots),
            f.lit(True)
        ).otherwise(f.lit(False))
    )


def remove_gps_jumps(df):
    df = df.withColumn("event_date", f.to_date("timestamp"))

    w = Window.partitionBy("mmsi", "event_date").orderBy("timestamp")

    with_prev = (
        df
        .withColumn("prev_timestamp", f.lag("timestamp").over(w))
        .withColumn("prev_latitude", f.lag("latitude").over(w))
        .withColumn("prev_longitude", f.lag("longitude").over(w))
        .withColumn(
            "seconds_from_prev",
            f.unix_timestamp("timestamp") - f.unix_timestamp("prev_timestamp")
        )
    )

    distance_km = haversine_distance_expr(
        "prev_latitude",
        "prev_longitude",
        "latitude",
        "longitude",
    )

    with_motion = (
        with_prev
        .withColumn(
            "distance_from_prev_km",
            f.when(
                f.col("prev_latitude").isNotNull()
                & f.col("prev_longitude").isNotNull()
                & (f.col("seconds_from_prev") > 0),
                distance_km
            ).otherwise(f.lit(None))
        )
        .withColumn(
            "implied_speed_knots",
            f.when(
                (f.col("seconds_from_prev") > 0)
                & f.col("distance_from_prev_km").isNotNull(),
                (f.col("distance_from_prev_km") / f.col("seconds_from_prev")) * 3600.0 / 1.852
            ).otherwise(f.lit(None))
        )
        .withColumn(
            "gps_jump",
            f.when(
                (f.col("implied_speed_knots") > MAX_REASONABLE_SPEED_KNOTS)
                & (f.col("distance_from_prev_km") > MIN_GPS_JUMP_DISTANCE_KM),
                f.lit(True)
            ).otherwise(f.lit(False))
        )
    )

    return with_motion.filter(f.col("gps_jump") == False).drop("event_date")


def preprocess_raw_ais(spark, input_path, schema):
    raw = load_raw_ais(spark, input_path, schema)

    return (
        raw
        .transform(parse_timestamp)
        .transform(clean_ais_values)
        .transform(filter_vessels)
        .transform(filter_assignment_area)
        .transform(add_reported_moving_flag)
        .transform(remove_gps_jumps)
    )


def preprocess_raw_ais_with_ports(spark, input_path, schema, ports_path):
    raw = load_raw_ais(spark, input_path, schema)

    cleaned = (
        raw
        .transform(parse_timestamp)
        .transform(clean_ais_values)
        .transform(filter_vessels)
        .transform(filter_assignment_area)
    )

    ports = load_port_zones(
        spark,
        ports_path=ports_path,
        default_port_exclusion_radius_km=PORT_EXCLUSION_RADIUS_KM,
    )

    nearby_ports = filter_ports_near_assignment_area(ports)

    without_ports = remove_port_zone_points(cleaned, nearby_ports)

    return (
        without_ports
        .transform(add_reported_moving_flag)
        .transform(remove_gps_jumps)
    )


