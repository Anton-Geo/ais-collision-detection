from pyspark.sql import functions as f
from pyspark.sql.types import ArrayType, StringType

from src.config import H3_RESOLUTION, H3_K_RING


@f.udf(returnType=StringType())
def latlon_to_h3_cell(latitude, longitude):
    import h3

    if latitude is None or longitude is None:
        return None

    return h3.latlng_to_cell(float(latitude), float(longitude), H3_RESOLUTION)


@f.udf(returnType=ArrayType(StringType()))
def h3_neighbor_cells(h3_cell):
    import h3

    if h3_cell is None:
        return []

    return list(h3.grid_disk(h3_cell, H3_K_RING))


def add_h3_index(df):
    return df.withColumn(
        "h3_cell",
        latlon_to_h3_cell(f.col("latitude"), f.col("longitude"))
    )


def add_h3_neighbors(df):
    return (
        df
        .withColumn("h3_neighbor_cells", h3_neighbor_cells(f.col("h3_cell")))
        .withColumn("h3_neighbor_cell", f.explode(f.col("h3_neighbor_cells")))
        .drop("h3_neighbor_cells")
    )
