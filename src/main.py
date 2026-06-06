import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as f

from src.schema import AIS_SCHEMA
from src.preprocessing import preprocess_raw_ais_with_ports
from src.candidates import (
    prepare_candidate_points,
    generate_candidate_pairs,
    summarize_close_pairs,
)
from src.events import (
    get_best_event_like_pairs,
    get_final_collision_event,
    extract_trajectory_window,
)
from src.refinement import refine_candidate_pairs
from src.visualization import save_collision_map


def parse_args():
    parser = argparse.ArgumentParser(
        description="Detect vessel collision / closest physical proximity event from AIS data."
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Input AIS CSV path or glob, e.g. /app/data/*.csv",
    )

    parser.add_argument(
        "--ports",
        required=True,
        help="Port zones CSV path, e.g. /app/project/data/ports_dma_region.csv",
    )

    parser.add_argument(
        "--output",
        required=True,
        help="Output directory.",
    )

    parser.add_argument(
        "--top-candidates",
        type=int,
        default=50,
        help="Number of H3 candidate pairs to refine.",
    )

    parser.add_argument(
        "--spark-shuffle-partitions",
        type=int,
        default=200,
        help="Spark SQL shuffle partitions.",
    )

    return parser.parse_args()


def row_to_jsonable_dict(row):
    result = {}

    for key, value in row.asDict().items():
        if hasattr(value, "isoformat"):
            result[key] = value.isoformat(sep=" ")
        else:
            result[key] = value

    return result


def main():
    args = parse_args()

    output_dir = Path(args.output)
    output_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("AIS Collision Detection")
        .config("spark.sql.shuffle.partitions", str(args.spark_shuffle_partitions))
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    print("[1/8] Preprocessing raw AIS data...")
    clean_points = preprocess_raw_ais_with_ports(
        spark=spark,
        input_path=args.input,
        schema=AIS_SCHEMA,
        ports_path=args.ports,
    )

    print("[2/8] Preparing H3 candidate points...")
    candidate_points = prepare_candidate_points(clean_points)

    print("[3/8] Generating candidate pairs...")
    candidate_pairs = generate_candidate_pairs(candidate_points)

    print("[4/8] Summarizing close pairs...")
    pair_summary = summarize_close_pairs(candidate_pairs)

    print("[5/8] Selecting event-like pairs...")
    event_like_pairs = get_best_event_like_pairs(
        pair_summary,
        limit=args.top_candidates,
    )

    print("[6/8] Refining candidate pairs using original cleaned AIS points...")
    refined_events = refine_candidate_pairs(
        clean_points=clean_points,
        event_like_pairs=event_like_pairs,
        max_time_diff_seconds=30,
    )

    print("[7/8] Selecting final collision event...")
    final_event = get_final_collision_event(refined_events)

    final_event_rows = final_event.collect()

    if not final_event_rows:
        raise RuntimeError("No final collision event found.")

    final_event_row = final_event_rows[0]

    print("[8/8] Extracting trajectory window and saving outputs...")
    trajectory = extract_trajectory_window(
        clean_points=clean_points,
        final_event_row=final_event_row,
    )

    final_event_output = str(output_dir / "final_collision_event")
    trajectory_output = str(output_dir / "final_collision_trajectory")
    candidates_output = str(output_dir / "refined_candidate_events")
    map_output = str(output_dir / "collision_trajectory_map.html")
    json_output = output_dir / "final_collision_event.json"

    final_event.coalesce(1).write.mode("overwrite").option("header", True).csv(
        final_event_output
    )

    trajectory.coalesce(1).write.mode("overwrite").option("header", True).csv(
        trajectory_output
    )

    refined_events.orderBy("distance_between_m").coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(candidates_output)

    trajectory_pdf = trajectory.toPandas()

    save_collision_map(
        trajectory_pdf=trajectory_pdf,
        final_event_row=final_event_row,
        output_path=map_output,
    )

    with open(json_output, "w", encoding="utf-8") as f_json:
        json.dump(
            row_to_jsonable_dict(final_event_row),
            f_json,
            indent=2,
            ensure_ascii=False,
        )

    print("\nFinal collision / closest-proximity event:")
    print(f"  Vessel A: {final_event_row['vessel_name_a']} | MMSI {final_event_row['mmsi_a']} | IMO {final_event_row['imo_a']}")
    print(f"  Vessel B: {final_event_row['vessel_name_b']} | MMSI {final_event_row['mmsi_b']} | IMO {final_event_row['imo_b']}")
    print(f"  Event timestamp: {final_event_row['event_timestamp']}")
    print(f"  Coordinates: {final_event_row['event_latitude']}, {final_event_row['event_longitude']}")
    print(f"  AIS-position distance: {final_event_row['distance_between_m']:.2f} m")

    print("\nOutputs:")
    print(f"  {final_event_output}")
    print(f"  {trajectory_output}")
    print(f"  {candidates_output}")
    print(f"  {map_output}")
    print(f"  {json_output}")

    spark.stop()


if __name__ == "__main__":
    main()
