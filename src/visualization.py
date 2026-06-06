import folium


VESSEL_COLORS = [
    "blue",
    "green",
    "purple",
    "orange",
    "darkred",
    "cadetblue",
]


def save_collision_map(trajectory_pdf, final_event_row, output_path):
    """
    Save an interactive HTML map with vessel trajectories and collision point.

    trajectory_pdf is a Pandas DataFrame collected from Spark after filtering
    to the ±10 minute event window.
    """
    event_lat = final_event_row["event_latitude"]
    event_lon = final_event_row["event_longitude"]

    m = folium.Map(
        location=[event_lat, event_lon],
        zoom_start=14,
        tiles="OpenStreetMap",
    )

    folium.Marker(
        location=[event_lat, event_lon],
        popup=(
            f"Closest approach<br>"
            f"Time: {final_event_row['event_timestamp']}<br>"
            f"Distance: {final_event_row['distance_between_m']:.2f} m<br>"
            f"{final_event_row['vessel_name_a']} / {final_event_row['vessel_name_b']}"
        ),
        tooltip="Closest approach",
        icon=folium.Icon(color="red", icon="warning-sign"),
    ).add_to(m)

    unique_mmsi = list(trajectory_pdf["mmsi"].dropna().unique())
    color_by_mmsi = {
        mmsi: VESSEL_COLORS[i % len(VESSEL_COLORS)]
        for i, mmsi in enumerate(unique_mmsi)
    }

    for mmsi, group in trajectory_pdf.groupby("mmsi"):
        group = group.sort_values("timestamp")

        if group["vessel_name"].notna().any():
            vessel_name = group["vessel_name"].dropna().iloc[-1]
        else:
            vessel_name = str(mmsi)

        color = color_by_mmsi[mmsi]
        points = group[["latitude", "longitude"]].dropna().values.tolist()

        if len(points) >= 2:
            folium.PolyLine(
                locations=points,
                weight=5,
                color=color,
                tooltip=f"{vessel_name} ({mmsi})",
            ).add_to(m)

        # Start marker
        first = group.iloc[0]
        folium.Marker(
            location=[first["latitude"], first["longitude"]],
            tooltip=f"START: {vessel_name}",
            popup=(
                f"START<br>"
                f"{vessel_name}<br>"
                f"MMSI: {first['mmsi']}<br>"
                f"Time: {first['timestamp']}<br>"
                f"SOG: {first['sog']}"
            ),
            icon=folium.Icon(color=color, icon="play"),
        ).add_to(m)

        # End marker
        last = group.iloc[-1]
        folium.Marker(
            location=[last["latitude"], last["longitude"]],
            tooltip=f"END: {vessel_name}",
            popup=(
                f"END<br>"
                f"{vessel_name}<br>"
                f"MMSI: {last['mmsi']}<br>"
                f"Time: {last['timestamp']}<br>"
                f"SOG: {last['sog']}"
            ),
            icon=folium.Icon(color=color, icon="stop"),
        ).add_to(m)

        # AIS points
        for _, row in group.iterrows():
            folium.CircleMarker(
                location=[row["latitude"], row["longitude"]],
                radius=3,
                color=color,
                fill=True,
                fill_color=color,
                popup=(
                    f"{vessel_name}<br>"
                    f"MMSI: {row['mmsi']}<br>"
                    f"Time: {row['timestamp']}<br>"
                    f"SOG: {row['sog']}<br>"
                    f"COG: {row['cog']}<br>"
                    f"Heading: {row['heading']}"
                ),
            ).add_to(m)

    legend_html = """
    <div style="
        position: fixed;
        bottom: 40px;
        left: 40px;
        width: 280px;
        z-index: 9999;
        background-color: white;
        border: 2px solid grey;
        padding: 10px;
        font-size: 14px;
    ">
    <b>Trajectory colors</b><br>
    """

    for mmsi, color in color_by_mmsi.items():
        name_series = trajectory_pdf.loc[trajectory_pdf["mmsi"] == mmsi, "vessel_name"].dropna()
        name = name_series.iloc[-1] if len(name_series) > 0 else str(mmsi)
        legend_html += f'<span style="color:{color};">●</span> {name} ({mmsi})<br>'

    legend_html += "</div>"
    m.get_root().html.add_child(folium.Element(legend_html))

    m.save(output_path)
