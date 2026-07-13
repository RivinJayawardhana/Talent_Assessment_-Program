"""4.2 Geographic & spatial analysis. Maps are per-city."""

from __future__ import annotations

import json

import numpy as np
import plotly.express as px
import streamlit as st

from data import cities, query
from ui import interpretation

# Declared downtown reference points (lon, lat) for the pricing gradient. The
# data has no centre, and a gradient needs an anchor; unknown cities fall back
# to the listing centroid. Deriving is acceptable HERE -- this is analysis, not
# the identity guard, so a rough centre only shifts a reference line.
CENTRES = {
    "albany":    (-73.7562, 42.6526),
    "antwerp":   (4.4025, 51.2194),
    "asheville": (-82.5515, 35.5951),
    "austin":    (-97.7431, 30.2672),
}


def _centre(city: str) -> tuple[float, float]:
    """Return the city's downtown anchor (lon, lat), or its listing centroid."""
    if city in CENTRES:
        return CENTRES[city]
    r = query(f"SELECT avg(longitude) lon, avg(latitude) lat "
              f"FROM mart.listing_master WHERE city_slug = '{city}'")
    return float(r["lon"][0]), float(r["lat"][0])


def _haversine(lat, lon, clat, clon):
    """Great-circle distance in km from each listing to the city centre."""
    r = 6371.0
    p1, p2 = np.radians(lat), np.radians(clat)
    dp, dl = np.radians(clat - lat), np.radians(clon - lon)
    a = np.sin(dp / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * r * np.arcsin(np.sqrt(a))


def _geojson(city: str) -> dict:
    """Assemble a GeoJSON FeatureCollection of ward polygons for the choropleths."""
    rows = query(f"""
        SELECT n.name_cleansed AS ward, n.geometry_geojson
        FROM warehouse.dim_neighbourhood n
        JOIN warehouse.dim_city c USING (city_key)
        WHERE c.city_slug = '{city}' AND n.has_geometry
    """)
    feats = []
    for _, r in rows.iterrows():
        try:
            geom = json.loads(r["geometry_geojson"])
        except (TypeError, ValueError):
            continue
        feats.append({"type": "Feature", "properties": {"ward": r["ward"]}, "geometry": geom})
    return {"type": "FeatureCollection", "features": feats}


def _choropleth(agg, gj, color, scale, clat, clon, title):
    """Build a ward-level choropleth map coloured by the given metric."""
    fig = px.choropleth_mapbox(
        agg, geojson=gj, locations="ward", featureidkey="properties.ward",
        color=color, color_continuous_scale=scale, mapbox_style="carto-positron",
        center={"lat": clat, "lon": clon}, zoom=9.5, opacity=0.7)
    fig.update_layout(margin=dict(l=0, r=0, t=30, b=0), title=title)
    return fig


def render() -> None:
    """Section 4.2: per-city maps — density and rating choropleths, a
    distance-to-centre price gradient, and a room-type cluster map."""
    st.header("4.2 Geographic & Spatial Analysis")
    city = st.sidebar.selectbox("City (maps are per-city)", cities())
    clon, clat = _centre(city)
    gj = _geojson(city)
    agg = query(f"""
        SELECT ward, listing_density, median_price_per_night, avg_rating
        FROM mart.neighbourhood_agg WHERE city_slug = '{city}'
    """)

    if not gj["features"] or agg.empty:
        st.info(f"No neighbourhood geometry loaded for {city}.")
    else:
        st.subheader("Listing density by neighbourhood")
        st.plotly_chart(_choropleth(agg, gj, "listing_density", "Blues", clat, clon,
                                    "Listings per ward"), use_container_width=True)
        interpretation(
            "Supply concentrates in a few central wards while the periphery stays thin. "
            "<b>For a host, the dense core means the most competition and the most "
            "walk-up demand;</b> for a city, it flags where short-term rentals are "
            "displacing the most long-term housing, and where any cap would bite first.")

        st.subheader("Average review score by neighbourhood")
        st.plotly_chart(_choropleth(agg, gj, "avg_rating", "RdYlGn", clat, clon,
                                    "Avg rating per ward"), use_container_width=True)
        interpretation(
            "Ratings are spatially sticky — some wards run consistently higher than "
            "others. <b>A low-rating cluster is rarely about the hosts; it is about the "
            "location</b> (noise, access, safety), which no amount of cleaning fixes. An "
            "investor should treat a ward's baseline rating as a ceiling on a new listing.")

    st.subheader("Pricing gradient — distance from the city centre")
    pts = query(f"""
        SELECT latitude, longitude, price_per_night
        FROM mart.listing_master
        WHERE city_slug = '{city}' AND price_per_night IS NOT NULL
          AND latitude IS NOT NULL AND longitude IS NOT NULL
    """)
    if not pts.empty:
        pts["dist_km"] = _haversine(pts["latitude"], pts["longitude"], clat, clon)
        pts["band_km"] = pts["dist_km"].round().clip(upper=15)
        grad = (pts.groupby("band_km")["price_per_night"].median().reset_index()
                .rename(columns={"price_per_night": "median_price"}))
        fig = px.line(grad, x="band_km", y="median_price", markers=True)
        fig.update_xaxes(title="km from centre").update_yaxes(title="median price")
        st.plotly_chart(fig, use_container_width=True)
        interpretation(
            "If the line slopes down, centrality carries a measurable premium — guests "
            "pay for walkable proximity, and a listing's location is priced in before its "
            "furnishings. <b>If it is flat, this market prices on amenity, not address,</b> "
            "and a well-appointed suburban listing can charge central rates. Which shape "
            "you see tells a host whether to compete on place or on product.")

    st.subheader("Where the room types cluster")
    scatter = query(f"""
        SELECT latitude, longitude, room_type, price_per_night
        FROM mart.listing_master
        WHERE city_slug = '{city}' AND room_type IS NOT NULL
          AND latitude IS NOT NULL AND longitude IS NOT NULL
    """)
    if not scatter.empty:
        fig = px.scatter_mapbox(
            scatter, lat="latitude", lon="longitude", color="room_type",
            mapbox_style="carto-positron", center={"lat": clat, "lon": clon},
            zoom=9.5, opacity=0.6)
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
        st.plotly_chart(fig, use_container_width=True)
        interpretation(
            "Entire-home listings tend to ring the tourist core while private rooms sit "
            "in residential belts. <b>That split is the commercial-vs-resident supply map:</b> "
            "the entire-home ring is where professional operators concentrate, and it is the "
            "geography a regulator would target first.")
