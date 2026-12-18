"""Declared synthetic line geometry; PostGIS performs geometry validation."""
from .fixture_common import exact
from ..errors import require


def parse(row):
    exact(row, "id road_name_toid name_1 wkt")
    require(bool(row["id"]) and bool(row["wkt"]))
    return {"segment_id": row["id"], "whole_road_toid": row["road_name_toid"] or None,
            "display_name": row["name_1"] or None, "wkt": row["wkt"]}
