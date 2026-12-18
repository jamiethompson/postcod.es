"""Typed invented directory intake; territory permission is never inferred."""
from .fixture_common import decimal, exact, integer, month, postcode
from ..errors import require

HEADER = "pcds ctry26cd dointr doterm east1m north1m osgrdind lat long"
COUNTRIES = {"E92000001": ("ENG", "GB", "GBR", "GB-ENG"),
             "W92000004": ("WLS", "GB", "GBR", "GB-WLS"),
             "S92000003": ("SCT", "GB", "GBR", "GB-SCT")}


def parse(row):
    exact(row, HEADER)
    pc = postcode(row["pcds"])
    country = row["ctry26cd"]
    prefix = next((p for p in ("GY", "JE", "IM", "BT") if pc.startswith(p)), None)
    if prefix == "BT" or country == "N92000002":
        require(prefix == "BT" and country == "N92000002", "territory_prefix_country_conflict",
                "Territory fields conflict.", "Review the declared source territory fields.")
        return {"excluded": True}
    islands = {"GY": ("L93000001", "GG", "GGY"), "JE": ("L93000001", "JE", "JEY"),
               "IM": ("M83000003", "IM", "IMN")}
    if prefix in islands:
        expected, territory, iso3 = islands[prefix]
        require(country == expected, "territory_prefix_country_conflict", "Territory fields conflict.", "Review the declared source territory fields.")
        iso2, subdivision = territory, None
    else:
        require(country in COUNTRIES, "territory_country_unknown", "A territory code is unsupported.", "Review the declared source territory mapping.")
        territory, iso2, iso3, subdivision = COUNTRIES[country]
        if pc == "GIR0AA":
            territory = "SPECIAL"
    east, north = integer(row["east1m"], nullable=True), integer(row["north1m"], nullable=True)
    require((east is None) == (north is None), "coordinate_pair_invalid", "A coordinate pair is incomplete.", "Restore paired source coordinates.")
    lat, lon = decimal(row["lat"], nullable=True), decimal(row["long"], nullable=True)
    require((lat is None) == (lon is None), "coordinate_pair_invalid", "A coordinate pair is incomplete.", "Restore paired source coordinates.")
    if lat == "99.999999":
        lat = lon = None
    if lat is not None:
        require(-90 <= float(lat) <= 90 and -180 <= float(lon) <= 180, "coordinate_invalid", "A coordinate is outside its declared CRS range.", "Restore valid source coordinates.")
    quality = integer(row["osgrdind"])
    if quality == 9:
        east = north = None
    introduced=month(row["dointr"],nullable=True)
    terminated=month(row["doterm"],nullable=True)
    require(introduced is None or terminated is None or introduced <= terminated,
            "directory_lifetime_invalid","A directory lifetime is reversed.","Review the source history dates.")
    return {"excluded": False, "postcode_norm": pc, "postcode": pc[:-3] + " " + pc[-3:],
            "territory": territory, "country_iso2": iso2, "country_iso3": iso3, "subdivision_code": subdivision,
            "introduced_ym": introduced, "terminated_ym": terminated,
            "lat": lat, "lon": lon, "easting": east, "northing": north, "grid_quality": str(quality)}
