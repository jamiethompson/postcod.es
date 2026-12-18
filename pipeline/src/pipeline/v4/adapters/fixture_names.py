"""Typed invented name/identifier rows; matching lives in the naming stage."""
from .fixture_common import exact, integer
from ..errors import require


def parse(product, row):
    if product == "lids_10":
        exact(row, "IDENTIFIER_1 IDENTIFIER_2")
        require(bool(row["IDENTIFIER_1"]) and integer(row["IDENTIFIER_2"]) > 0)
        return {"whole_road_toid": row["IDENTIFIER_1"], "usrn": integer(row["IDENTIFIER_2"])}
    if product == "os_open_usrn":
        exact(row, "usrn street_type")
        require(integer(row["usrn"]) > 0)
        return {"usrn": integer(row["usrn"]), "street_type": integer(row["street_type"])}
    exact(row, "ID LOCAL_TYPE NAME1 POSTCODE_DISTRICT")
    require(bool(row["ID"]) and bool(row["NAME1"]))
    return {"whole_road_toid": row["ID"], "local_type": row["LOCAL_TYPE"],
            "display_name": row["NAME1"], "postcode_district": row["POSTCODE_DISTRICT"]}
