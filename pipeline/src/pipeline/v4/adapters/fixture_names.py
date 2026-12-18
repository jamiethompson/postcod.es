"""Typed invented name/identifier rows; matching lives in the naming stage."""
import re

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
    district = postcode_district(row["POSTCODE_DISTRICT"])
    if district.startswith("BT"):
        return {"excluded": True}
    require(bool(row["ID"]) and bool(row["NAME1"]))
    return {"whole_road_toid": row["ID"], "local_type": row["LOCAL_TYPE"],
            "display_name": row["NAME1"], "postcode_district": district}


# This is the outward component of the reviewed C0 postcode grammar, plus its
# explicit GIR syntax exception. A district is never a full-postcode observation.
DISTRICT = re.compile(r"(?:GIR|[A-PR-UWYZ][0-9][0-9A-HJKPSTUW]?|[A-PR-UWYZ][A-HK-Y][0-9][0-9ABEHMNPRVWXY]?)\Z", re.ASCII)


def postcode_district(value):
    """Normalize ASCII case only; malformed or fuzzy district text fails closed."""
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9]{2,4}", value, re.ASCII) is not None,
            "invalid_format", "A fixture postcode district is invalid.", "Restore a single valid ASCII outward district.")
    normalized = value.upper()
    require(DISTRICT.fullmatch(normalized) is not None, "invalid_format",
            "A fixture postcode district is invalid.", "Restore a single valid ASCII outward district.")
    return normalized
