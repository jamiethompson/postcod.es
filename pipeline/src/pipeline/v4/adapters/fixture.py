"""Closed adapter dispatch for the invented r1 inputs, never native data."""
from . import fixture_directory, fixture_names, fixture_properties, fixture_roads
from ..errors import require


def parse(product, row):
    if product == "onspd":
        return fixture_directory.parse(row)
    if product in ("nsul", "lids_11"):
        return fixture_properties.parse(product, row)
    if product in ("lids_10", "os_open_names", "os_open_usrn"):
        return fixture_names.parse(product, row)
    require(product == "os_open_roads", detail="No typed fixture adapter supports this product.")
    return fixture_roads.parse(row)


def headers(product):
    return {
        "onspd": fixture_directory.HEADER.split(),
        "nsul": ["UPRN", "PCDS"],
        "lids_11": ["IDENTIFIER_1", "IDENTIFIER_2"],
        "lids_10": ["IDENTIFIER_1", "IDENTIFIER_2"],
        "os_open_usrn": ["usrn", "street_type"],
        "os_open_names": ["ID", "LOCAL_TYPE", "NAME1", "POSTCODE_DISTRICT"],
        "os_open_roads": ["id", "road_name_toid", "name_1", "wkt"],
    }[product]


def mapping(product):
    return {"schema": "v4.mapping/1", "columns": [
        {"source": name, "target": name, "type": "text", "nullable": False}
        for name in sorted(headers(product), key=lambda name: name.encode())]}


def validate_scope(product, typed, scope, grant):
    """Validate observed territory; never infer a GB country from an outward area."""
    if typed.get("excluded"):
        return
    territory = None
    if product == "onspd":
        territory = {"ENG": "GB-ENG", "WLS": "GB-WLS", "SCT": "GB-SCT", "GG": "GY",
                     "IM": "IM", "JE": "JE", "SPECIAL": "SPECIAL"}[typed["territory"]]
    elif product in ("nsul", "os_open_names"):
        postcode_norm = typed["postcode_norm"] if product == "nsul" else typed["postcode_district"]
        if postcode_norm in ("GIR0AA", "GIR"):
            territory = "SPECIAL"
        else:
            territory = next((prefix for prefix in ("GY", "JE", "IM") if postcode_norm.startswith(prefix)), None)
        if territory is None:
            require({"GB-ENG", "GB-SCT", "GB-WLS"} <= set(grant["territories"]), "grant_scope_mismatch",
                    "A country-unknown postcode-bearing input requires permitted influence across all GB countries.",
                    "Use an explicitly reviewed full-GB fixture grant or provide a supported country-aware source.", 3)
    if territory is not None:
        require(territory in scope["territories"] and territory in grant["territories"], "grant_scope_mismatch",
                "An observed territory falls outside the declared scope or grant.", "Review the intended source and territory scope before rebuilding.", 3)
