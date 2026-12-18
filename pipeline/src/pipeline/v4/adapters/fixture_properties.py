"""Typed identifiers for synthetic NSUL and LIDS11; no vote aggregation."""
from ..errors import require
from .fixture_common import exact, integer, postcode


def parse(product, row):
    if product == "nsul":
        exact(row, "UPRN PCDS")
        postcode_norm = postcode(row["PCDS"])
        if postcode_norm.startswith("BT"):
            return {"excluded": True}
        require(integer(row["UPRN"]) > 0)
        return {"uprn": integer(row["UPRN"]), "postcode_norm": postcode_norm}
    exact(row, "IDENTIFIER_1 IDENTIFIER_2")
    require(integer(row["IDENTIFIER_1"]) > 0 and integer(row["IDENTIFIER_2"]) > 0)
    return {"uprn": integer(row["IDENTIFIER_1"]), "usrn": integer(row["IDENTIFIER_2"])}
