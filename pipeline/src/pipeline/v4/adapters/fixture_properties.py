"""Typed identifiers for synthetic NSUL and LIDS11; no vote aggregation."""
from .fixture_common import exact, integer, postcode


def parse(product, row):
    if product == "nsul":
        exact(row, "UPRN PCDS")
        return {"uprn": integer(row["UPRN"]), "postcode_norm": postcode(row["PCDS"])}
    exact(row, "IDENTIFIER_1 IDENTIFIER_2")
    return {"uprn": integer(row["IDENTIFIER_1"]), "usrn": integer(row["IDENTIFIER_2"])}
