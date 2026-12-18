"""Verified bytes and strict invented-fixture decoding at the I boundary."""
import csv
from ..adapters.fixture import parse
from ..errors import require
from ..manifest import audit_member, safe_path
from .common import insert


def materialize(conn, *, node, lock, root, tables, parents):
    role = node["role"].removeprefix("I:")
    item = next(item for item in lock["inputs"] if item["role"] == role)
    require(lock["profile"] == "fixture", "unsupported_adapter", "Only invented fixture adapters are executable.", "Use the reviewed fixture profile; native sources are deferred.")
    audit_member(root, item)
    values = []
    with safe_path(root, item["acquisition"]["path"]).open(encoding="utf-8", newline="") as stream:
        for number, row in enumerate(csv.DictReader(stream), 1):
            typed = parse(item["envelope"]["product"], row)
            if typed.get("excluded"):
                continue
            values.append({"input_id": item["input_id"], "row_number": number, "layer": item["envelope"]["layer"],
                           "feature_id": None, "fields": {"native": row, "typed": typed}})
    insert(conn, tables, "source", values)
