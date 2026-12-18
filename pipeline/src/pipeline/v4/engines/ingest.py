"""Verified bytes and strict invented-fixture decoding at the I boundary."""
import csv
import hashlib
import io
from ..adapters.fixture import parse
from ..errors import require
from ..manifest import audit_member, safe_path
from .common import insert


def materialize(conn, *, node, lock, root, tables, parents):
    role = node["role"].removeprefix("I:")
    item = next(item for item in lock["inputs"] if item["role"] == role)
    require(lock["profile"] == "fixture", "unsupported_adapter", "Only invented fixture adapters are executable.", "Use the reviewed fixture profile; native sources are deferred.")
    audit_member(root, item)
    product=item["envelope"]["product"]
    expected_crs="EPSG:27700" if product in ("onspd","os_open_roads") else None
    require(item["envelope"]["crs"]==expected_crs,"crs_mismatch","Fixture CRS does not match the typed adapter.","Restore the explicitly declared fixture CRS.")
    raw=safe_path(root,item["acquisition"]["path"]).read_bytes()
    require(hashlib.sha256(raw).hexdigest()==item["envelope"]["member_sha256"] and len(raw)==item["envelope"]["bytes"],
            "input_digest_mismatch","Source bytes changed before typed intake.","Restore the immutable locked member.")
    values = []
    with io.StringIO(raw.decode("utf-8"),newline="") as stream:
        for number, row in enumerate(csv.DictReader(stream), 1):
            typed = parse(item["envelope"]["product"], row)
            if typed.get("excluded"):
                continue
            values.append({"input_id": item["input_id"], "row_number": number, "layer": item["envelope"]["layer"],
                           "feature_id": None, "fields": {"native": row, "typed": typed}})
    insert(conn, tables, "source", values)
