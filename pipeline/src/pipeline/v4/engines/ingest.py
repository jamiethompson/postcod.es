"""Verified bytes and strict invented-fixture decoding at the I boundary."""
import csv
import hashlib
import io
from ..adapters.fixture import parse, validate_scope
from ..errors import require
from ..manifest import audit_member, safe_path, is_native_lids, is_native_ons, is_native_names, is_native_geopackage
from .common import insert


def materialize(conn, *, node, lock, root, tables, parents):
    role = node["role"].removeprefix("I:")
    item = next(item for item in lock["inputs"] if item["role"] == role)
    require(lock["profile"] == "fixture", "unsupported_adapter", "Only invented fixture adapters are executable.", "Use the reviewed fixture profile; native sources are deferred.")
    if is_native_geopackage(item):
        from ..native_geopackage_intake import materialize
        materialize(conn, root, item, tables)
        return
    if is_native_names(item):
        from ..native_names_intake import materialize
        grant = next(grant for grant in lock["grants"] if grant["id"] == item["grant_id"])
        materialize(conn, root, item, tables, scope=lock["scope"], grant=grant)
        return
    if is_native_ons(item):
        from ..native_ons_intake import materialize
        grant = next(grant for grant in lock["grants"] if grant["id"] == item["grant_id"])
        materialize(conn, root, item, tables, scope=lock["scope"], grant=grant)
        return
    if is_native_lids(item):
        from ..native_lids_intake import materialize
        materialize(conn, root, item, tables)
        return
    audit_member(root, item)
    product=item["envelope"]["product"]
    expected_crs="EPSG:27700" if product in ("onspd","os_open_roads") else None
    require(item["envelope"]["crs"]==expected_crs,"crs_mismatch","Fixture CRS does not match the typed adapter.","Restore the explicitly declared fixture CRS.")
    raw=safe_path(root,item["acquisition"]["path"]).read_bytes()
    require(hashlib.sha256(raw).hexdigest()==item["envelope"]["member_sha256"] and len(raw)==item["envelope"]["bytes"],
            "input_digest_mismatch","Source bytes changed before typed intake.","Restore the immutable locked member.")
    values = []
    excluded = []
    grant = next(grant for grant in lock["grants"] if grant["id"] == item["grant_id"])
    with io.StringIO(raw.decode("utf-8"),newline="") as stream:
        for number, row in enumerate(csv.DictReader(stream), 1):
            typed = parse(item["envelope"]["product"], row)
            validate_scope(product, typed, lock["scope"], grant)
            if typed.get("excluded"):
                excluded.append({"input_id":item["input_id"],"source_record":"row:"+str(number),
                    "rule_id":"territory_excluded","severity":"excluded","count":1,"diagnostic_reference":None})
                continue
            values.append({"input_id": item["input_id"], "row_number": number, "layer": item["envelope"]["layer"],
                           "feature_id": None, "fields": {"native": row, "typed": typed}})
    require(len(values)+len(excluded)==item["envelope"]["records"],"input_count_mismatch",
            "Typed input reconciliation differs from the locked record count.","Restore and verify the complete immutable member.")
    insert(conn, tables, "source", values)
    insert(conn, tables, "quarantine", excluded)
