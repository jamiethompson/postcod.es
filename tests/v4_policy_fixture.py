"""Small complete manifest fixture shared by independent M1 integration tests."""
from copy import deepcopy
import hashlib
from pathlib import Path

from pipeline.v4.canonical import canonical_digest
from pipeline.v4.manifest import default_config, default_transforms, parser_descriptor
from pipeline.v4.policy import PRODUCTS, PURPOSES


def refresh_request(spec):
    for item in spec["inputs"]:
        for name in ("selection", "parser", "mapping"):
            item["envelope"][name + "_digest"] = canonical_digest(item[name])
    spec["transforms"] = default_transforms(spec["config"])
    return spec


def make_request(root: Path):
    inputs = root / "inputs"
    inputs.mkdir(parents=True)
    roles = [product + ".part01" for product in PRODUCTS]
    grant = {"schema": "v4.grant/1", "id": "fixture-local", "revision": "1", "decision": "allow", "fixture_only": True,
             "products": list(PRODUCTS), "source_releases": ["synthetic-1"], "roles": sorted(roles), "fields": ["ID"],
             "territories": ["GB-ENG"], "environments": ["lab"], "purposes": {purpose: True for purpose in PURPOSES},
             "valid_from": "2020-01-01T00:00:00Z", "valid_until": "2099-01-01T00:00:00Z", "review_due": "2098-01-01T00:00:00Z",
             "reviewer": "fixture-reviewer", "evidence_id": "synthetic-lab-evidence", "terms_uri": "fixture://terms/local",
             "terms_sha256": hashlib.sha256(b"fixture terms").hexdigest(), "attribution": "Synthetic fixture; no production permissions."}
    spec = {"schema": "v4.request/1", "profile": "fixture", "as_of": "2026-11-30", "input_directory": "inputs",
            "scope": {"schema": "v4.scope/1", "kind": "fixture", "id": "m1-test", "territories": ["GB-ENG"], "complete": False},
            "policy": {"schema": "v4.policy/1", "id": "fixture-only", "revision": "1", "products": list(PRODUCTS),
                       "observations_enabled": False, "prefill_enabled": False, "notices": [{"id": "fixture", "text": "Synthetic only."}]},
            "grants": [grant], "inputs": [], "config": default_config(), "transforms": {}}
    for product in PRODUCTS:
        name = product + ".csv"
        raw = b"ID\n1\n"
        (inputs / name).write_bytes(raw)
        item = {"role": product + ".part01", "grant_id": "fixture-local",
                "acquisition": {"path": "inputs/" + name, "retrieved_utc": "2026-12-18T00:00:00Z", "origin": "fixture://m1/" + name, "expected_header": ["ID"]},
                "selection": {"schema": "v4.selection/1", "fields": ["ID"], "partitions": [], "languages": []},
                "parser": parser_descriptor(), "mapping": {"schema": "v4.mapping/1", "columns": [{"source": "ID", "target": "id", "type": "int64", "nullable": False}]},
                "envelope": {"schema": "v4.input/1", "publisher": "fixture", "product": product, "source_release": "synthetic-1", "role": "part01", "member": name,
                             "member_sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw), "records": 1,
                             "format": "csv", "encoding": "utf-8", "layer": None, "crs": None,
                             "coverage": {"start": None, "end": None, "source_epoch": None}, "selection_digest": "0" * 64, "parser_digest": "0" * 64, "mapping_digest": "0" * 64}}
        spec["inputs"].append(item)
    return refresh_request(spec)
