"""Convert the preserved invented roster into an explicit executable request."""
from pathlib import Path

from .. import canonical as c
from .. import manifest
from ..errors import require
from ..policy import PRODUCTS, PURPOSES


def make_request(root: Path, *, engine_fingerprint: dict) -> dict:
    """Pin original generator hashes; changed members require explicit refresh."""
    return _request(root, engine_fingerprint=engine_fingerprint, refresh=False)


def refresh_request(root: Path, *, engine_fingerprint: dict) -> dict:
    """Explicitly request a new identity for deliberately changed fixture bytes."""
    return _request(root, engine_fingerprint=engine_fingerprint, refresh=True)


def _request(root, *, engine_fingerprint, refresh):
    from ..adapters.fixture import headers, mapping
    legacy = manifest.read_document(Path(root) / "fixture-source-lock.json")
    require(legacy["schema"] == 1 and legacy["profile"] == "fixture")
    config = manifest.executable_config()
    request = {"schema": "v4.request/1", "profile": "fixture", "as_of": legacy["as_of"], "input_directory": "inputs",
               "scope": {"schema": "v4.scope/1", "kind": "fixture", "id": legacy["scope"]["id"],
                         "territories": ["GB-ENG", "GY", "IM", "JE"], "complete": True},
               "policy": {"schema": "v4.policy/1", "id": "fixture-only", "revision": "1", "products": list(PRODUCTS),
                          "observations_enabled": False, "prefill_enabled": False,
                          "notices": [{"id": "fixture", "text": "Invented fixture only; no national coverage or source licence is asserted."}]},
               "grants": [], "inputs": [], "config": config,
               "transforms": manifest.executable_transforms(config, engine_fingerprint)}
    for source in legacy["inputs"]:
        for member in source["files"]:
            product = member["role"] if source["source"] == "os_open_lids" else source["source"]
            require(member["header"] == headers(product), detail="The fixture roster has an unexpected native header.")
            selection = {"schema": "v4.selection/1", "fields": sorted(member["header"]), "partitions": [], "languages": []}
            parser = manifest.fixture_parser_descriptor(product)
            columns = mapping(product)
            envelope = {"schema": "v4.input/1", "publisher": "fixture", "product": product,
                        "source_release": source["release"], "role": member["role"], "member": member["member"],
                        "member_sha256": None if refresh else member["sha256"], "bytes": None if refresh else member["bytes"],
                        "records": None if refresh else member["records"], "format": member["format"], "encoding": member["encoding"],
                        "layer": member["layer"], "crs": member["crs"],
                        "coverage": {"start": None, "end": None, "source_epoch": source["coverage_date"]},
                        "selection_digest": c.canonical_digest(selection), "parser_digest": c.canonical_digest(parser),
                        "mapping_digest": c.canonical_digest(columns)}
            request["inputs"].append({"role": product + "." + member["role"], "grant_id": source["grant_id"],
                                      "envelope": envelope, "selection": selection, "parser": parser, "mapping": columns,
                                      "acquisition": {"path": "inputs/" + member["member"], "retrieved_utc": source["retrieved_utc"],
                                                      "origin": source["origin"], "expected_header": member["header"]}})
    request["inputs"].sort(key=lambda item: item["role"])
    request["grants"] = [{"schema": "v4.grant/1", "id": "fixture-local", "revision": "1", "decision": "allow", "fixture_only": True,
                           "products": list(PRODUCTS), "source_releases": ["synthetic-1"],
                           "roles": sorted(item["role"] for item in request["inputs"]),
                           "fields": sorted({field for item in request["inputs"] for field in item["selection"]["fields"]}),
                           "territories": sorted(set(request["scope"]["territories"]) | {"GB-SCT", "GB-WLS"}), "environments": ["lab"],
                           "purposes": {purpose: True for purpose in PURPOSES},
                           "valid_from": "2020-01-01T00:00:00Z", "valid_until": "2099-01-01T00:00:00Z", "review_due": "2098-01-01T00:00:00Z",
                           "reviewer": "synthetic-fixture-reviewer", "evidence_id": "golden-1-invented-inputs",
                           "terms_uri": "fixture://golden-1/terms", "terms_sha256": c.canonical_digest({"terms": "invented fixture lab only"}),
                           "attribution": "Synthetic golden fixture; no production source permissions."}]
    return request
