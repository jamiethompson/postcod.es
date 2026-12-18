#!/usr/bin/env python3
"""Offline C0 examples, not production validation or a pipeline implementation."""
from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from datetime import date
from decimal import Decimal, ROUND_HALF_EVEN
from pathlib import Path

HERE = Path(__file__).resolve().parent
UNICODE_VERSION = "17.0.0"
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
GRAMMAR = re.compile(r"(?:GIR0AA|(?:[A-PR-UWYZ][0-9][0-9A-HJKPSTUW]?|[A-PR-UWYZ][A-HK-Y][0-9][0-9ABEHMNPRVWXY]?)[0-9][ABD-HJLNP-UW-Z]{2})\Z", re.ASCII)
FIELDS = {
    "input": "publisher product source_release role member member_sha256 bytes records format encoding layer crs coverage selection_digest parser_digest mapping_digest",
    "lock": "profile as_of scope_digest policy_digest inputs config_digest",
    "transform": "stage implementation code semantic_dependencies rules_digest",
    "node": "stage output_schema_digest transform_digest config_digest scope_digest rights_digest dependencies calibration_digest",
    "candidate": "postcode_norm evidence_class usrns name_key",
    "release": "lock_digest contract_digest scoring_digest policy_digest capability_digest special_cases_digest calibration_digest roots outputs",
    "calibration": "prediction_basis_digest rules_digest eligibility_population_digest strata_digest evaluation_digest decision valid_from valid_until evaluator_key_id",
    "verification": "release_id seal_digest checks_digest policy_evaluation_digest target outcome reason_codes verifier_key_id",
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def nfc(value):
    require(not any(0xD800 <= ord(c) <= 0xDFFF for c in value), "surrogate")
    return unicodedata.normalize("NFC", value)


def normalized(value):
    if value is None or type(value) in (bool, int):
        return value
    if isinstance(value, str):
        return nfc(value)
    if isinstance(value, list):
        return [normalized(v) for v in value]
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            require(isinstance(key, str), "non-text key")
            key = nfc(key)
            require(key not in result, "duplicate normalized key")
            result[key] = normalized(item)
        return dict(sorted(result.items(), key=lambda pair: pair[0].encode("utf-8")))
    raise ValueError("noncanonical value type")


def canonical(value):
    return json.dumps(normalized(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def parse(text):
    def pairs(values):
        result = {}
        for key, value in values:
            key = nfc(key)
            require(key not in result, "duplicate normalized key")
            result[key] = value
        return result

    def reject_number(value):
        raise ValueError("float/exponent/nonfinite token")

    def integer(value):
        require(value != "-0", "negative zero token")
        return int(value)

    return normalized(json.loads(text, object_pairs_hook=pairs, parse_float=reject_number,
                                 parse_constant=reject_number, parse_int=integer))


def keys(value, expected):
    require(isinstance(value, dict) and set(value) == set(expected.split()), "closed field set")


def text(value):
    require(isinstance(value, str) and bool(value) and value == nfc(value), "nonempty NFC text")


def hash_value(value, nullable=False):
    require((nullable and value is None) or (isinstance(value, str) and DIGEST.fullmatch(value) is not None), "full digest")


def number(value, minimum=0):
    require(type(value) is int and minimum <= value <= 2**63 - 1, "int64 range")


def ordered(items, key):
    require(isinstance(items, list), "array required")
    values = [key(item) for item in items]
    require(values == sorted(values) and len(set(values)) == len(values), "unique ordered array")


def day(value):
    require(isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is not None, "date format")
    date.fromisoformat(value)


def envelope(value):
    """Check the closed identity envelopes used in these vectors."""
    value = normalized(value)
    schema = value.get("schema", "")
    kind = schema.removeprefix("v4.").removesuffix("/1")
    require(schema == f"v4.{kind}/1" and kind in FIELDS, "unknown schema")
    keys(value, "schema " + FIELDS[kind])
    for field, item in value.items():
        if field.endswith("_digest") or field in ("member_sha256", "release_id"):
            hash_value(item, field == "calibration_digest")
    if kind == "input":
        for field in "publisher product source_release role member format".split():
            text(value[field])
        require(not value["member"].startswith("/") and "\\" not in value["member"] and
                all(p not in ("", ".", "..") for p in value["member"].split("/")), "relative member")
        for field in ("encoding", "layer", "crs"):
            if value[field] is not None:
                text(value[field])
        number(value["bytes"]); number(value["records"])
        keys(value["coverage"], "start end source_epoch")
        for field in ("start", "end"):
            if value["coverage"][field] is not None:
                day(value["coverage"][field])
        start, end = value["coverage"]["start"], value["coverage"]["end"]
        require(not start or not end or start <= end, "coverage interval")
        if value["coverage"]["source_epoch"] is not None:
            text(value["coverage"]["source_epoch"])
    elif kind == "lock":
        require(value["profile"] in ("fixture", "gb_open", "v3_control"), "profile")
        day(value["as_of"])
        for item in value["inputs"]:
            keys(item, "role input_id grant_digest")
            text(item["role"]); hash_value(item["input_id"]); hash_value(item["grant_digest"])
        ordered(value["inputs"], lambda x: x["role"].encode())
    elif kind in ("node", "transform"):
        require(value["stage"] in "P I D U N O E S R L".split(), "stage")
        if kind == "transform":
            text(value["implementation"])
            for item in value["code"]:
                keys(item, "module sha256"); text(item["module"]); hash_value(item["sha256"])
                require(not item["module"].startswith("/") and ".." not in item["module"].split("/"), "module path")
            ordered(value["code"], lambda x: x["module"].encode())
            for item in value["semantic_dependencies"]:
                keys(item, "name version sha256")
                text(item["name"]); text(item["version"]); hash_value(item["sha256"])
            ordered(value["semantic_dependencies"], lambda x: x["name"].encode())
        else:
            require(value["calibration_digest"] is None or value["stage"] == "R", "calibration stage")
            for item in value["dependencies"]:
                keys(item, "role kind key"); text(item["role"]); hash_value(item["key"])
                require(item["kind"] in ("input", "node"), "dependency kind")
            ordered(value["dependencies"], lambda x: x["role"].encode())
    elif kind == "candidate":
        require(isinstance(value["postcode_norm"], str) and GRAMMAR.fullmatch(value["postcode_norm"]) is not None, "compact postcode")
        require(value["evidence_class"] in ("property", "site"), "evidence class")
        text(value["name_key"])
        for item in value["usrns"]:
            require(isinstance(item, str) and re.fullmatch(r"[1-9][0-9]*", item) is not None, "decimal identifier")
            number(int(item), 1)
        ordered(value["usrns"], int)
    elif kind == "release":
        for item in value["roots"]:
            keys(item, "role node_key"); hash_value(item["node_key"])
        ordered(value["roots"], lambda x: x["role"].encode())
        require({x["role"] for x in value["roots"]} == set("D U N O E S R L".split()), "root roster")
        for item in value["outputs"]:
            keys(item, "role schema_digest semantic_sha256 row_count")
            hash_value(item["schema_digest"]); hash_value(item["semantic_sha256"]); number(item["row_count"])
        ordered(value["outputs"], lambda x: x["role"].encode())
        require({x["role"] for x in value["outputs"]} == {"capabilities", "directory", "lineage", "notices", "street"}, "output roster")
    elif kind == "calibration":
        require(value["decision"] in ("approved", "rejected"), "calibration decision")
        day(value["valid_from"]); day(value["valid_until"])
        require(value["valid_from"] <= value["valid_until"], "calibration interval")
        text(value["evaluator_key_id"])
    elif kind == "verification":
        require(value["outcome"] in ("eligible", "ineligible"), "verification outcome")
        text(value["target"]); text(value["verifier_key_id"])
        for item in value["reason_codes"]:
            text(item)
        ordered(value["reason_codes"], lambda x: x.encode())
    return value


def relation_stream(schema, rows):
    keys(schema, "schema name fields order_by")
    require(schema["schema"] == "v4.relation-schema/1", "relation schema")
    # This fixture helper deliberately covers ascending, non-null key fields only.
    fields = schema["fields"]
    for field in fields:
        keys(field, "name type nullable")
        require(type(field["nullable"]) is bool, "nullable boolean")
    names = [f["name"] for f in fields]
    require(len(set(names)) == len(names), "unique fields")
    require(bool(schema["order_by"]), "key required")
    for order in schema["order_by"]:
        keys(order, "field direction nulls")
        require(order["direction"] == "asc" and order["nulls"] == "last", "unsupported fixture order")
        require(order["field"] in names, "known ordering field")
        require(not fields[names.index(order["field"])]["nullable"], "non-null fixture key")
    require(len({o["field"] for o in schema["order_by"]}) == len(schema["order_by"]), "unique ordering fields")
    indexes = [next(i for i, f in enumerate(fields) if f["name"] == o["field"]) for o in schema["order_by"]]
    for row in rows:
        require(len(row) == len(fields), "row width")
        for field, item in zip(fields, row):
            if item is None:
                require(field["nullable"], "nullability")
            elif field["type"] == "int64":
                require(type(item) is int and -(2**63) <= item <= 2**63-1, "int64 range")
            elif field["type"] == "text":
                require(isinstance(item, str), "text type")
            elif field["type"].startswith("decimal:"):
                scale = int(field["type"].split(":")[1])
                require(isinstance(item, str) and re.fullmatch(r"-?(?:0|[1-9][0-9]*)\.[0-9]{" + str(scale) + "}", item) is not None, "fixed decimal")
                require(not (item.startswith("-") and Decimal(item) == 0), "signed zero")
            else:
                raise ValueError("fixture helper unsupported field type")
    def rowkey(row):
        return tuple(nfc(row[i]).encode() if isinstance(row[i], str) else row[i] for i in indexes)
    rows = sorted(rows, key=rowkey)
    require(len({rowkey(row) for row in rows}) == len(rows), "duplicate row key")
    return digest(schema).encode() + b"\n" + b"".join(canonical(row) + b"\n" for row in rows)


def decimal_string(raw, scale):
    value = Decimal(raw).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_EVEN)
    if value == 0:
        value = abs(value)
    return format(value, f".{scale}f")


def shares(scores):
    require(bool(scores) and all(type(n) is int and n > 0 for n in scores), "positive scores")
    total = sum(scores)
    parts = [divmod(10000*n, total) for n in scores]
    units = [q for q, _ in parts]
    for i in sorted(range(len(scores)), key=lambda i: (-parts[i][1], i))[:10000-sum(units)]:
        units[i] += 1
    return [f"{n//10000}.{n%10000:04d}" for n in units]


def resolve(case):
    """Decision-table oracle only; no DB, policy fetch, real source or HTTP."""
    result = {"schema": "v4.resolution/1", "result": "unavailable", "postcode": None,
              "directory_status": None, "territory": None, "street_state": None,
              "decision": "manual", "streets": [], "reason_codes": [], "dataset_version": None}
    raw = case["input"]
    if "input_codepoints" in case:
        raw = "".join(chr(c) for c in case["input_codepoints"])
    valid = isinstance(raw, str) and re.fullmatch(r"[A-Za-z0-9 ]+", raw, re.ASCII) and len(raw.encode("ascii")) <= 32
    compact = raw.replace(" ", "").upper() if valid else ""
    valid = bool(valid and GRAMMAR.fullmatch(compact))
    probes = 0
    if not valid:
        result.update(result="invalid_format", reason_codes=["invalid_format"])
    elif compact.startswith("BT"):
        result.update(result="unsupported", reason_codes=["unsupported_territory"])
    elif not case["available"]:
        result.update(reason_codes=["lookup_unavailable"])
    elif case["directory"] in ("denied", "disabled"):
        result.update(result="unsupported", reason_codes=["unsupported_territory"])
    elif case["completeness"] == "unavailable":
        result.update(reason_codes=["lookup_unavailable"])
    else:
        probes += 1
        row = case["row"]
        result["dataset_version"] = case["dataset_version"]
        if row is not None:
            result.update(row)
            result["result"] = "available"
        elif case["completeness"] == "complete" and case["absence_claims"]:
            result.update(result="unknown", reason_codes=["not_in_release"])
        else:
            result.update(result="incomplete", reason_codes=["incomplete_coverage"])
    return result, probes


def reject(operation, label):
    try:
        operation()
    except (ValueError, TypeError, KeyError):
        return
    raise AssertionError("expected rejection: " + label)


def check_links():
    count = 0
    pages = [HERE.parent / "README.md", *HERE.glob("*.md"), *HERE.parent.joinpath("decisions").glob("*.md")]
    for page in pages:
        for target in re.findall(r"\[[^\]]*\]\(([^)]+)\)", page.read_text()):
            if "://" in target or target.startswith("#"):
                continue
            path = target.split("#", 1)[0]
            require(not path.startswith("/"), "absolute doc link")
            destination = page.parent / path
            require(destination.exists(), f"broken link: {page.name}: {target}")
            if "#" in target:
                anchor = target.split("#", 1)[1]
                headings = re.findall(r"^#+\s+(.*)", destination.read_text(), re.M)
                slugs = [re.sub(r"[^\w\- ]", "", h.lower().strip().replace("`", "")).replace(" ", "-") for h in headings]
                require(anchor in slugs, f"broken anchor: {page.name}: {target}")
            count += 1
    return count


def main():
    require(unicodedata.unidata_version == UNICODE_VERSION,
            f"requires Unicode {UNICODE_VERSION}; found {unicodedata.unidata_version}")
    data = parse((HERE / "golden-v1.json").read_text())
    accepted = {}
    for vector in data["envelopes"]:
        value = envelope(vector["value"])
        require(canonical(value).decode() == vector["canonical_utf8"], vector["id"] + " bytes")
        require(digest(value) == vector["sha256"], vector["id"] + " digest")
        accepted[vector["id"]] = value
    for vector in data["json"]:
        require(canonical(vector["value"]).decode() == vector["canonical_utf8"], vector["id"])
        require(digest(vector["value"]) == vector["sha256"], vector["id"])
    for vector in data["invalid_json"]:
        reject(lambda v=vector: parse(v["raw"]), vector["id"])
    for vector in data["invalid_envelopes"]:
        reject(lambda v=vector: envelope(v["value"]), vector["id"])
    for vector in data["relations"]:
        stream = relation_stream(vector["schema"], vector["rows"])
        require(stream.decode() == vector["stream_utf8"], vector["id"])
        require(hashlib.sha256(stream).hexdigest() == vector["sha256"], vector["id"])
    for vector in data["invalid_relations"]:
        reject(lambda v=vector: relation_stream(v["schema"], v["rows"]), vector["id"])
    for vector in data["decimals"]:
        require(decimal_string(vector["input"], vector["scale"]) == vector["expected"], "decimal")
    for vector in data["shares"]:
        require(shares(vector["scores"]) == vector["expected"], vector["id"])
        require(sum(vector["scores"]) == vector["named_total"], "named denominator")
        require(vector["property_total"] >= vector["named_total"], "property denominator")
    for vector in data["spatial"]:
        require((Decimal(vector["distance"]) <= Decimal("150.000")) == vector["included"], "spatial inclusion")
        require(decimal_string(vector["distance"], 3) == vector["emitted_if_included"], "spatial rounding")
    # Static identities must change even when every output row/digest is unchanged.
    a, b = accepted["release_base"], accepted["release_rule_revision"]
    require(a["outputs"] == b["outputs"] and digest(a) != digest(b), "rule-only release revision")
    require(a["roots"] != b["roots"], "root revision")
    c = accepted["release_certificate_revision"]
    require(a["outputs"] == c["outputs"] and digest(a) != digest(c), "certificate revision")
    for wrapper in data["execution_wrappers"]:
        require(digest(envelope(wrapper["semantic"])) == data["execution_identity"], "runtime invariance")
    require(data["collision"]["left"][:24] == data["collision"]["right"][:24] and
            data["collision"]["left"] != data["collision"]["right"], "collision injection")
    # These values exercise the collision predicate only, not a registry or real SHA collision.
    acceptance = parse((HERE / "acceptance-v1.json").read_text())
    responses = {}
    for case in acceptance["resolver"]:
        actual, probes = resolve(case)
        require(actual == case["expected"], case["id"] + " resolution")
        require(probes == case["expected_membership_queries"], case["id"] + " query count")
        responses[case["id"]] = canonical(actual)
    require(responses["bt_present"] == responses["bt_absent"] == responses["bt_unavailable"], "BT leak")
    case_ids = set()
    for case in acceptance["pipeline_gates"]:
        keys(case, "id milestone stage command setup code exit active_change retention redaction")
        require(case["id"] not in case_ids and case["exit"] in (2, 3, 4, 6), "gate case")
        require(case["active_change"] is False and bool(case["setup"]) and bool(case["redaction"]), "isolated failure gate")
        case_ids.add(case["id"])
    for case in acceptance["matching"]:
        require(shares(case["scores"]) == case["shares"], case["id"] + " shares")
        require(case["property_total"] - sum(case["scores"]) == case["unresolved"], case["id"] + " counts")
        expected_state = "ambiguous" if len(case["scores"]) > 1 or case["material"] else "suggested"
        require(case["state"] == expected_state and case["decision"] == "offer", case["id"] + " state")
    special = parse((HERE / "special-cases-v1.json").read_text())
    require(not special["postal_rules"], "unapproved factual exception")
    for rule in special["syntax_rules"]:
        source = HERE.parents[3] / rule["evidence"]["reference"]
        require(hashlib.sha256(source.read_bytes()).hexdigest() == rule["evidence"]["sha256"], "syntax provenance")
    manifest = parse(HERE.parent.joinpath("source-manifest.json").read_text())
    for entry in manifest["documents"]:
        raw = (HERE.parent / entry["path"]).read_bytes()
        require(len(raw) == entry["bytes"] and hashlib.sha256(raw).hexdigest() == entry["sha256"], "original handover changed")
    links = check_links()
    print(f"PASS: {len(data['envelopes'])} envelope hashes, {len(data['json'])} JSON hashes, "
          f"{len(data['invalid_json']) + len(data['invalid_envelopes'])} rejection vectors, "
          f"{len(data['relations'])} relation streams, {len(data['invalid_relations'])} relation rejections, {len(data['decimals'])} decimals, "
          f"{len(data['shares'])} share cases, {len(data['spatial'])} spatial boundaries, "
          f"{len(acceptance['resolver'])} resolver cases, {len(case_ids)} gate specifications, "
          f"{len(acceptance['matching'])} matching cases, {links} local links, "
          f"{len(manifest['documents'])} preserved source files. No CLI/database tests run.")


if __name__ == "__main__":
    main()
