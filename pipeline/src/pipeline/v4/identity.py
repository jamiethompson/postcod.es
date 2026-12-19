"""Closed C0 identity envelopes, independent of the documentation oracle."""
from __future__ import annotations

from decimal import Decimal
from functools import cmp_to_key
import re

from . import canonical as c
from .errors import require

STAGES = tuple("P I D U N O E S R L".split())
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
POSTCODE = re.compile(r"(?:GIR0AA|(?:[A-PR-UWYZ][0-9][0-9A-HJKPSTUW]?|[A-PR-UWYZ][A-HK-Y][0-9][0-9ABEHMNPRVWXY]?)[0-9][ABD-HJLNP-UW-Z]{2})\Z", re.ASCII)


def text_set(items):
    require(isinstance(items, list))
    for item in items:
        c.text(item)
    c.ordered(items, lambda value: value.encode("utf-8"))


def validate_envelope(value):
    value = c.normalized(value)
    require(isinstance(value, dict))
    schema = value.get("schema")
    kind = next((kind for kind in FIELDS if schema == f"v4.{kind}/1"), None)
    require(kind is not None, detail="Unknown identity-envelope schema.")
    c.fields(value, "schema " + FIELDS[kind])
    for field, item in value.items():
        if field.endswith("_digest") or field in ("member_sha256", "release_id"):
            c.digest(item, nullable=field == "calibration_digest")
    if kind == "input":
        for field in "publisher product source_release role format".split():
            c.text(value[field])
        c.relative_member(value["member"])
        for field in ("encoding", "layer", "crs"):
            c.text(value[field], nullable=True)
        c.int64(value["bytes"]); c.int64(value["records"])
        c.fields(value["coverage"], "start end source_epoch")
        for field in ("start", "end"):
            if value["coverage"][field] is not None:
                c.day(value["coverage"][field])
        c.text(value["coverage"]["source_epoch"], nullable=True)
        start, end = value["coverage"]["start"], value["coverage"]["end"]
        require(not start or not end or start <= end)
    elif kind == "lock":
        require(value["profile"] in ("fixture", "gb_open", "v3_control"))
        c.day(value["as_of"])
        require(isinstance(value["inputs"], list))
        for item in value["inputs"]:
            c.fields(item, "role input_id grant_digest")
            c.text(item["role"]); c.digest(item["input_id"]); c.digest(item["grant_digest"])
        c.ordered(value["inputs"], lambda item: item["role"].encode())
    elif kind in ("transform", "node"):
        require(value["stage"] in STAGES)
        if kind == "transform":
            c.text(value["implementation"])
            require(isinstance(value["code"], list) and bool(value["code"]))
            for item in value["code"]:
                c.fields(item, "module sha256")
                c.relative_member(item["module"]); c.digest(item["sha256"])
            c.ordered(value["code"], lambda item: item["module"].encode())
            require(isinstance(value["semantic_dependencies"], list))
            for item in value["semantic_dependencies"]:
                c.fields(item, "name version sha256")
                c.text(item["name"]); c.text(item["version"]); c.digest(item["sha256"])
            c.ordered(value["semantic_dependencies"], lambda item: item["name"].encode())
            unicode = [item for item in value["semantic_dependencies"] if item["name"] == "unicode-data"]
            require(len(unicode) == 1 and unicode[0]["version"] == c.UNICODE_VERSION,
                    detail="Transforms must pin the Unicode 17 implementation/data dependency.")
        else:
            require(value["calibration_digest"] is None or value["stage"] == "R")
            require(isinstance(value["dependencies"], list))
            for item in value["dependencies"]:
                c.fields(item, "role kind key")
                c.text(item["role"]); c.digest(item["key"])
                require(item["kind"] in ("input", "node"))
            c.ordered(value["dependencies"], lambda item: item["role"].encode())
    elif kind == "candidate":
        require(isinstance(value["postcode_norm"], str) and POSTCODE.fullmatch(value["postcode_norm"]) is not None)
        require(value["evidence_class"] in ("property", "site"))
        c.text(value["name_key"])
        require(isinstance(value["usrns"], list))
        for item in value["usrns"]:
            require(isinstance(item, str) and re.fullmatch(r"[1-9][0-9]*", item, re.ASCII) is not None)
            c.int64(int(item), minimum=1)
        c.ordered(value["usrns"], int)
    elif kind == "release":
        for array, names, digest_fields in (("roots", "role node_key", ("node_key",)),
                                             ("outputs", "role schema_digest semantic_sha256 row_count", ("schema_digest", "semantic_sha256"))):
            require(isinstance(value[array], list))
            for item in value[array]:
                c.fields(item, names); c.text(item["role"])
                for field in digest_fields:
                    c.digest(item[field])
                if array == "outputs":
                    c.int64(item["row_count"])
            c.ordered(value[array], lambda item: item["role"].encode())
        require({item["role"] for item in value["roots"]} == set("D U N O E S R L".split()))
        require({item["role"] for item in value["outputs"]} == {"capabilities", "directory", "lineage", "notices", "street"})
    elif kind == "calibration":
        require(value["decision"] in ("approved", "rejected"))
        c.day(value["valid_from"]); c.day(value["valid_until"])
        require(value["valid_from"] <= value["valid_until"])
        c.text(value["evaluator_key_id"])
    else:
        require(value["outcome"] in ("eligible", "ineligible"))
        c.text(value["target"]); c.text(value["verifier_key_id"])
        text_set(value["reason_codes"])
    return value


def identity_digest(envelope):
    return c.canonical_digest(validate_envelope(envelope))


def _relation_schema(schema):
    schema = c.normalized(schema)
    c.fields(schema, "schema name fields order_by")
    require(schema["schema"] == "v4.relation-schema/1")
    c.text(schema["name"])
    require(isinstance(schema["fields"], list) and bool(schema["fields"]))
    names = []
    for field in schema["fields"]:
        c.fields(field, "name type nullable"); c.text(field["name"])
        require(field["name"] not in names and type(field["nullable"]) is bool)
        require(field["type"] in ("text", "int64", "boolean", "json") or
                isinstance(field["type"], str) and re.fullmatch(r"decimal:(?:[0-9]|1[0-8])", field["type"]))
        names.append(field["name"])
    require(isinstance(schema["order_by"], list) and bool(schema["order_by"]))
    seen = set()
    for order in schema["order_by"]:
        c.fields(order, "field direction nulls")
        require(order["field"] in names and order["field"] not in seen and order["direction"] in ("asc", "desc") and order["nulls"] in ("first", "last"))
        seen.add(order["field"])
    return schema


def _relation_row(schema, raw):
    require(isinstance(raw, list) and len(raw) == len(schema["fields"]))
    row = c.normalized(raw)
    for field, value in zip(schema["fields"], row):
        if value is None:
            require(field["nullable"])
        elif field["type"] == "text":
            require(isinstance(value, str))
        elif field["type"] == "int64":
            require(type(value) is int and -(2**63) <= value <= 2**63 - 1)
        elif field["type"] == "boolean":
            require(type(value) is bool)
        elif field["type"].startswith("decimal:"):
            scale = int(field["type"].split(":")[1])
            require(isinstance(value, str) and re.fullmatch(r"-?(?:0|[1-9][0-9]*)\." + r"[0-9]{" + str(scale) + "}", value, re.ASCII) is not None)
            require(not (value.startswith("-") and Decimal(value) == 0))
    return row


def _relation_comparator(schema):
    names = [field["name"] for field in schema["fields"]]
    def compare(left, right):
        for order in schema["order_by"]:
            index = names.index(order["field"])
            a, b = left[index], right[index]
            if a is None or b is None:
                result = 0 if a is b else (-1 if a is None else 1) * (1 if order["nulls"] == "first" else -1)
            else:
                field_type = schema["fields"][index]["type"]
                if field_type == "text":
                    a, b = a.encode(), b.encode()
                elif field_type.startswith("decimal:"):
                    a, b = Decimal(a), Decimal(b)
                elif field_type == "json":
                    a, b = c.canonical_bytes(a), c.canonical_bytes(b)
                result = ((a > b) - (a < b)) * (1 if order["direction"] == "asc" else -1)
            if result:
                return result
        return 0
    return compare


def relation_bytes(schema, rows):
    """Canonical logical stream, sorting arbitrary input by its normalized keys."""
    schema = _relation_schema(schema)
    typed_rows = [_relation_row(schema, raw) for raw in rows]
    compare = _relation_comparator(schema)
    typed_rows.sort(key=cmp_to_key(compare))
    require(all(compare(a, b) != 0 for a, b in zip(typed_rows, typed_rows[1:])), detail="Duplicate logical relation key.")
    return c.canonical_digest(schema).encode() + b"\n" + b"".join(c.canonical_bytes(row) + b"\n" for row in typed_rows)


def ordered_relation_chunks(schema, rows):
    """Yield the same canonical stream from strictly ordered rows, one at a time.

    Order is checked after NFC normalization. Consumers must exhaust this iterator
    successfully before admitting a receipt; a later invalid row can still fail.
    """
    schema = _relation_schema(schema)
    compare = _relation_comparator(schema)
    previous = None
    yield c.canonical_digest(schema).encode() + b"\n"
    for raw in rows:
        row = _relation_row(schema, raw)
        if previous is not None:
            order = compare(previous, row)
            require(order != 0, detail="Duplicate logical relation key.")
            require(order < 0, detail="Logical relation rows are out of canonical order.")
        yield c.canonical_bytes(row) + b"\n"
        previous = row
