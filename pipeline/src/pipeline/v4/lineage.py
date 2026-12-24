"""Closed provenance identities; graph/permission closure is verified by M2."""

from functools import cache
from types import MappingProxyType

from . import canonical as c
from .errors import require
from .relations import relation_bundle


@cache
def _lineage_contract():
    """Prepare immutable validation data once for this installed bundle/process."""
    bundle = relation_bundle()
    names = tuple(field["name"] for field in bundle["relations"]["lineage"]["fields"]
                  if field["name"] != "record_id")
    enums = MappingProxyType({name: frozenset(bundle["enums"][name]) for name in
                             ("lineage_kind", "subject_kind", "internal_reason",
                              "influence_purpose", "influence_decision")})
    return names, enums


def _digests(values, *, nonempty=False):
    require(isinstance(values, list) and (bool(values) or not nonempty))
    for value in values:
        c.digest(value)
    c.ordered(values, lambda value: value)


def _source(input_id, source_record):
    c.digest(input_id, nullable=True)
    c.text(source_record, nullable=True)
    require((input_id is None) == (source_record is None),
            detail="Source input and stable source coordinate must be paired.")


def evidence_id(claim):
    """Hash an evidence claim including its role-labelled parent references."""
    claim = c.normalized(claim)
    c.fields(claim, "schema input_id source_record method grant_digests parents facts")
    require(claim["schema"] == "v4.evidence/1")
    _source(claim["input_id"], claim["source_record"])
    c.text(claim["method"])
    _digests(claim["grant_digests"], nonempty=True)
    require(isinstance(claim["parents"], list) and isinstance(claim["facts"], dict))
    for parent in claim["parents"]:
        c.fields(parent, "role parent_evidence_id")
        c.text(parent["role"]); c.digest(parent["parent_evidence_id"])
    c.ordered(claim["parents"], lambda parent: (parent["role"].encode(), parent["parent_evidence_id"]))
    require((claim["input_id"] is None and bool(claim["parents"])) or
            (claim["input_id"] is not None and not claim["parents"] and len(claim["grant_digests"]) == 1),
            detail="Source evidence has one grant and no parents; derived evidence has parents.")
    return c.canonical_digest(claim)


def validate_subject(subject_kind, subject_id):
    """Apply the canonical subject contract to flattened and intermediate claims."""
    require(subject_kind in _lineage_contract()[1]["subject_kind"])
    if subject_kind == "postcode":
        from .identity import POSTCODE
        require(isinstance(subject_id, str) and POSTCODE.fullmatch(subject_id) is not None)
    else:
        c.digest(subject_id)


def lineage_record_id(record):
    """Hash the exact flattened row except its own record_id; no implicit fields."""
    record = c.normalized(record)
    names, enums = _lineage_contract()
    c.fields(record, " ".join(names))
    c.text(record["kind"]); c.text(record["subject_kind"])
    require(record["kind"] in enums["lineage_kind"] and record["subject_kind"] in enums["subject_kind"])
    validate_subject(record["subject_kind"], record["subject_id"])
    _digests(record["parent_ids"])
    _digests(record["grant_digests"])
    _source(record["input_id"], record["source_record"])
    require(isinstance(record["facts"], dict) and isinstance(record["reason_codes"], list))
    for reason in record["reason_codes"]:
        c.text(reason)
        require(reason in enums["internal_reason"])
    c.ordered(record["reason_codes"], lambda value: value.encode())
    for field in ("parent_role", "purpose", "method", "decision"):
        c.text(record[field], nullable=True)
    if record["kind"] == "evidence":
        require(record["subject_kind"] == "evidence" and record["method"] is not None and
                record["parent_role"] is None and record["purpose"] is None and record["decision"] is None and
                not record["reason_codes"] and bool(record["grant_digests"]))
        require((record["input_id"] is not None and not record["parent_ids"] and len(record["grant_digests"]) == 1) or
                (record["input_id"] is None and bool(record["parent_ids"])))
    else:
        require(record["input_id"] is None and record["method"] is None and
                not record["facts"] and len(record["parent_ids"]) == 1 and not record["grant_digests"])
        if record["kind"] == "parent":
            require(record["subject_kind"] == "evidence" and record["parent_role"] is not None and
                    record["purpose"] is None and record["decision"] is None and not record["reason_codes"])
        else:
            require(record["parent_role"] is None and record["purpose"] in enums["influence_purpose"] and
                    record["decision"] in enums["influence_decision"])
    return c.canonical_digest({"schema": "v4.lineage-record/1", **record})
