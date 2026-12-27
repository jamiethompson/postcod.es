"""Pure consumer decisions over one caller-owned, authorised read snapshot."""
from copy import deepcopy
from decimal import Decimal
from functools import cache
import re

from . import canonical as c
from .capabilities import DOMAIN_TERRITORIES, contract_digest, rule_digest
from .errors import V4Error, require
from .identity import POSTCODE, text_set
from .relations import relation_bundle

STATE_FIELDS = "schema environment generation availability active_release_id dataset_version capability_digest verification_receipt_id effective_policy_digest health eligibility reason_codes revocation_receipt_id"
CAPABILITY_FIELDS = "schema contract_digest policy_digest routing_digest profile as_of scope domains prefill production_scope_eligible"
DOMAIN_FIELDS = "domain territories directory directory_completeness absence_claims street_mode evidence_completeness coverage_evidence_digest reason_codes"
ROW_FIELDS = "postcode directory_status territory street_state decision streets reason_codes"


@cache
def consumer_enums():
    """Installed contract constants only; release and policy facts stay uncached."""
    enums = relation_bundle()["enums"]
    return frozenset(enums["public_reason"]), frozenset(enums["street_state"])


def normalize_postcode(value):
    if not isinstance(value, str) or not value.isascii() or len(value) > 32 or re.fullmatch(r"[A-Za-z0-9 ]+", value) is None:
        return None
    compact = value.replace(" ", "").upper()
    return compact if POSTCODE.fullmatch(compact) else None


def postcode_domain(postcode_norm):
    if postcode_norm == "GIR0AA":
        return "SPECIAL"
    area = re.match(r"[A-Z]+", postcode_norm)[0]
    return area if area in ("BT", "GY", "IM", "JE") else "STANDARD"


def negative_result(result, reason, version=None):
    return {"schema": "v4.resolution/1", "result": result, "postcode": None, "directory_status": None,
            "territory": None, "street_state": None, "decision": "manual", "streets": [],
            "reason_codes": [reason], "dataset_version": version}


def validate_metadata(metadata):
    """Reject stale labels and incomplete capability records before membership."""
    c.fields(metadata, "state capabilities policy_validated")
    require(metadata["policy_validated"] is True)
    state, capability = metadata["state"], metadata["capabilities"]
    c.fields(state, STATE_FIELDS)
    require(state["schema"] == "v4.active-state/1" and state["environment"] in ("lab", "production"))
    c.int64(state["generation"])
    require(state["availability"] == "available" and state["health"] == "healthy" and state["eligibility"] == "eligible")
    for field in ("active_release_id", "capability_digest", "verification_receipt_id", "effective_policy_digest"):
        c.digest(state[field])
    c.digest(state["revocation_receipt_id"], nullable=True)
    require(state["dataset_version"] == "v4_" + state["active_release_id"][:24])
    text_set(state["reason_codes"])
    c.fields(capability, CAPABILITY_FIELDS)
    require(capability["schema"] == "v4.capabilities/1" and capability["contract_digest"] == contract_digest())
    require(capability["routing_digest"] == rule_digest("territories-v1.md"))
    require(c.canonical_digest(capability) == state["capability_digest"])
    c.digest(capability["policy_digest"])
    require(capability["profile"] in ("fixture", "gb_open", "v3_control"))
    c.day(capability["as_of"])
    scope = capability["scope"]
    c.fields(scope, "kind selection_digest closure_digest")
    require(scope["kind"] in ("fixture", "region", "national"))
    c.digest(scope["selection_digest"]); c.digest(scope["closure_digest"], nullable=True)
    c.fields(capability["prefill"], "enabled calibration_digest")
    require(capability["prefill"]["enabled"] is False and capability["prefill"]["calibration_digest"] is None)
    require(type(capability["production_scope_eligible"]) is bool)
    if capability["profile"] != "gb_open" or scope["kind"] != "national":
        require(capability["production_scope_eligible"] is False)
    require((capability["profile"] == "fixture") == (scope["kind"] == "fixture"))
    if state["environment"] == "production":
        require(capability["profile"] == "gb_open" and scope["kind"] == "national"
                and capability["production_scope_eligible"] is True)
    require(isinstance(capability["domains"], list))
    c.ordered(capability["domains"], lambda row: row["domain"])
    require({row["domain"] for row in capability["domains"]} == set(DOMAIN_TERRITORIES))
    for domain in capability["domains"]:
        c.fields(domain, DOMAIN_FIELDS)
        text_set(domain["territories"]); text_set(domain["reason_codes"])
        require(set(domain["reason_codes"]) <= consumer_enums()[0])
        domain_name = domain["domain"]
        territories = set(domain["territories"])
        routed_territories = set(DOMAIN_TERRITORIES[domain_name])
        require(territories <= routed_territories)
        require(domain["directory"] in ("supported", "disabled", "denied"))
        require(domain["directory_completeness"] in ("complete", "incomplete", "unavailable"))
        require(domain["evidence_completeness"] in ("complete", "incomplete", "unavailable"))
        require(domain["street_mode"] in ("property", "status_only", "disabled"))
        require(type(domain["absence_claims"]) is bool)
        c.digest(domain["coverage_evidence_digest"], nullable=True)
        if domain["directory"] != "supported":
            require(domain["directory_completeness"] == "unavailable" and domain["evidence_completeness"] == "unavailable"
                    and domain["absence_claims"] is False)
        if domain["directory_completeness"] == "complete":
            # Islands each have one routed territory. A complete scoped
            # STANDARD directory can cover only part of GB outside national scope.
            if scope["kind"] == "national" or domain_name in ("GY", "IM", "JE"):
                require(territories == routed_territories)
        if domain["directory_completeness"] == "complete" or domain["evidence_completeness"] == "complete":
            require(domain["coverage_evidence_digest"] is not None)
        if domain["absence_claims"]:
            require(scope["kind"] == "national" and domain["directory"] == "supported"
                    and domain["directory_completeness"] == "complete" and domain["coverage_evidence_digest"] is not None)
        if domain_name in ("GY", "IM", "JE", "SPECIAL") and domain["directory"] == "supported":
            require(domain["street_mode"] == "status_only" and domain["evidence_completeness"] == "unavailable")
        if domain_name == "BT":
            require(domain["directory"] == "denied" and domain["street_mode"] == "disabled")
    domains = {row["domain"]: row for row in capability["domains"]}
    if capability["production_scope_eligible"]:
        standard = domains["STANDARD"]
        require(scope["closure_digest"] is not None
                and standard["directory"] == "supported"
                and set(standard["territories"]) == set(DOMAIN_TERRITORIES["STANDARD"])
                and standard["street_mode"] == "property"
                and standard["evidence_completeness"] == "complete")
        require(all(domain["directory_completeness"] == "complete"
                    for domain in domains.values() if domain["directory"] == "supported"))
    return state, domains


def validate_row(row, postcode_norm, domain):
    c.fields(row, ROW_FIELDS)
    require(row["postcode"] == postcode_norm[:-3] + " " + postcode_norm[-3:])
    require(row["directory_status"] in ("active", "terminated"))
    expected = {"SPECIAL"} if domain["domain"] == "SPECIAL" else set(domain["territories"])
    require(row["territory"] in expected)
    public_reasons, street_states = consumer_enums()
    require(row["street_state"] in street_states and row["decision"] in ("manual", "offer", "prefill"))
    text_set(row["reason_codes"])
    require(set(row["reason_codes"]) <= public_reasons)
    require(isinstance(row["streets"], list) and row["decision"] != "prefill")
    shares = Decimal(0)
    for rank, street in enumerate(row["streets"], 1):
        c.fields(street, "rank name usrn confidence support_share")
        require(type(street["rank"]) is int and street["rank"] == rank)
        c.text(street["name"])
        require(street["usrn"] is None or isinstance(street["usrn"], str) and re.fullmatch(r"[1-9][0-9]*", street["usrn"]) is not None)
        if street["usrn"] is not None:
            c.int64(int(street["usrn"]), minimum=1)
        require(street["confidence"] in ("medium", "low"))
        require(isinstance(street["support_share"], str) and re.fullmatch(r"[01]\.[0-9]{4}", street["support_share"]) is not None)
        share = Decimal(street["support_share"])
        require(0 <= share <= 1)
        shares += share
    require(not row["streets"] or shares == 1)
    if row["directory_status"] == "terminated":
        require(not row["streets"] and row["decision"] == "manual" and row["street_state"] == "not_applicable")
    if row["street_state"] in ("unavailable", "insufficient", "not_applicable"):
        require(not row["streets"] and row["decision"] == "manual")
    else:
        require(bool(row["streets"]) and row["decision"] == "offer")
        require(row["street_state"] != "suggested" or len(row["streets"]) == 1)


def resolve_postcode(value, *, read_metadata, read_row):
    """Callbacks share a repeatable-read snapshot; this function performs no I/O."""
    postcode_norm = normalize_postcode(value)
    if postcode_norm is None:
        return negative_result("invalid_format", "invalid_format")
    domain_name = postcode_domain(postcode_norm)
    if domain_name == "BT":
        return negative_result("unsupported", "unsupported_territory")
    try:
        state, domains = validate_metadata(read_metadata())
        domain = domains[domain_name]
        if domain["directory"] != "supported":
            return negative_result("unsupported", "unsupported_territory")
        if domain["directory_completeness"] == "unavailable":
            return negative_result("unavailable", "lookup_unavailable")
        row = read_row(postcode_norm, state["active_release_id"])
        if row is None:
            if domain["directory_completeness"] == "complete" and domain["absence_claims"]:
                return negative_result("unknown", "not_in_release", state["dataset_version"])
            return negative_result("incomplete", "incomplete_coverage", state["dataset_version"])
        validate_row(row, postcode_norm, domain)
        row = deepcopy(row)
        if row["directory_status"] == "active":
            if domain["street_mode"] != "property":
                row.update(street_state="unavailable", decision="manual", streets=[],
                           reason_codes=["review_required", "status_only"] if domain_name == "SPECIAL" else ["status_only"])
            elif domain["evidence_completeness"] != "complete":
                row.update(street_state="unavailable", decision="manual", streets=[], reason_codes=["incomplete_coverage"])
        return {"schema": "v4.resolution/1", "result": "available", **row, "dataset_version": state["dataset_version"]}
    except (V4Error, KeyError, TypeError, ValueError, IndexError):
        return negative_result("unavailable", "lookup_unavailable")
