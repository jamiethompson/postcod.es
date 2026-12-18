"""Explicit fixture coverage; synthetic closure never establishes national absence."""
from functools import cache
import hashlib
from importlib.resources import files

from . import canonical as c
from .errors import require
from .relations import relation_bundle

RULE_FILES = ("identity-v1.md", "matching-v1.md", "resolution-v1.md", "territories-v1.md", "special-cases-v1.json")
DOMAIN_TERRITORIES = {"BT": ["NIR"], "GY": ["GG"], "IM": ["IM"], "JE": ["JE"],
                      "SPECIAL": [], "STANDARD": ["ENG", "SCT", "WLS"]}


@cache
def rule_digest(name):
    require(name in RULE_FILES)
    return hashlib.sha256(files("pipeline.v4").joinpath("contracts/" + name).read_bytes()).hexdigest()


@cache
def contract_digest():
    return c.canonical_digest({"schema": "v4.implemented-contract/1", "relations": relation_bundle(),
                               "rules": {name: rule_digest(name) for name in RULE_FILES}})


def fixture_capabilities(lock, *, coverage_evidence_digest):
    """Caller supplies the digest of reconciled evidence, not a file count."""
    require(lock["profile"] == "fixture" and lock["scope"]["kind"] == "fixture")
    c.digest(coverage_evidence_digest)
    complete = lock["scope"]["complete"] is True
    domains = []
    for domain, territories in sorted(DOMAIN_TERRITORIES.items()):
        denied = domain == "BT"
        status_only = domain != "STANDARD"
        domains.append({"domain": domain, "territories": territories,
                        "directory": "denied" if denied else "supported",
                        "directory_completeness": "unavailable" if denied else "complete" if complete else "incomplete",
                        "absence_claims": False,
                        "street_mode": "disabled" if denied else "status_only" if status_only else "property",
                        "evidence_completeness": "unavailable" if denied or status_only else "complete" if complete else "incomplete",
                        "coverage_evidence_digest": None if denied else coverage_evidence_digest,
                        "reason_codes": ["unsupported_territory"] if denied else ["status_only"] if status_only else [] if complete else ["incomplete_coverage"]})
    return {"schema": "v4.capabilities/1", "contract_digest": contract_digest(),
            "policy_digest": c.canonical_digest(lock["policy"]), "routing_digest": rule_digest("territories-v1.md"),
            "profile": "fixture", "as_of": lock["as_of"],
            "scope": {"kind": "fixture", "selection_digest": c.canonical_digest(lock["scope"]),
                      "closure_digest": coverage_evidence_digest if complete else None},
            "domains": domains, "prefill": {"enabled": False, "calibration_digest": None},
            "production_scope_eligible": False}
