"""Explicit reviewed grant declarations; no built-in production permissions."""
from __future__ import annotations

from datetime import datetime, timezone
from urllib.parse import urlsplit

from . import canonical as c
from .errors import V4Error, require
from .identity import text_set

PRODUCTS = ("lids_10", "lids_11", "nsul", "onspd", "os_open_names", "os_open_roads", "os_open_usrn")
PURPOSES = ("acquisition", "retention", "derivation", "ranking", "evaluation", "public_lookup", "client_retention", "export")
REQUIRED_PURPOSES = ("acquisition", "retention", "derivation", "ranking", "public_lookup")
GRANT_FIELDS = "schema id revision decision fixture_only products source_releases roles fields territories environments purposes valid_from valid_until review_due reviewer evidence_id terms_uri terms_sha256 attribution"


def operation_time():
    return datetime.now(timezone.utc)


def validate_scope(scope):
    c.fields(scope, "schema kind id territories complete")
    require(scope["schema"] == "v4.scope/1" and scope["kind"] in ("fixture", "region", "national"))
    c.text(scope["id"]); text_set(scope["territories"])
    require(bool(scope["territories"]) and set(scope["territories"]) <= {"GB-ENG", "GB-SCT", "GB-WLS", "GY", "JE", "IM", "BT", "SPECIAL"})
    require(type(scope["complete"]) is bool)


def validate_policy(policy):
    c.fields(policy, "schema id revision products observations_enabled prefill_enabled notices")
    require(policy["schema"] == "v4.policy/1")
    c.text(policy["id"]); c.text(policy["revision"]); text_set(policy["products"])
    require(set(policy["products"]) <= set(PRODUCTS))
    require(policy["observations_enabled"] is False and policy["prefill_enabled"] is False,
            "unsupported_policy", "Optional observations and prefill remain disabled in M1.", "Use the foundation profile without optional influences.", 3)
    require(isinstance(policy["notices"], list))
    for notice in policy["notices"]:
        c.fields(notice, "id text"); c.text(notice["id"]); c.text(notice["text"])
    c.ordered(policy["notices"], lambda notice: notice["id"].encode())


def validate_grant(grant):
    c.fields(grant, GRANT_FIELDS)
    require(grant["schema"] == "v4.grant/1" and grant["decision"] in ("allow", "review", "qa_only", "deny", "revoked"))
    for name in ("id", "revision", "reviewer", "evidence_id", "terms_uri", "attribution"):
        c.text(grant[name])
    require(type(grant["fixture_only"]) is bool)
    for name in ("products", "source_releases", "roles", "fields", "territories", "environments"):
        text_set(grant[name]); require(bool(grant[name]))
    require(set(grant["products"]) <= set(PRODUCTS) and set(grant["environments"]) <= {"lab", "production"})
    require(set(grant["territories"]) <= {"GB-ENG", "GB-SCT", "GB-WLS", "GY", "JE", "IM", "BT", "SPECIAL"})
    c.fields(grant["purposes"], " ".join(PURPOSES))
    require(all(type(value) is bool for value in grant["purposes"].values()))
    start = c.instant(grant["valid_from"])
    if grant["valid_until"] is not None:
        require(start < c.instant(grant["valid_until"]))
    require(start < c.instant(grant["review_due"]))
    c.digest(grant["terms_sha256"])
    try:
        terms = urlsplit(grant["terms_uri"])
        require(terms.scheme in ("https", "fixture") and bool(terms.netloc) and not terms.username and not terms.password and not terms.query and not terms.fragment)
    except ValueError:
        raise V4Error("schema_mismatch", "Invalid terms reference.", "Use a credential-free reviewed terms reference.") from None


def evaluate(grant, *, profile, environment, scope, envelope, role, selected_fields, now=None):
    """One operation-clock evaluation, repeated on resolution and every plan."""
    validate_grant(grant)
    _evaluate(grant, profile=profile, environment=environment, scope=scope, envelope=envelope,
              role=role, selected_fields=selected_fields, now=now)


def evaluate_inputs(grant, inputs, *, profile, environment, scope):
    """Validate one declaration once, checking every input at its operation clock.

    This grouping lives for one call only. It retains no permission decision,
    source roster or validated declaration between authorization operations.
    """
    validate_grant(grant)
    roles = set(grant["roles"])
    for item in inputs:
        _evaluate(grant, profile=profile, environment=environment, scope=scope,
                  envelope=item["envelope"], role=item["role"],
                  selected_fields=item["acquisition"]["expected_header"], permitted_roles=roles)


def _evaluate(grant, *, profile, environment, scope, envelope, role, selected_fields, now=None, permitted_roles=None):
    now = operation_time() if now is None else now
    require(isinstance(now, datetime) and now.tzinfo is not None)
    code = {"deny": "grant_denied", "review": "grant_review_required", "qa_only": "grant_scope_mismatch", "revoked": "grant_revoked"}.get(grant["decision"])
    if code:
        raise V4Error(code, "The declared grant does not authorize this influencing input.", "Obtain a reviewed in-scope grant or remove the influence.", 3)
    _check_grant_time(grant, now)
    if environment == "production" and (grant["fixture_only"] or profile != "gb_open" or scope["kind"] != "national"):
        raise V4Error("target_scope_forbidden", "Fixture, regional and control work cannot target production.", "Use the isolated lab environment.", 3)
    matches = (environment in grant["environments"] and envelope["product"] in grant["products"] and
               envelope["source_release"] in grant["source_releases"] and role in (grant["roles"] if permitted_roles is None else permitted_roles) and
               set(selected_fields) <= set(grant["fields"]) and set(scope["territories"]) <= set(grant["territories"]) and
               all(grant["purposes"][purpose] for purpose in REQUIRED_PURPOSES))
    require(matches, "grant_scope_mismatch", "Grant release, role, field, territory, environment or purpose scope is insufficient.",
            "Review every direct and indirect purpose; do not bypass the denied dependency.", 3)
    require(profile != "fixture" or grant["fixture_only"], "grant_scope_mismatch",
            "Fixture profiles require explicitly synthetic fixture grants.", "Use a fixture-only lab grant.", 3)
    require(not grant["fixture_only"] or environment == "lab", "target_scope_forbidden",
            "Fixture grants are lab-only.", "Use the isolated lab environment.", 3)


def rights_slice(grant, role, fields, scope, purposes, *, grant_digest=None):
    """Only relevant permissions invalidate an upstream node, never lock-wide policy."""
    return {"schema": "v4.rights-slice/1", "role": role, "fields": sorted(fields, key=lambda field: field.encode()),
            "grant_digest": c.canonical_digest(grant) if grant_digest is None else grant_digest,
            "territories": scope["territories"], "decision": grant["decision"], "fixture_only": grant["fixture_only"],
            "valid_from": grant["valid_from"], "valid_until": grant["valid_until"], "review_due": grant["review_due"],
            "terms_sha256": grant["terms_sha256"], "reviewer": grant["reviewer"], "evidence_id": grant["evidence_id"],
            "purposes": {purpose: grant["purposes"][purpose] for purpose in sorted(purposes)}}


class GrantWindow:
    """The common time interval of one run's validated, read-only grants."""

    def __init__(self, grants):
        self._grants = grants
        self._start = max(c.instant(grant["valid_from"]) for grant in grants)
        self._end = min(c.instant(grant[field]) for grant in grants
                        for field in ("valid_until", "review_due") if grant[field] is not None)

    def check(self):
        now = operation_time()
        if not self._start <= now < self._end:
            # Different grants may fail together. Preserve the original first
            # refusal, including its code, at this exact clock reading.
            _check_grant_times_at(self._grants, now)


def check_grant_times(grants):
    """Standalone callers can supply mutable grants. Always read them again."""
    _check_grant_times_at(grants, operation_time())


def _check_grant_times_at(grants, now):
    for grant in grants:
        _check_grant_time(grant, now)


def _check_grant_time(grant, now):
    if now < c.instant(grant["valid_from"]):
        raise V4Error("grant_scope_mismatch", "The grant is not effective at the operation clock.", "Use an effective reviewed grant.", 3)
    if grant["valid_until"] is not None and now >= c.instant(grant["valid_until"]):
        raise V4Error("grant_expired", "The grant has expired at the operation clock.", "Obtain a current reviewed grant; semantic as-of does not extend validity.", 3)
    if now >= c.instant(grant["review_due"]):
        raise V4Error("grant_review_required", "The grant review obligation is due.", "Complete a new reviewed grant revision.", 3)
