"""Audit-only attempt and fencing contracts; no lease acquisition is implemented."""
from datetime import datetime, timezone
import uuid

from . import canonical as c
from .errors import V4Error, require


def run_uuid(value):
    c.text(value)
    try:
        require(str(uuid.UUID(value)) == value)
    except (ValueError, AttributeError):
        raise V4Error("schema_mismatch", "Invalid canonical run UUID.", "Use a canonical execution UUID.") from None


def validate_attempt(value):
    c.fields(value, "schema node_key run_id try_number")
    require(value["schema"] == "v4.attempt/1")
    c.digest(value["node_key"]); run_uuid(value["run_id"]); c.int64(value["try_number"], minimum=1)
    return value


def new_attempt(node_key, *, run_id=None, try_number=1):
    return validate_attempt({"schema": "v4.attempt/1", "node_key": node_key,
                             "run_id": str(uuid.uuid4()) if run_id is None else run_id, "try_number": try_number})


def validate_lease(value):
    c.fields(value, "schema node_key run_id try_number owner fence issued_at expires_at")
    require(value["schema"] == "v4.lease/1")
    validate_attempt({key: item for key, item in dict(value, schema="v4.attempt/1").items()
                      if key in ("schema", "node_key", "run_id", "try_number")})
    c.text(value["owner"]); c.int64(value["fence"], minimum=1)
    require(c.instant(value["issued_at"]) < c.instant(value["expires_at"]))
    return value


def validate_fence(current, claim, *, now=None):
    validate_lease(current); validate_lease(claim)
    now = datetime.now(timezone.utc) if now is None else now
    require(isinstance(now, datetime) and now.tzinfo is not None)
    require(current == claim and c.instant(current["issued_at"]) <= now < c.instant(current["expires_at"]),
            "lease_conflict", "The writer lease is stale, expired or belongs to a different attempt.",
            "Acquire a fresh fenced lease before committing attempt-private objects.", 6)
