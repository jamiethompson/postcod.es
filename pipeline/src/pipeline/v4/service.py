"""Stable M1 local resolution and planning API used by the V4 CLI."""
from __future__ import annotations

from copy import deepcopy
import os
from pathlib import Path
import tempfile

from . import canonical as c
from .errors import V4Error, require
from .identity import identity_digest
from . import manifest as m
from .planner import build_plan

REQUEST_FIELDS = "schema profile as_of input_directory scope policy grants inputs config transforms"
RESOLVED_FIELDS = REQUEST_FIELDS + " lock lock_digest current_grant_state"


def resolve_lock(spec_path: Path, *, environment: str, root: Path, connection=None) -> dict:
    value = m.read_document(spec_path)
    c.fields(value, REQUEST_FIELDS)
    require(value["schema"] == "v4.request/1")
    m.validate_shared(value, environment=environment, resolved=False)
    if any(m.is_native_geopackage(item) for item in value['inputs']):
        from .registry import inspect, locked_current_grants, target
        require(connection is not None, 'target_connection_required',
                'Native GeoPackage resolution requires the caller-owned PostGIS connection.',
                'Select the designated lab connection before reading source members.', 3)
        require(not connection.autocommit, 'target_transaction_required',
                'Native GeoPackage resolution requires a transaction holding current grant pointers.',
                'Use the designated caller-owned transaction with autocommit disabled.', 3)
        inspect(connection, target(environment, root))
        records = locked_current_grants(connection, (grant['id'] for grant in value['grants']))
        m.validate_current_grants(value, environment=environment, records=records)
    m.check_roster(root, value["input_directory"], value["inputs"])
    value = deepcopy(value)
    for item in value["inputs"]:
        m.audit_member(root, item, connection=connection)
    value["inputs"].sort(key=lambda item: item["role"].encode())
    value["grants"].sort(key=lambda grant: grant["id"].encode())
    value["schema"] = "v4.resolved-lock/1"
    value["current_grant_state"] = "pending"
    value["lock"] = m.semantic_lock(value)
    value["lock_digest"] = identity_digest(value["lock"])
    return value


def validate_lock(value, *, environment, root, grant_records=None, watch=None):
    c.fields(value, RESOLVED_FIELDS)
    require(value["schema"] == "v4.resolved-lock/1")
    require(value["current_grant_state"] == "pending")
    m.validate_shared(value, environment=environment, resolved=True)
    c.ordered(value["inputs"], lambda item: item["role"].encode())
    c.ordered(value["grants"], lambda grant: grant["id"].encode())
    require(value["lock"] == m.semantic_lock(value) and value["lock_digest"] == identity_digest(value["lock"]),
            "lock_digest_mismatch", "The resolved semantic lock does not match its retained declarations.", "Restore the immutable lock or resolve a new request.")
    m.validate_current_grants(value, environment=environment, records=grant_records)
    check_input_folder(value, root, watch=watch)


def check_input_folder(value, root, *, watch=None):
    try:
        m.check_roster(root, value["input_directory"], value["inputs"], watch=watch)
    except V4Error as error:
        # Every job needs this same directory. A missing member found here
        # can have the same CLI code as a failure reading just one file.
        error.stops_run = True
        raise


def write_lock(lock: dict, out: Path) -> None:
    # Publication of lock bytes is no-clobber and same-filesystem atomic. This
    # operation has no rights clock or data root: it persists a resolver result.
    c.fields(lock, RESOLVED_FIELDS)
    require(lock["schema"] == "v4.resolved-lock/1" and lock["current_grant_state"] == "pending")
    # Persistence is not a rights admission, but every retained preimage must be
    # coherent before immutable bytes can be published as a resolved lock.
    m.validate_shared(lock, environment="lab", resolved=True, check_rights=False)
    c.ordered(lock["inputs"], lambda item: item["role"].encode())
    c.ordered(lock["grants"], lambda grant: grant["id"].encode())
    require(lock["lock"] == m.semantic_lock(lock) and lock["lock_digest"] == identity_digest(lock["lock"]),
            "lock_digest_mismatch", "The lock and its retained preimages disagree.", "Persist the unchanged resolver result.")
    content = c.canonical_bytes(lock)
    temporary = None
    try:
        descriptor, temporary = tempfile.mkstemp(prefix=".v4-lock-", dir=out.parent)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content); stream.flush(); os.fsync(stream.fileno())
        os.link(temporary, out)
        directory = os.open(out.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except FileExistsError:
        raise V4Error("lock_already_exists", "The immutable lock destination already exists.", "Choose a new destination; do not replace an existing lock.") from None
    except OSError:
        raise V4Error("lock_write_failed", "The immutable lock could not be persisted atomically.", "Check local storage and directory permissions.") from None
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def plan_lock(lock_path: Path, *, environment: str, root: Path, engine: str = "postgres", cache_records: dict | None = None,
              grant_records: dict | None = None) -> dict:
    try:
        value = c.loads(lock_path.read_bytes(), sealed=True)
    except OSError:
        raise V4Error("document_unavailable", "The immutable lock is unavailable.", "Restore the resolved lock.") from None
    validate_lock(value, environment=environment, root=root, grant_records=grant_records)
    return build_plan(value, environment=environment, engine=engine, cache_records=cache_records, grants_current=grant_records is not None)
