"""One bounded native LIDS member path for resolution, intake and verification."""
import hashlib

from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .adapters import native_lids
from . import canonical
from .errors import V4Error, require
from .manifest import safe_path


def _state(stat):
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def read_member(root, item, *, receipt=None):
    """Verify sidecar first and CSV bytes/count at EOF, before transaction admission."""
    try:
        versions_path = safe_path(root, item["acquisition"]["versions_path"])
        before_versions = versions_path.stat()
        with versions_path.open("rb") as stream:
            versions = stream.read(native_lids.MAX_VERSIONS_BYTES + 1)
        require(_state(before_versions) == _state(versions_path.stat()), "input_changed_during_read",
                "The LIDS versions member changed during reading.", "Restore immutable source members.")
        require(hashlib.sha256(versions).hexdigest() == item["parser"]["versions_sha256"],
                "input_digest_mismatch", "The LIDS versions member differs from its locked digest.",
                "Restore the exact locked versions member.")
        native_lids.validate_versions(versions, item["envelope"]["product"])
        path = safe_path(root, item["acquisition"]["path"])
        before = path.stat()
        digest = hashlib.sha256()
        class HashedLines:
            def readline(self, size):
                raw = stream.readline(size)
                digest.update(raw)
                return raw
        records = 0
        with path.open("rb") as stream:
            for record in native_lids.read_rows(HashedLines(), product=item["envelope"]["product"], versions=versions):
                records += 1
                yield record
        require(_state(before) == _state(path.stat()), "input_changed_during_read",
                "The LIDS CSV member changed during reading.", "Restore immutable source members.")
    except OSError:
        raise V4Error("document_unavailable", "A declared native LIDS member cannot be read.",
                      "Restore the complete immutable source roster.") from None
    actual = {"bytes": before.st_size, "records": records, "member_sha256": digest.hexdigest()}
    require(records > 0, "required_part_empty", "A required native LIDS relationship member is empty.",
            "Restore the complete declared relationship member.")
    for name, value in actual.items():
        require(item["envelope"][name] is None or item["envelope"][name] == value,
                "input_digest_mismatch", "Native LIDS bytes or records differ from the declaration.",
                "Restore the immutable locked member; never replace a mismatched digest.")
    if receipt is not None:
        receipt.update(actual)


def source_row(item, record):
    number, native, typed = record
    return {"input_id": item["input_id"], "row_number": number, "layer": None, "feature_id": None,
            "fields": {"native": native, "typed": typed}}


def materialize(conn, root, item, tables):
    # The executor owns this transaction. No partial COPY can become an admitted
    # durable object if parsing or the final byte/count reconciliation fails.
    query = sql.SQL("COPY {} (input_id,row_number,layer,feature_id,fields) FROM STDIN").format(
        sql.Identifier(*tables["source"]))
    with conn.cursor() as cursor:
        with cursor.copy(query) as copy:
            for record in read_member(root, item):
                row = source_row(item, record)
                copy.write_row((row["input_id"], row["row_number"], None, None, Jsonb(row["fields"])))


def validate(conn, root, item, tables):
    require(conn.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(
        sql.Identifier(*tables["quarantine"]))).fetchone() is None,
        "provenance_broken", "Native LIDS has unexpected exclusion records.", "Rebuild the complete native intake.", 4)
    query = sql.SQL('SELECT * FROM {} ORDER BY input_id COLLATE "C", row_number').format(
        sql.Identifier(*tables["source"]))
    with conn.cursor(name="v4_native_lids_validation", row_factory=dict_row) as cursor:
        cursor.itersize = 512
        cursor.execute(query)
        stored = iter(cursor)
        for record in read_member(root, item):
            actual = next(stored, None)
            expected = source_row(item, record)
            require(actual is not None and canonical.canonical_bytes(actual) == canonical.canonical_bytes(expected),
                    "provenance_broken", "Native LIDS materialization differs from its original member.",
                    "Rebuild the complete native intake.", 4)
        require(next(stored, None) is None, "provenance_broken", "Native LIDS materialization has extra records.",
                "Rebuild the complete native intake.", 4)
