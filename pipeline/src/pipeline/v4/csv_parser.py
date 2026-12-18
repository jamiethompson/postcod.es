"""CSV byte/schema audit, isolated from planning defaults and ranking settings."""
import csv
import hashlib

from .errors import V4Error, require


def audit(path, expected_header):
    try:
        before = path.stat()
        with path.open("rb") as stream:
            byte_hash = hashlib.file_digest(stream, "sha256").hexdigest()
        records = 0
        with path.open("r", encoding="utf-8", newline="") as stream:
            rows = csv.reader(stream, strict=True)
            header = next(rows, None)
            require(header == expected_header, detail="CSV header does not match the declared schema.")
            for row in rows:
                require(len(row) == len(header), detail="A CSV row does not match the declared column shape.")
                records += 1
        after = path.stat()
    except (csv.Error, UnicodeError, OSError):
        raise V4Error("schema_mismatch", "A source member cannot be audited under its declared CSV schema.",
                      "Restore the pinned UTF-8 CSV and correct its schema declaration.") from None
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
            (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns),
            "input_changed_during_read", "A member changed during resolution.", "Freeze local inputs and retry resolution.")
    return {"bytes": before.st_size, "records": records, "member_sha256": byte_hash}
