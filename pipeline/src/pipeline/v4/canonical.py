"""Independent runtime implementation of the frozen C0 Unicode/JSON encoding."""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
import hashlib
import json
import re
import unicodedata

from .errors import V4Error, require

UNICODE_VERSION = "17.0.0"
DIGEST = re.compile(r"[0-9a-f]{64}\Z", re.ASCII)


def require_unicode():
    require(unicodedata.unidata_version == UNICODE_VERSION, "unicode_runtime_unsupported",
            "V4 requires the pinned Unicode 17.0.0 runtime.",
            "Use the supported V4 Python runtime; V3 remains available on Python 3.11+.")


def normalized(value):
    require_unicode()
    if value is None or type(value) in (bool, int):
        return value
    if isinstance(value, str):
        # ASCII is already NFC and cannot contain a surrogate. Native manifests
        # repeat many ASCII identifiers; keep their validation in the C runtime.
        if value.isascii():
            return value
        require(not any(0xD800 <= ord(char) <= 0xDFFF for char in value), "invalid_json",
                "Unpaired Unicode surrogates are forbidden.", "Use valid Unicode scalar values.")
        return unicodedata.normalize("NFC", value)
    if isinstance(value, list):
        return [normalized(item) for item in value]
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            require(isinstance(key, str), "invalid_json", "JSON object keys must be text.", "Use text keys.")
            key = normalized(key)
            require(key not in result, "duplicate_json_key", "JSON keys collide after NFC normalization.", "Remove duplicate keys.")
            result[key] = normalized(item)
        return {key: result[key] for key in sorted(result, key=lambda text: text.encode("utf-8"))}
    raise V4Error("invalid_json", "Only null, booleans, integers, text, arrays and objects are canonical.",
                  "Represent declared decimals as fixed-scale text; floats are forbidden.")


def canonical_bytes(value) -> bytes:
    return json.dumps(normalized(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def canonical_digest(value) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def loads(raw: str | bytes, *, sealed: bool = False):
    require_unicode()
    def pairs(items):
        value = {}
        for key, item in items:
            key = normalized(key)
            require(key not in value, "duplicate_json_key", "Duplicate JSON object key.", "Remove duplicate keys.")
            value[key] = item
        return value
    def integer(token):
        require(not sealed or token != "-0", "noncanonical_json", "Sealed integer tokens must be canonical.", "Encode zero as 0.")
        return int(token)
    def reject_number(_token):
        raise V4Error("invalid_json", "Floating, exponential and nonfinite JSON numbers are forbidden.", "Use integers or declared fixed-scale decimal strings.")
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        require(isinstance(raw, str) and not raw.startswith("\ufeff"), "invalid_json", "Expected UTF-8 JSON without a BOM.", "Use canonical UTF-8 JSON.")
        value = normalized(json.loads(raw, object_pairs_hook=pairs, parse_int=integer,
                                      parse_float=reject_number, parse_constant=reject_number))
        if sealed:
            require(raw.encode("utf-8") == canonical_bytes(value), "noncanonical_json",
                    "Sealed JSON bytes are not canonical.", "Write the immutable object with the canonical encoder.")
        return value
    except (UnicodeError, json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise V4Error("invalid_json", "The JSON document cannot be decoded safely.", "Correct the UTF-8 JSON document.") from None


def fields(value, names):
    require(isinstance(value, dict) and set(value) == set(names.split()), detail="Required or unknown object fields do not match the closed schema.")


def text(value, *, nullable=False):
    require((nullable and value is None) or (isinstance(value, str) and bool(value.strip()) and value == normalized(value)))


def digest(value, *, nullable=False):
    require((nullable and value is None) or (isinstance(value, str) and DIGEST.fullmatch(value) is not None))


def int64(value, *, minimum=0):
    require(type(value) is int and minimum <= value <= 2**63 - 1)


def day(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value, re.ASCII) is not None)
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise V4Error("schema_mismatch", "Invalid calendar date.", "Use a real YYYY-MM-DD calendar date.") from None


def instant(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z", value, re.ASCII) is not None)
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except ValueError:
        raise V4Error("schema_mismatch", "Invalid UTC timestamp.", "Use a real UTC timestamp ending in Z.") from None


def relative_member(value):
    text(value)
    require(not value.startswith("/") and "\\" not in value and ":" not in value and
            all(part not in ("", ".", "..") for part in value.split("/")), "unsafe_path",
            "A member must be a relative slash-separated path without traversal.", "Use a path inside the declared data root.")


def ordered(items, key):
    require(isinstance(items, list))
    values = [key(item) for item in items]
    require(values == sorted(values) and len(values) == len(set(values)), detail="Array values must be unique and in the declared order.")


def fixed_decimal(raw, scale):
    require(type(raw) in (str, int, Decimal) and type(scale) is int and 0 <= scale <= 18)
    try:
        number = Decimal(raw)
        require(number.is_finite())
        value = number.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_EVEN)
        return format(abs(value) if value == 0 else value, f".{scale}f")
    except (InvalidOperation, ValueError):
        raise V4Error("schema_mismatch", "Invalid exact decimal value.", "Use an exact decimal string within the declared range.") from None
