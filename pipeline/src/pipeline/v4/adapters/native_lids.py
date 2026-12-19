"""Bounded decoding of the audited December 2026 LIDS roles 10 and 11.

This reader does not authorize intake, establish current membership or aggregate
support. The caller must bind original bytes, member identity and grants before
admitting any yielded record through the registry.
"""
import csv
from datetime import datetime
import re

from .. import canonical
from ..errors import V4Error, require


HEADER = (
    "CORRELATION_ID", "IDENTIFIER_1", "VERSION_NUMBER_1", "VERSION_DATE_1",
    "IDENTIFIER_2", "VERSION_NUMBER_2", "VERSION_DATE_2", "CONFIDENCE",
)
CONFIDENCE = "Version information is correct"
MAX_RECORD_BYTES = 4096
MAX_VERSIONS_BYTES = 4096


def expected_versions(product):
    """The audited release contract; later epochs require a reviewed change."""
    require(product in ("lids_10", "lids_11"), "unsupported_adapter",
            "The native LIDS reader supports roles 10 and 11 only.",
            "Select an audited LIDS relationship role.")
    road = product == "lids_10"
    source = {"productName": "OS MasterMap Highways Network - Roads" if road else "AddressBase Premium",
              "productPublicationDate": "2026/12"}
    if not road:
        source["productPublicationName"] = "Epoch 132"
    return {
        "filename": "Road_TOID_Street_USRN_10" if road else "BLPU_UPRN_Street_USRN_11",
        "productCreationDate": "2026/12", "productPublicationName": "Epoch 57",
        "identifier1Source": {**source, "featureType": "Road" if road else "BLPU",
                              "identifierType": "TOID" if road else "UPRN"},
        "identifier2Source": {**source, "featureType": "Street", "identifierType": "USRN"},
    }


def validate_versions(raw, product):
    expected = expected_versions(product)
    require(isinstance(raw, bytes) and 0 < len(raw) <= MAX_VERSIONS_BYTES,
            detail="The LIDS versions member exceeds its supported bounded shape.")
    try:
        value = canonical.loads(raw.decode("utf-8-sig"))
    except UnicodeError:
        raise V4Error("schema_mismatch", "The LIDS versions member is not UTF-8.",
                      "Restore the audited release metadata.") from None
    require(value == expected, "unsupported_source_release",
            "LIDS version metadata does not match the audited release and identifier direction.",
            "Use the reviewed December 2026 role-specific versions member.")
    return value


def _identifier(value):
    require(re.fullmatch(r"[1-9][0-9]{0,18}", value, re.ASCII) is not None,
            detail="A native LIDS identifier is not a supported positive decimal integer.")
    result = int(value)
    require(result <= 2**63 - 1, detail="A native LIDS identifier exceeds the supported integer range.")
    return result


def _version_number(value):
    if value == "":
        return None
    require(re.fullmatch(r"[+-]?[0-9]{1,19}", value, re.ASCII) is not None,
            detail="A native LIDS version number is not a supported optional integer.")
    result = int(value)
    require(-(2**63) <= result <= 2**63 - 1,
            detail="A native LIDS version number exceeds the supported integer range.")
    return result


def _version_date(value):
    if value == "":
        return None
    require(re.fullmatch(r"[0-9]{14}", value, re.ASCII) is not None,
            detail="A native LIDS version date must use the audited fourteen-digit spelling.")
    try:
        datetime(int(value[:4]), int(value[4:6]), int(value[6:8]),
                 int(value[8:10]), int(value[10:12]), int(value[12:14]))
    except ValueError:
        raise V4Error("schema_mismatch", "A native LIDS version date is not a valid calendar value.",
                      "Restore a valid source version date; no timezone is inferred.") from None
    return value


def parse_row(product, row):
    """Translate supplier field names once, preserving all native cells separately."""
    require(product in ("lids_10", "lids_11"), "unsupported_adapter",
            "The native LIDS reader supports roles 10 and 11 only.", "Select an audited role.")
    require(isinstance(row, dict) and set(row) == set(HEADER)
            and all(isinstance(value, str) for value in row.values()),
            detail="The native LIDS record does not have the audited eight text fields.")
    first, second = row["IDENTIFIER_1"], row["IDENTIFIER_2"]
    usrn = _identifier(second)
    if product == "lids_10":
        require(re.fullmatch(r"osgb[0-9]{16}", first, re.ASCII) is not None,
                detail="The native role 10 identifier must be a whole-road TOID.")
        typed = {"whole_road_toid": first, "usrn": usrn}
        correlation_id = f"Road_{first}_Street_{second}_10"
    else:
        typed = {"uprn": _identifier(first), "usrn": usrn}
        correlation_id = f"BLPU_{first}_Street_{second}_11"
    require(row["CORRELATION_ID"] == correlation_id,
            detail="The LIDS correlation key disagrees with its declared role or identifier direction.")
    require(row["CONFIDENCE"] == CONFIDENCE,
            detail="The LIDS confidence value is unsupported for the audited roles.")
    typed["correlation_id"] = correlation_id
    typed["version_confidence"] = row["CONFIDENCE"]
    for index in (1, 2):
        typed[f"identifier_{index}_version_number"] = _version_number(row[f"VERSION_NUMBER_{index}"])
        typed[f"identifier_{index}_version_date"] = _version_date(row[f"VERSION_DATE_{index}"])
    return typed


def read_rows(stream, *, product, versions):
    """Yield (logical row number, native cells, typed cells) from a binary stream.

    Each supported record is one physical line, at most 4096 bytes including its
    terminator. This explicit implementation limit keeps memory bounded even for
    malformed input. The stream remains owned by the caller.
    """
    validate_versions(versions, product)
    try:
        number = 0
        while True:
            raw = stream.readline(MAX_RECORD_BYTES + 1)
            require(isinstance(raw, bytes), detail="The native LIDS reader requires a binary stream.")
            if not raw:
                require(number > 0, detail="The native LIDS CSV header is missing.")
                return
            require(len(raw) <= MAX_RECORD_BYTES, detail="A native LIDS record exceeds the supported byte limit.")
            line = raw.decode("utf-8-sig" if number == 0 else "utf-8")
            cells = next(csv.reader([line], strict=True))
            if number == 0:
                require(tuple(cells) == HEADER, detail="The native LIDS header does not match the audited column order.")
            else:
                require(len(cells) == len(HEADER), detail="A native LIDS record has the wrong number of fields.")
                native = dict(zip(HEADER, cells))
                typed = parse_row(product, native)
                yield number, native, typed
            number += 1
    except (csv.Error, UnicodeError, OSError):
        raise V4Error("schema_mismatch", "The native LIDS member cannot be decoded under the supported CSV contract.",
                      "Restore its immutable UTF-8 bytes and audited schema.") from None
