"""Bounded decoding of audited October 2026 Open Names CSV tiles.

This source reader does not grant rights or admit records. Its caller binds the
separate header, complete tile roster and every source byte into input identity.
"""
import csv
from decimal import Decimal
from importlib.resources import files
import json
import re

from ..errors import V4Error, require
from ..identity import POSTCODE


HEADER = tuple((
    "ID NAMES_URI NAME1 NAME1_LANG NAME2 NAME2_LANG TYPE LOCAL_TYPE GEOMETRY_X GEOMETRY_Y "
    "MOST_DETAIL_VIEW_RES LEAST_DETAIL_VIEW_RES MBR_XMIN MBR_YMIN MBR_XMAX MBR_YMAX "
    "POSTCODE_DISTRICT POSTCODE_DISTRICT_URI POPULATED_PLACE POPULATED_PLACE_URI "
    "POPULATED_PLACE_TYPE DISTRICT_BOROUGH DISTRICT_BOROUGH_URI DISTRICT_BOROUGH_TYPE "
    "COUNTY_UNITARY COUNTY_UNITARY_URI COUNTY_UNITARY_TYPE REGION REGION_URI COUNTRY "
    "COUNTRY_URI RELATED_SPATIAL_OBJECT SAME_AS_DBPEDIA SAME_AS_GEONAMES"
).split())
MEMBERS = tuple(json.loads(files("pipeline.v4").joinpath(
    "contracts/native_open_names_members.json").read_text(encoding="utf-8")))
# Keep the audited order for iteration, index the same names for individual checks.
MEMBER_SET = frozenset(MEMBERS)
LOCAL_TYPES = tuple(json.loads(files("pipeline.v4").joinpath(
    "contracts/native_open_names_local_types.json").read_text(encoding="utf-8"))["values"])
MAX_RECORD_BYTES = 65536
LANGUAGES = {"": "und", "eng": "en", "cym": "cy", "gla": "gd"}
COUNTRIES = {"England": "ENG", "Scotland": "SCT", "Wales": "WLS"}
ROAD_TYPES = ("Named Road", "Numbered Road")
SECTION_TYPES = ("Section Of Named Road", "Section Of Numbered Road")
PLACE_TYPES = ("administrative unit", "building", "hydrography", "landcover", "landform",
               "populatedPlace", "protected site", "transportNetwork", "other")
TOID = re.compile(r"osgb[0-9]{16}\Z", re.ASCII)
SECTION_ID = re.compile(r"ID_[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}\Z", re.ASCII)


def validate_members(members):
    require(isinstance(members, (list, tuple)) and len(members) == len(MEMBERS)
            and all(isinstance(value, str) for value in members) and set(members) == MEMBER_SET,
            "source_roster_mismatch", "The Open Names tile roster is incomplete or unexpected.",
            "Declare all 819 audited data tiles exactly once; the header is separate metadata.")


def validate_header(body):
    require(isinstance(body, bytes) and len(body) <= 4096 and body.startswith(b"\xef\xbb\xbf"),
            detail="The separate Open Names header does not match the audited encoding.")
    try:
        rows = list(csv.reader(body.decode("utf-8-sig").splitlines(), strict=True))
    except (UnicodeError, csv.Error):
        raise V4Error("schema_mismatch", "The separate Open Names header cannot be decoded.",
                      "Restore the exact source header.") from None
    require(len(rows) == 1 and tuple(rows[0]) == HEADER,
            detail="The separate Open Names header does not match the audited fields.")


def _postcode(value):
    require(re.fullmatch(r"[A-Za-z0-9 ]{5,9}", value, re.ASCII) is not None,
            detail="An Open Names postcode is not a supported ASCII presentation.")
    value = value.replace(" ", "").upper()
    require(POSTCODE.fullmatch(value) is not None, detail="An Open Names postcode has invalid syntax.")
    return value


def _route(cells):
    # Inspect only the postcode-bearing cells before retaining source payload.
    local_type, district, country = cells[7], cells[16], cells[29]
    require(local_type in LOCAL_TYPES, detail="An Open Names local type is outside the published vocabulary.")
    require(local_type == "Postcode" or POSTCODE.fullmatch(cells[0].replace(" ", "").upper()) is None,
            detail="An Open Names postcode identifier has a conflicting local type.")
    district = district.upper()
    postcode_norm = _postcode(cells[2]) if local_type == "Postcode" else None
    excluded = (postcode_norm is not None and postcode_norm.startswith("BT")) or district.startswith("BT")
    # A BT primary with no alternative still takes the original sanitized
    # exclusion path. A supplied second postcode must agree with both fields.
    if postcode_norm is not None and (not excluded or cells[4].strip()):
        require(_postcode(cells[0]) == postcode_norm
                and (not cells[4].strip() or _postcode(cells[4]) == postcode_norm),
                detail="The Open Names postcode names and identifier disagree.")
    if excluded:
        return {"excluded": True}
    require(country in COUNTRIES, "territory_country_unknown",
            "An Open Names country is outside the supported GB source contract.",
            "Review the native country evidence; do not infer it from an outward district.")
    # A fixed valid inward part reuses C0's one postcode grammar, including GIR.
    require(district == "" or (re.fullmatch(r"[A-Z0-9]{2,4}", district, re.ASCII) is not None
                              and POSTCODE.fullmatch(district + "0AA") is not None),
            detail="An Open Names outward district has invalid syntax.")
    if postcode_norm is not None:
        require(district == "",
                detail="A full Open Names postcode cannot also carry a district.")
    return {"excluded": False, "postcode_norm": postcode_norm,
            "postcode": None if postcode_norm is None else postcode_norm[:-3] + " " + postcode_norm[-3:],
            "postcode_district": district or None, "country_context": COUNTRIES[country]}


def _integer(value, maximum):
    require(re.fullmatch(r"[0-9]{1,10}", value, re.ASCII) is not None,
            detail="An Open Names numeric field is not a supported integer.")
    result = int(value)
    require(result <= maximum, "coordinate_or_resolution_invalid",
            "An Open Names numeric field exceeds the supported delivery extent or precision.",
            "Restore valid native coordinate and resolution values.")
    return result


def parse_row(row):
    require(isinstance(row, dict) and set(row) == set(HEADER)
            and all(isinstance(value, str) for value in row.values()),
            detail="The Open Names record does not match its audited text fields.")
    typed = _route([row[key] for key in HEADER])
    return typed if typed["excluded"] else _parse_admitted(row, typed)


def _parse_admitted(row, typed):
    require(all(row[key].strip() for key in ("ID", "NAMES_URI", "NAME1", "LOCAL_TYPE", "COUNTRY_URI")),
            detail="A mandatory Open Names text field is blank.")
    require(row["TYPE"] in PLACE_TYPES and len(row["NAME1"]) <= 250 and len(row["NAME2"]) <= 250,
            detail="An Open Names type or name is outside the documented schema.")
    require(row["NAME1_LANG"] in LANGUAGES
            and row["NAME2_LANG"] in LANGUAGES
            and (row["NAME2"].strip() != "" or row["NAME2_LANG"] == ""),
            detail="An Open Names language tag is unsupported or has no corresponding name.")
    require(all("\x00" not in value and "\ufeff" not in value for value in row.values()),
            detail="An Open Names field contains an embedded control marker.")
    east = _integer(row["GEOMETRY_X"], 700000)
    north = _integer(row["GEOMETRY_Y"], 1300000)
    most = _integer(row["MOST_DETAIL_VIEW_RES"], 999999999)
    least = _integer(row["LEAST_DETAIL_VIEW_RES"], 999999999)
    bounds = [row[key] for key in ("MBR_XMIN", "MBR_YMIN", "MBR_XMAX", "MBR_YMAX")]
    require(all(value == "" for value in bounds) or all(value != "" for value in bounds),
            detail="An Open Names bounding rectangle is incomplete.")
    if bounds[0] != "":
        require(all(re.fullmatch(r"[0-9]{1,7}(?:\.[0-9]{1,3})?", value, re.ASCII) is not None
                    for value in bounds), detail="An Open Names rectangle is not a supported decimal value.")
        xmin, ymin, xmax, ymax = map(Decimal, bounds)
        require(0 <= xmin <= xmax <= 700000 and 0 <= ymin <= ymax <= 1300000,
                detail="An Open Names rectangle exceeds its supported national-grid extent.")
    local_type = row["LOCAL_TYPE"]
    whole_road_toid = None
    if local_type in ROAD_TYPES:
        require(TOID.fullmatch(row["ID"]) is not None and row["TYPE"] == "transportNetwork",
                detail="An Open Names whole-road identifier or type is inconsistent.")
        whole_road_toid = row["ID"]
    elif local_type in SECTION_TYPES:
        require(SECTION_ID.fullmatch(row["ID"]) is not None and row["TYPE"] == "transportNetwork"
                and TOID.fullmatch(row["RELATED_SPATIAL_OBJECT"]) is not None,
                detail="An Open Names road section lacks a valid section/whole-road relationship.")
        whole_road_toid = row["RELATED_SPATIAL_OBJECT"]
    elif local_type == "Postcode":
        require(row["TYPE"] == "other" and all(value == "" for value in bounds),
                detail="An Open Names postcode has an inconsistent type or rectangle.")
    typed.update(source_id=row["ID"], local_type=local_type, feature_type=row["TYPE"],
                 display_name=row["NAME1"], alternative_name=row["NAME2"] if row["NAME2"].strip() else None,
                 name_language=LANGUAGES[row["NAME1_LANG"]],
                 alternative_language=LANGUAGES[row["NAME2_LANG"]] if row["NAME2"].strip() else None,
                 whole_road_toid=whole_road_toid, easting=east, northing=north,
                 most_detail_view_res=most, least_detail_view_res=least,
                 related_spatial_object=row["RELATED_SPATIAL_OBJECT"] or None)
    return typed


class _RecordLines:
    """Let csv.reader consume logical records while bounding their total bytes."""
    def __init__(self, stream):
        self.stream = stream
        self.remaining = MAX_RECORD_BYTES
        self.first = True

    def __iter__(self):
        return self

    def __next__(self):
        body = self.stream.readline(self.remaining + 1)
        require(isinstance(body, bytes), detail="The Open Names reader requires a binary stream.")
        if not body:
            raise StopIteration
        require(len(body) <= self.remaining, detail="An Open Names logical record exceeds its byte limit.")
        self.remaining -= len(body)
        text = body.decode("utf-8-sig" if self.first else "utf-8")
        self.first = False
        return text


def read_rows(stream, *, member, release, header):
    """Yield member-local logical positions, native cells and typed values.

    Headerless tile records may contain quoted newlines. A BOM is stripped only
    at the start of a tile. Excluded payloads are removed before suspension.
    """
    require(release == {"publication_month": "2026-10"}, "unsupported_source_release",
            "The Open Names release is outside the audited contract.", "Select the reviewed source publication.")
    require(isinstance(member, str) and member in MEMBER_SET, "source_roster_mismatch", "The Open Names tile is not in the audited roster.",
            "Select an original data member; combined derivatives are unsupported.")
    validate_header(header)
    lines = _RecordLines(stream)
    reader = csv.reader(lines, strict=True)
    number = 0
    try:
        while True:
            lines.remaining = MAX_RECORD_BYTES
            try:
                cells = next(reader)
            except StopIteration:
                return
            number += 1
            require(len(cells) == len(HEADER), detail="An Open Names record has the wrong number of fields.")
            typed = _route(cells)
            if typed["excluded"]:
                del cells
                yield number, None, typed
            else:
                native = dict(zip(HEADER, cells))
                typed = _parse_admitted(native, typed)
                del cells
                yield number, native, typed
                del native
    except (UnicodeError, csv.Error):
        raise V4Error("schema_mismatch", "An Open Names tile cannot be decoded as audited UTF-8 CSV.",
                      "Restore the native tile; no source cell is included in this error.") from None
