"""Bounded readers for the audited ONSPD November 2026 and NSUL E128 CSVs.

These decoders do not grant rights, reconcile input digests, or admit registry
records. The caller binds each yielded logical row to its immutable member.
"""
import csv
from datetime import date
from decimal import Decimal
import re

from ..errors import V4Error, require
from ..identity import POSTCODE


ONSPD_HEADER = (
    "pcd7", "pcd8", "pcds", "dointr", "doterm", "cty26cd", "ced26cd", "lad26cd",
    "wd26cd", "parncp26cd", "usrtypind", "east1m", "north1m", "gridind", "hlth19cd",
    "nhser24cd", "ctry26cd", "rgn26cd", "ssr95cd", "pcon24cd", "eer20cd", "educ23cd",
    "ttwa15cd", "pco19cd", "itl25cd", "wdstl05cd", "oa01cd", "wdcas03cd", "npark16cd",
    "lsoa01cd", "msoa01cd", "ruc01ind", "oac01ind", "oa11cd", "lsoa11cd", "msoa11cd",
    "wz11cd", "sicbl26cd", "bua26cd", "ruc11ind", "oac11ind", "lat", "long", "lep21cd1",
    "lep21cd2", "pfa23cd", "imd20ind", "cal26cd", "icb26cd", "oa21cd", "lsoa21cd",
    "msoa21cd", "ruc21ind", "oac21ind", "imd25ind",
)
NSUL_HEADER = (
    "UPRN", "GRIDGB1E", "GRIDGB1N", "PCDS", "OA21CD", "CTY26CD", "CED25CD", "LAD26CD",
    "WD26CD", "HLTH19CD", "CTRY26CD", "RGN26CD", "PCON24CD", "EER20CD", "TTWA15CD",
    "ITL25CD", "NPARK16CD", "LSOA21CD", "MSOA21CD", "WZ11CD", "SICBL26CD", "BUA24CD",
    "BUASD11CD", "RUC21IND", "OAC21IND", "LEP21CD1", "LEP21CD2", "PFA23CD", "IMD25IND",
)
ONSPD_AREAS = tuple((
    "AB AL B BA BB BD BH BL BN BR BS CA CB CF CH CM CO CR CT CV CW DA DD DE DG DH DL DN "
    "DT DY E EC EH EN EX FK FY G GL GU GY HA HD HG HP HR HS HU HX IG IM IP IV JE KA KT "
    "KW KY L LA LD LE LL LN LS LU M ME MK ML N NE NG NN NP NR NW OL OX PA PE PH PL PO "
    "PR RG RH RM S SA SE SG SK SL SM SN SO SP SR SS ST SW SY TA TD TF TN TQ TR TS TW "
    "UB W WA WC WD WF WN WR WS WV YO ZE"
).split())
ONSPD_MEMBERS = tuple(f"Data/multi_csv/ONSPD_NOV_2026_UK_{area}.csv" for area in ONSPD_AREAS)
NSUL_MEMBERS = tuple(f"Data/NSUL_E128_SEP_2026_{region}.csv"
                    for region in "EE EM LN NE NW SC SE SW WA WM YH".split())
MAX_RECORD_BYTES = 8192
COUNTRIES = {"E92000001": ("ENG", "GB", "GBR", "GB-ENG"),
             "W92000004": ("WLS", "GB", "GBR", "GB-WLS"),
             "S92000003": ("SCT", "GB", "GBR", "GB-SCT")}


def expected_release(product):
    """Independent publication and input vintages; never a same-month fiction."""
    require(product in ("onspd", "nsul"), "unsupported_adapter",
            "The native ONS reader supports ONSPD and NSUL only.", "Select an audited ONS product.")
    if product == "onspd":
        return {"publication_month": "2026-11"}
    return {"publication_month": "2026-09", "addressbase_epoch": 128,
            "addressbase_release_date": "2026-06-25", "code_point_open_month": "2026-05"}


def validate_nsul_members(members):
    """Check the complete declared data roster; archive documents are not data."""
    require(isinstance(members, (list, tuple)) and len(members) == len(NSUL_MEMBERS)
            and all(isinstance(member, str) for member in members)
            and set(members) == set(NSUL_MEMBERS), "source_roster_mismatch",
            "The NSUL data roster is missing, duplicated or unexpected.",
            "Declare each of the eleven audited regional members exactly once.")


def _compact(value, *, nullable=False):
    if nullable and value == "":
        return None
    require(isinstance(value, str) and len(value) <= 32
            and re.fullmatch(r"[A-Za-z0-9 ]+", value, re.ASCII) is not None,
            "invalid_format", "An ONS postcode presentation is invalid.",
            "Restore the native ASCII postcode presentations.")
    return value.replace(" ", "").upper()


def _territory(product, postcodes, country):
    """Route minimal postcode/country cells before retaining any source payload."""
    bt = [postcode is not None and postcode.startswith("BT") for postcode in postcodes]
    if any(bt) or country == "N92000002":
        require(all(bt) and country == "N92000002", "territory_prefix_country_conflict",
                "Territory fields conflict.", "Review the declared source territory fields.")
        return {"excluded": True}
    require(len(set(postcodes)) == 1, "postcode_columns_disagree",
            "The ONS postcode presentations disagree.", "Restore consistent native postcode fields.")
    postcode_norm = postcodes[0]
    require(postcode_norm is None or POSTCODE.fullmatch(postcode_norm) is not None,
            "invalid_format", "An ONS postcode has unsupported syntax.", "Review the native postcode.")
    islands = {"GY": ("L93000001", "GG", "GGY"), "JE": ("L93000001", "JE", "JEY"),
               "IM": ("M83000003", "IM", "IMN")}
    prefix = next((prefix for prefix in islands
                   if postcode_norm is not None and postcode_norm.startswith(prefix)), None)
    if prefix is not None:
        expected, territory, iso3 = islands[prefix]
        require(country == expected, "territory_prefix_country_conflict",
                "Territory fields conflict.", "Review the declared source territory fields.")
        require(product == "onspd", "source_territory_unsupported",
                "The audited NSUL release is a GB source.", "Review the selected source and territory.")
        iso2, subdivision = territory, None
    else:
        require(country in COUNTRIES, "territory_country_unknown",
                "An ONS country code is unknown or unsupported.",
                "Resolve the native country evidence; do not infer it from a postcode area.")
        territory, iso2, iso3, subdivision = COUNTRIES[country]
        if postcode_norm == "GIR0AA":
            territory = "SPECIAL"
    return {"excluded": False, "postcode_norm": postcode_norm,
            "postcode": None if postcode_norm is None else postcode_norm[:-3] + " " + postcode_norm[-3:],
            "territory": territory, "country_iso2": iso2, "country_iso3": iso3,
            "subdivision_code": subdivision}


def _route_cells(product, cells):
    if product == "onspd":
        return _territory(product, [_compact(cells[index]) for index in (0, 1, 2)], cells[16])
    return _territory(product, [_compact(cells[3], nullable=True)], cells[10])


def _month(value, *, nullable=False):
    if nullable and value == "":
        return None
    require(re.fullmatch(r"[0-9]{6}", value, re.ASCII) is not None,
            detail="An ONS directory date is not a calendar month.")
    try:
        date(int(value[:4]), int(value[4:]), 1)
    except ValueError:
        raise V4Error("schema_mismatch", "An ONS directory date is not a valid calendar month.",
                      "Restore the source month; no date is inferred.") from None
    return value


def _integer(value, *, nullable=False):
    if nullable and value == "":
        return None
    require(re.fullmatch(r"[0-9]{1,19}", value, re.ASCII) is not None,
            detail="An ONS integer is not a supported unsigned decimal value.")
    result = int(value)
    require(result <= 2**63 - 1, detail="An ONS integer exceeds the supported range.")
    return result


def _decimal(value):
    if value == "":
        return None
    require(re.fullmatch(r"-?[0-9]{1,3}(?:\.[0-9]{1,12})?", value, re.ASCII) is not None,
            detail="An ONS coordinate is not a supported plain decimal value.")
    return Decimal(value)


def _directory_fields(row):
    introduced = _month(row["dointr"])
    terminated = _month(row["doterm"], nullable=True)
    require(introduced is None or terminated is None or introduced <= terminated,
            "directory_lifetime_invalid", "An ONS directory lifetime is reversed.",
            "Review the source history dates.")
    require(row["gridind"] in ("1", "2", "3", "4", "5", "6", "8", "9"),
            detail="The ONS grid quality code is unsupported.")
    require(row["usrtypind"] in ("0", "1"), detail="The ONS user type code is unsupported.")
    east, north = (_integer(row[key], nullable=True) for key in ("east1m", "north1m"))
    require((east is None) == (north is None), "coordinate_pair_invalid",
            "An ONS grid coordinate pair is incomplete.", "Restore paired source coordinates.")
    grid_missing_reason = "source_blank" if east is None else None
    if row["gridind"] == "9":
        east = north = None
        grid_missing_reason = "grid_unavailable"
    if east is not None:
        require(0 <= east <= 700000 and 0 <= north <= 1300000,
                "coordinate_invalid", "An ONS grid point exceeds the supported GB delivery extent.",
                "Restore coordinates within the published national-grid extent.")
    lat, lon = (_decimal(row[key]) for key in ("lat", "long"))
    require((lat is None) == (lon is None), "coordinate_pair_invalid",
            "An ONS geographic coordinate pair is incomplete.", "Restore paired source coordinates.")
    geographic_missing_reason = "source_blank" if lat is None else None
    if lat == Decimal("99.999999"):
        require(lon == 0, "coordinate_invalid", "The ONS unavailable-coordinate sentinel is inconsistent.",
                "Restore the paired source sentinel.")
        lat = lon = None
        geographic_missing_reason = "source_sentinel"
    if lat is not None:
        require(-90 <= lat <= 90 and -180 <= lon <= 180, "coordinate_invalid",
                "An ONS coordinate is outside its declared CRS range.", "Restore valid coordinates.")
    return {"introduced_ym": introduced, "terminated_ym": terminated,
            "easting": east, "northing": north, "grid_quality": row["gridind"],
            "grid_missing_reason": grid_missing_reason,
            "lat": None if lat is None else str(lat), "lon": None if lon is None else str(lon),
            "geographic_missing_reason": geographic_missing_reason,
            "user_type": "small_user" if row["usrtypind"] == "0" else "large_user"}


def parse_row(product, row):
    """Decode only supported semantics; other native geography cells stay opaque."""
    expected_release(product)
    header = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
    require(isinstance(row, dict) and set(row) == set(header)
            and all(isinstance(value, str) for value in row.values()),
            detail="The native ONS record does not match the audited text fields.")
    typed = _route_cells(product, [row[key] for key in header])
    if typed["excluded"]:
        return typed
    if product == "onspd":
        typed.update(_directory_fields(row))
        if typed["territory"] in ("GG", "JE", "IM"):
            require(row["east1m"] == row["north1m"] == "" and typed["lat"] is None,
                    "coordinate_invalid", "The audited ONSPD source supplies no Crown Dependency coordinates.",
                    "Restore its blank grid and unavailable geographic coordinates.")
    else:
        uprn = _integer(row["UPRN"])
        require(1 <= uprn <= 999999999999, detail="The NSUL UPRN is outside its documented range.")
        typed.update(uprn=uprn, postcode_missing_reason=(
            "absent_from_code_point_open" if typed["postcode_norm"] is None else None))
    return typed


def read_rows(stream, *, product, member, release):
    """Yield (logical row, native cells or None, typed cells), one bounded line at a time.

    The caller must preserve member + logical row as evidence identity. Excluded
    rows yield only an exclusion marker; even generator locals discard payloads.
    This narrow reader supports single-line CSV records up to 8192 bytes.
    """
    require(release == expected_release(product), "unsupported_source_release",
            "The ONS release metadata is not the audited contract.", "Select the reviewed publication and input vintages.")
    header = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
    members = ONSPD_MEMBERS if product == "onspd" else NSUL_MEMBERS
    require(member in members, "source_roster_mismatch", "The ONS member is not a supported native data member.",
            "Select an audited permitted member; the mixed UK and BT members are not supported.")
    number = 0
    try:
        while True:
            raw = stream.readline(MAX_RECORD_BYTES + 1)
            require(isinstance(raw, bytes), detail="The native ONS reader requires a binary stream.")
            if not raw:
                require(number > 0, detail="The native ONS header is missing.")
                return
            require(len(raw) <= MAX_RECORD_BYTES, detail="A native ONS record exceeds the supported byte limit.")
            if number == 0:
                require(raw.startswith(b"\xef\xbb\xbf") == (product == "nsul"),
                        detail="The native ONS header has an unexpected byte-order mark.")
            line = raw.decode("utf-8-sig" if number == 0 else "utf-8")
            cells = next(csv.reader([line], strict=True))
            if number == 0:
                require(tuple(cells) == header, detail="The native ONS header does not match the audited column order.")
            else:
                require(len(cells) == len(header), detail="A native ONS record has the wrong number of fields.")
                typed = _route_cells(product, cells)
                if typed["excluded"]:
                    native = None
                else:
                    native = dict(zip(header, cells))
                    typed = parse_row(product, native)
                del raw, line, cells
                yield number, native, typed
            number += 1
    except (csv.Error, UnicodeError, OSError):
        raise V4Error("schema_mismatch", "The native ONS member cannot be decoded under the supported CSV contract.",
                      "Restore its immutable UTF-8 bytes and audited schema.") from None
