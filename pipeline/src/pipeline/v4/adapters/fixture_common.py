"""Strict scalar decoding for the invented r1 CSV contract only."""
from datetime import datetime
from decimal import Decimal, InvalidOperation
import re

from ..errors import require
from ..identity import POSTCODE


def integer(value, *, nullable=False):
    if nullable and value == "":
        return None
    require(isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]*)", value, re.ASCII) is not None,
            "schema_mismatch", "A fixture integer is invalid.", "Restore the declared fixture schema.")
    result = int(value)
    require(result <= 9223372036854775807)
    return result


def decimal(value, *, nullable=False):
    if nullable and value == "":
        return None
    try:
        result = Decimal(value)
    except (InvalidOperation, ValueError):
        require(False)
    require(result.is_finite())
    return str(result)


def month(value, *, nullable=False):
    if nullable and value == "":
        return None
    require(re.fullmatch(r"[0-9]{6}", value, re.ASCII) is not None)
    try:
        datetime.strptime(value, "%Y%m")
    except ValueError:
        require(False, detail="A fixture month is invalid.")
    return value


def postcode(value):
    require(isinstance(value, str) and len(value.encode("utf-8")) <= 32 and
            re.fullmatch(r"[A-Za-z0-9 ]+", value, re.ASCII) is not None,
            "invalid_format", "A fixture postcode is invalid.", "Restore valid ASCII postcode fields.")
    result = value.replace(" ", "").upper()
    require(POSTCODE.fullmatch(result) is not None, "invalid_format", "A fixture postcode is invalid.", "Restore valid postcode fields.")
    return result


def exact(row, fields):
    require(set(row) == set(fields.split()), detail="The fixture header does not match its typed adapter.")
