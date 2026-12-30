"""Reusable, pure cleaning and parsing functions for Silver layer ETL."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Optional

from config.settings import BRAZIL_STATES, VALID_ORDER_STATUSES, VALID_PAYMENT_TYPES

_TIMESTAMP_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%d",
)
_WHITESPACE_RE = re.compile(r"\s+")
_NON_DIGIT_RE = re.compile(r"\D+")


def clean_str(value: object, lowercase: bool = False, default: Optional[str] = None) -> Optional[str]:
    """Strip whitespace and collapse internal spaces; return default when blank."""
    if value is None:
        return default
    text = _WHITESPACE_RE.sub(" ", str(value).strip())
    if not text:
        return default
    return text.lower() if lowercase else text


def clean_id(value: object) -> Optional[str]:
    """Normalize hex/string identifiers; return None if missing."""
    return clean_str(value, lowercase=True, default=None)


def clean_zip(value: object) -> Optional[str]:
    """Normalize Brazilian 5-digit zip code prefix with leading zero padding."""
    text = clean_str(value)
    if text is None:
        return None
    digits = _NON_DIGIT_RE.sub("", text)
    if not digits:
        return None
    return digits[:5].zfill(5)


def clean_state(value: object) -> Optional[str]:
    """Validate 2-letter Brazilian UF state code."""
    text = clean_str(value)
    if text is None:
        return None
    code = text.upper()
    return code if code in BRAZIL_STATES else None


def parse_timestamp(value: object) -> Optional[datetime]:
    """Parse common ISO/Olist timestamp strings into naive datetime."""
    text = clean_str(value)
    if text is None:
        return None
    for fmt in _TIMESTAMP_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def format_timestamp(dt: Optional[datetime]) -> Optional[str]:
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt is not None else None


def parse_int(value: object, min_value: Optional[int] = None, max_value: Optional[int] = None) -> Optional[int]:
    """Parse integer strings (including '3.0') with optional inclusive range checks."""
    text = clean_str(value)
    if text is None:
        return None
    try:
        num = int(float(text))
    except ValueError:
        return None
    if min_value is not None and num < min_value:
        return None
    if max_value is not None and num > max_value:
        return None
    return num


def parse_float(value: object, min_value: Optional[float] = None, max_value: Optional[float] = None) -> Optional[float]:
    """Parse float/decimal strings with optional inclusive range checks."""
    text = clean_str(value)
    if text is None:
        return None
    try:
        num = float(text)
    except ValueError:
        return None
    if min_value is not None and num < min_value:
        return None
    if max_value is not None and num > max_value:
        return None
    return round(num, 6)


def clean_order_status(value: object) -> Optional[str]:
    status = clean_str(value, lowercase=True)
    return status if status in VALID_ORDER_STATUSES else None


def clean_payment_type(value: object) -> Optional[str]:
    ptype = clean_str(value, lowercase=True)
    return ptype if ptype in VALID_PAYMENT_TYPES else None


def compute_delivery_metrics(
    purchase_dt: Optional[datetime],
    delivered_dt: Optional[datetime],
    estimated_dt: Optional[datetime],
) -> tuple[Optional[float], bool]:
    """Return (delivery_time_days, is_late_delivery)."""
    if purchase_dt is None or delivered_dt is None:
        return None, False
    delta_days = round((delivered_dt - purchase_dt).total_seconds() / 86400.0, 2)
    if delta_days < 0:
        return None, False
    is_late = bool(estimated_dt is not None and delivered_dt > estimated_dt)
    return delta_days, is_late
