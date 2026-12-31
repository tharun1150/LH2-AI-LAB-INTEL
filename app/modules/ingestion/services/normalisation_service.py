from typing import Optional
from urllib.parse import urlsplit, urlunsplit


def normalize_source_row_id(value: Optional[str]) -> str:
    return (value or "").strip()


def normalize_company_name(value: Optional[str]) -> str:
    """Trim surrounding whitespace while preserving meaningful casing and internal spacing."""
    return (value or "").strip()


def normalize_optional_text(value: Optional[str]) -> str:
    return (value or "").strip()


def normalize_website(value: Optional[str]) -> str:
    """Standardize scheme/host casing and strip trailing slash on bare root paths."""
    raw = (value or "").strip()
    if not raw:
        return ""

    candidate = raw if "://" in raw else f"https://{raw}"
    parts = urlsplit(candidate)
    scheme = parts.scheme.lower()
    netloc = parts.netloc.lower()
    path = parts.path or ""

    if path == "/":
        path = ""
    elif path.endswith("/"):
        path = path.rstrip("/")

    return urlunsplit((scheme, netloc, path, parts.query, ""))


def extract_domain(normalized_website: str) -> Optional[str]:
    if not normalized_website:
        return None
    parts = urlsplit(normalized_website)
    hostname = parts.hostname
    if not hostname:
        return None
    host = hostname.lower()
    if host.startswith("www."):
        host = host[4:]
    return host or None
