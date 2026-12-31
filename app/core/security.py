import hashlib
import hmac
import secrets
from typing import Optional

from fastapi import Header, HTTPException, status

from app.core.config import get_settings


def generate_channel_token() -> str:
    return secrets.token_urlsafe(32)


def hash_channel_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def verify_channel_token(provided_token: Optional[str], stored_hash: str) -> bool:
    if not provided_token or not stored_hash:
        return False
    candidate_hash = hash_channel_token(provided_token)
    return hmac.compare_digest(candidate_hash, stored_hash)


def require_admin_api_key(
    x_admin_api_key: Optional[str] = Header(default=None, alias="X-Admin-API-Key"),
) -> None:
    expected = get_settings().admin_api_key
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Admin API key is not configured",
        )
    if not x_admin_api_key or not hmac.compare_digest(x_admin_api_key, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid admin API key",
        )


def require_dashboard_read_access(
    x_admin_api_key: Optional[str] = Header(default=None, alias="X-Admin-API-Key"),
) -> None:
    """Allow unauthenticated read-only dashboard access only when DASHBOARD_PUBLIC_READ=true."""
    if get_settings().dashboard_public_read:
        return
    require_admin_api_key(x_admin_api_key=x_admin_api_key)
