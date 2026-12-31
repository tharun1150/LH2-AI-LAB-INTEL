import json
import time
from typing import Any, Callable, Optional, TypeVar

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.core.metrics import metrics

logger = get_logger(__name__)
T = TypeVar("T")

GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]

GOOGLE_WRITE_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive.metadata.readonly",
]

TRANSIENT_HTTP_STATUSES = {429, 500, 502, 503, 504}


class GoogleIntegrationError(Exception):
    """Base exception for Google Sheets / Drive integration errors."""


class TransientGoogleAPIError(GoogleIntegrationError):
    def __init__(self, message: str, *, retry_after_seconds: Optional[float] = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class PermanentGoogleAPIError(GoogleIntegrationError):
    pass


class SnapshotSchemaError(PermanentGoogleAPIError):
    pass


class SnapshotConsistencyError(TransientGoogleAPIError):
    pass


def parse_retry_after(error: HttpError) -> Optional[float]:
    resp = getattr(error, "resp", None)
    if not resp:
        return None
    raw = resp.get("retry-after") or resp.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        return None


def call_with_retry(
    operation: Callable[[], T],
    *,
    max_retries: int = 3,
    base_delay_seconds: float = 1.0,
    max_delay_seconds: float = 30.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> T:
    attempt = 0
    while True:
        try:
            return operation()
        except HttpError as exc:
            status_code = getattr(exc.resp, "status", None)
            retry_after = parse_retry_after(exc)
            metrics.inc_sheets_errors()
            if status_code not in TRANSIENT_HTTP_STATUSES or attempt >= max_retries:
                if status_code in TRANSIENT_HTTP_STATUSES:
                    raise TransientGoogleAPIError(
                        f"Google API transient failure (HTTP {status_code}): {exc}",
                        retry_after_seconds=retry_after,
                    ) from exc
                raise PermanentGoogleAPIError(
                    f"Google API failure (HTTP {status_code}): {exc}"
                ) from exc

            delay = (
                retry_after
                if retry_after is not None
                else min(max_delay_seconds, base_delay_seconds * (2**attempt))
            )
            logger.warning(
                "Retrying transient Google API error",
                extra={"status_code": status_code, "attempt": attempt + 1, "delay_s": delay},
            )
            sleep_fn(delay)
            attempt += 1


class GoogleClientFactory:
    """Builds Google Sheets v4 and Drive v3 clients from JSON env credentials."""

    def __init__(self, settings: Optional[Settings] = None) -> None:
        self._settings = settings or get_settings()
        self._credentials: Optional[service_account.Credentials] = None
        self._write_credentials: Optional[service_account.Credentials] = None

    def _get_credentials(self, *, write: bool = False) -> service_account.Credentials:
        if not write and self._credentials is not None:
            return self._credentials
        if write and self._write_credentials is not None:
            return self._write_credentials
        raw_json = self._settings.google_service_account_json
        if not raw_json:
            raise PermanentGoogleAPIError("GOOGLE_SERVICE_ACCOUNT_JSON is not configured")
        try:
            info = json.loads(raw_json)
        except json.JSONDecodeError as exc:
            raise PermanentGoogleAPIError(
                "GOOGLE_SERVICE_ACCOUNT_JSON is not valid JSON"
            ) from exc
        scopes = GOOGLE_WRITE_SCOPES if write else GOOGLE_SCOPES
        creds = service_account.Credentials.from_service_account_info(info, scopes=scopes)
        if write:
            self._write_credentials = creds
        else:
            self._credentials = creds
        return creds

    def build_sheets_service(self) -> Any:
        return build("sheets", "v4", credentials=self._get_credentials(write=False), cache_discovery=False)

    def build_sheets_writer_service(self) -> Any:
        return build("sheets", "v4", credentials=self._get_credentials(write=True), cache_discovery=False)

    def build_drive_service(self) -> Any:
        return build("drive", "v3", credentials=self._get_credentials(write=False), cache_discovery=False)
