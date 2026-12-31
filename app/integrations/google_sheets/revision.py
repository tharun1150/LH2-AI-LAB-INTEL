from dataclasses import dataclass
from typing import Any, Optional

from app.integrations.google_sheets.client import call_with_retry


@dataclass(frozen=True)
class DriveRevisionMarker:
    version: Optional[str] = None
    modified_time: Optional[str] = None
    head_revision_id: Optional[str] = None

    def token(self) -> Optional[str]:
        """Return a deterministic marker only when Drive provided real revision metadata."""
        if not (self.version or self.modified_time or self.head_revision_id):
            return None
        return "|".join(
            [
                self.version or "",
                self.modified_time or "",
                self.head_revision_id or "",
            ]
        )


def parse_drive_version(token: Optional[str]) -> Optional[int]:
    """Extract numeric Drive files.version from a composite token if present."""
    if not token:
        return None
    first = token.split("|", 1)[0].strip()
    if not first:
        return None
    try:
        return int(first)
    except ValueError:
        return None


def capture_drive_revision(
    drive_service: Any,
    spreadsheet_id: str,
    *,
    max_retries: int = 3,
) -> DriveRevisionMarker:
    """Capture Google Drive metadata marker before or after a spreadsheet read."""

    def _call() -> dict[str, Any]:
        return (
            drive_service.files()
            .get(
                fileId=spreadsheet_id,
                fields="id,version,modifiedTime,headRevisionId",
                supportsAllDrives=True,
            )
            .execute()
        )

    meta = call_with_retry(_call, max_retries=max_retries)
    return DriveRevisionMarker(
        version=str(meta["version"]) if meta.get("version") is not None else None,
        modified_time=meta.get("modifiedTime"),
        head_revision_id=meta.get("headRevisionId"),
    )
