from datetime import datetime, timezone
from typing import Any

from sqlalchemy import DateTime, MetaData, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def sanitize_pg_text(value: str) -> str:
    """Strip NUL bytes and unpaired UTF-16 surrogates rejected by PostgreSQL TEXT/JSONB."""
    return (
        value.replace("\x00", "")
        .encode("utf-8", errors="ignore")
        .decode("utf-8", errors="ignore")
    )


def sanitize_pg_json(obj: Any) -> Any:
    """Recursively sanitize nested JSON structures before persisting into PostgreSQL JSONB."""
    if isinstance(obj, str):
        return sanitize_pg_text(obj)
    if isinstance(obj, list):
        return [sanitize_pg_json(item) for item in obj]
    if isinstance(obj, tuple):
        return [sanitize_pg_json(item) for item in obj]
    if isinstance(obj, dict):
        return {
            (sanitize_pg_text(k) if isinstance(k, str) else k): sanitize_pg_json(v)
            for k, v in obj.items()
        }
    return obj


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=func.now(),
    )
