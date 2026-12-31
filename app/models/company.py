import uuid
from typing import Optional

from sqlalchemy import CheckConstraint, Index, String, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.database.base import Base, TimestampMixin


class Company(Base, TimestampMixin):
    __tablename__ = "companies"
    __table_args__ = (
        CheckConstraint(
            "identity_status IN ('resolved', 'pending', 'ambiguous')",
            name="identity_status",
        ),
        # Intentionally non-unique: domains can be shared or reused across companies.
        Index(
            "idx_companies_primary_domain",
            "primary_domain",
            postgresql_where=text("primary_domain IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    canonical_name: Mapped[str] = mapped_column(String(255), nullable=False)
    primary_domain: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    identity_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="resolved", server_default="resolved"
    )
