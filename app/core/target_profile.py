from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, Optional, Union

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.company_intelligence import TargetProfileModel, TargetProfileVersionModel

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_STOPWORDS = {
    "about", "after", "also", "been", "being", "builds", "building", "company",
    "companies", "evidence", "good", "have", "into", "makes", "more", "most",
    "must", "not", "only", "other", "our", "shows", "such", "that", "their",
    "them", "these", "this", "useful", "what", "when", "with", "without", "your",
}


@dataclass(frozen=True)
class EvaluationCriterion:
    key: str
    name: str
    description: str
    weight: int  # percentage weights summing to 100
    keywords: tuple[str, ...] = ()


@dataclass(frozen=True)
class FitDecisionRules:
    fit_min_score: int = 70
    partial_fit_min_score: int = 40
    min_confidence_for_fit: float = 0.65
    min_criteria_covered: int = 2
    min_independent_origins: int = 1
    require_browser_verification: bool = True


@dataclass(frozen=True)
class FreshnessRules:
    official_website_max_days: int = 730
    careers_page_max_days: int = 365
    independent_news_max_days: int = 180
    press_release_max_days: int = 180


@dataclass(frozen=True)
class TargetProfile:
    """Immutable configurable target profile (never hardcoded as LH2 policy)."""

    profile_version: int
    name: str
    description: str
    criteria: tuple[EvaluationCriterion, ...]
    decision_rules: FitDecisionRules
    freshness_rules: FreshnessRules
    custom_requirements: str = ""
    custom_keywords: tuple[str, ...] = ()

    def weights_dict(self) -> dict[str, int]:
        return {c.key: c.weight for c in self.criteria}

    def to_prompt_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "profile_version": self.profile_version,
            "name": self.name,
            "description": self.description,
            "criteria": [
                {
                    "key": c.key,
                    "name": c.name,
                    "description": c.description,
                    "weight": c.weight,
                }
                for c in self.criteria
            ],
            "decision_rules": {
                "fit": f"weighted_score >= {self.decision_rules.fit_min_score} with confidence >= {self.decision_rules.min_confidence_for_fit}",
                "partial_fit": f"{self.decision_rules.partial_fit_min_score} <= weighted_score < {self.decision_rules.fit_min_score}",
                "not_fit": f"weighted_score < {self.decision_rules.partial_fit_min_score}",
                "needs_review": "partial/ambiguous coverage or low confidence",
                "insufficient_data": "failed evidence sufficiency gate",
            },
        }
        if self.custom_requirements:
            payload["user_requirements"] = self.custom_requirements
        return payload


DEFAULT_TARGET_PROFILE = TargetProfile(
    profile_version=1,
    name="B2B Enterprise AI & Frontier Labs",
    description=(
        "Configurable example target profile evaluating companies building core AI models, "
        "applied enterprise AI products, or AI infrastructure with observable public traction."
    ),
    criteria=(
        EvaluationCriterion(
            key="core_ai_product",
            name="Core AI Product or Research",
            description="Primary product, platform, foundation model, or research in AI/ML.",
            weight=35,
            keywords=("ai", "artificial intelligence", "llm", "foundation model", "machine learning", "neural", "model", "generative"),
        ),
        EvaluationCriterion(
            key="b2b_enterprise_readiness",
            name="B2B & Enterprise Readiness",
            description="Enterprise solutions, commercial APIs, security/compliance, or B2B deployments.",
            weight=25,
            keywords=("enterprise", "api", "b2b", "platform", "soc 2", "sla", "developer", "customer", "deployment"),
        ),
        EvaluationCriterion(
            key="technical_depth",
            name="Technical Depth & Research Signals",
            description="Research publications, technical documentation, benchmarks, or ML engineering hiring.",
            weight=20,
            keywords=("research", "paper", "benchmark", "documentation", "docs", "sdk", "architecture", "engineering", "careers"),
        ),
        EvaluationCriterion(
            key="market_traction",
            name="Independent Market & News Signals",
            description="Independent news coverage, partnerships, enterprise customers, or funding announcements.",
            weight=20,
            keywords=("funding", "partnership", "raised", "launch", "announces", "series", "valuation", "customers", "growth"),
        ),
    ),
    decision_rules=FitDecisionRules(),
    freshness_rules=FreshnessRules(),
)


def _resolve_requirements_path(requirements_path: Optional[Union[str, Path]]) -> Path:
    raw = requirements_path or get_settings().company_requirements_path
    p = Path(raw)
    return p if p.is_absolute() else _PROJECT_ROOT / p


def load_company_requirements(
    requirements_path: Optional[Union[str, Path]] = None,
) -> tuple[Optional[str], str, tuple[str, ...]]:
    """Load user-edited requirements text, optional profile name, and keywords from .txt."""
    path = _resolve_requirements_path(requirements_path)
    if not path.is_file():
        return None, "", ()

    profile_name: Optional[str] = None
    active_lines: list[str] = []
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.lower().startswith("profile name:"):
            candidate = stripped.split(":", 1)[1].strip()
            if candidate:
                profile_name = candidate
            continue
        active_lines.append(stripped)

    body = "\n".join(active_lines).strip()
    tokens = re.findall(r"[a-z0-9]{4,}", body.lower())
    keywords = tuple(dict.fromkeys(tok for tok in tokens if tok not in _STOPWORDS))
    return profile_name, body, keywords[:40]


def get_target_profile(
    profile_version: int = 1,
    *,
    requirements_path: Optional[Union[str, Path]] = None,
) -> TargetProfile:
    custom_name, custom_body, custom_keywords = load_company_requirements(requirements_path)
    return TargetProfile(
        profile_version=profile_version,
        name=custom_name or DEFAULT_TARGET_PROFILE.name,
        description=DEFAULT_TARGET_PROFILE.description,
        criteria=DEFAULT_TARGET_PROFILE.criteria,
        decision_rules=DEFAULT_TARGET_PROFILE.decision_rules,
        freshness_rules=DEFAULT_TARGET_PROFILE.freshness_rules,
        custom_requirements=custom_body,
        custom_keywords=custom_keywords,
    )


async def ensure_target_profile_persisted(
    session: AsyncSession, profile: TargetProfile
) -> None:
    """Persist immutable target_profiles and target_profile_versions snapshot in PostgreSQL."""
    existing_prof = (
        await session.execute(
            select(TargetProfileModel).where(TargetProfileModel.name == profile.name)
        )
    ).scalar_one_or_none()
    if existing_prof is None:
        existing_prof = TargetProfileModel(
            name=profile.name,
            active_version=profile.profile_version,
        )
        session.add(existing_prof)
        await session.flush()

    existing_ver = (
        await session.execute(
            select(TargetProfileVersionModel).where(
                TargetProfileVersionModel.profile_id == existing_prof.id,
                TargetProfileVersionModel.version == profile.profile_version,
            )
        )
    ).scalar_one_or_none()
    if existing_ver is None:
        session.add(
            TargetProfileVersionModel(
                profile_id=existing_prof.id,
                version=profile.profile_version,
                description=profile.description,
                criteria=[
                    {"key": c.key, "name": c.name, "description": c.description}
                    for c in profile.criteria
                ],
                weights=profile.weights_dict(),
                thresholds={
                    "fit_min_score": profile.decision_rules.fit_min_score,
                    "partial_fit_min_score": profile.decision_rules.partial_fit_min_score,
                    "min_confidence_for_fit": profile.decision_rules.min_confidence_for_fit,
                },
                freshness_rules={
                    "official_website_max_days": profile.freshness_rules.official_website_max_days,
                    "careers_page_max_days": profile.freshness_rules.careers_page_max_days,
                    "independent_news_max_days": profile.freshness_rules.independent_news_max_days,
                    "press_release_max_days": profile.freshness_rules.press_release_max_days,
                },
                evidence_requirements={
                    "min_criteria_covered": profile.decision_rules.min_criteria_covered,
                    "min_independent_origins": profile.decision_rules.min_independent_origins,
                    "require_browser_verification": profile.decision_rules.require_browser_verification,
                    "custom_requirements": profile.custom_requirements,
                },
            )
        )
        await session.flush()
