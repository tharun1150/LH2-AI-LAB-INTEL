from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.company_intelligence import TargetProfileModel, TargetProfileVersionModel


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

    def weights_dict(self) -> dict[str, int]:
        return {c.key: c.weight for c in self.criteria}

    def to_prompt_dict(self) -> dict[str, Any]:
        return {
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


def get_target_profile(profile_version: int = 1) -> TargetProfile:
    if profile_version == DEFAULT_TARGET_PROFILE.profile_version:
        return DEFAULT_TARGET_PROFILE
    return TargetProfile(
        profile_version=profile_version,
        name=DEFAULT_TARGET_PROFILE.name,
        description=DEFAULT_TARGET_PROFILE.description,
        criteria=DEFAULT_TARGET_PROFILE.criteria,
        decision_rules=DEFAULT_TARGET_PROFILE.decision_rules,
        freshness_rules=DEFAULT_TARGET_PROFILE.freshness_rules,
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
                },
            )
        )
        await session.flush()
