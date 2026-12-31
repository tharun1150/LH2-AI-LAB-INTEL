from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EvaluationCriterion:
    key: str
    name: str
    description: str
    weight: int  # percentage weights summing to 100


@dataclass(frozen=True)
class FitDecisionRules:
    fit_min_score: int = 70
    partial_fit_min_score: int = 40
    min_evidence_items: int = 1


@dataclass(frozen=True)
class TargetProfile:
    """Configurable target-company profile (versioned; do not treat as hardcoded LH2 policy)."""

    profile_version: int
    name: str
    description: str
    criteria: tuple[EvaluationCriterion, ...]
    decision_rules: FitDecisionRules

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
                "fit": f"fit_score >= {self.decision_rules.fit_min_score}",
                "partial_fit": (
                    f"{self.decision_rules.partial_fit_min_score} <= fit_score "
                    f"< {self.decision_rules.fit_min_score}"
                ),
                "not_fit": f"fit_score < {self.decision_rules.partial_fit_min_score}",
                "insufficient_data": "no quality evidence available",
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
            description="Clear primary product, platform, or research focus on AI/ML capabilities.",
            weight=35,
        ),
        EvaluationCriterion(
            key="b2b_enterprise_readiness",
            name="B2B & Enterprise Readiness",
            description="Evidence of enterprise offerings, APIs, developer platforms, or commercial deployment.",
            weight=25,
        ),
        EvaluationCriterion(
            key="technical_depth",
            name="Technical Depth & Research Signals",
            description="Original models, research publications, engineering hiring, or technical differentiation.",
            weight=20,
        ),
        EvaluationCriterion(
            key="market_traction",
            name="Independent Market & News Signals",
            description="Recent third-party news coverage, partnerships, adoption, or funding signals.",
            weight=20,
        ),
    ),
    decision_rules=FitDecisionRules(
        fit_min_score=70,
        partial_fit_min_score=40,
        min_evidence_items=1,
    ),
)


def get_target_profile(profile_version: int = 1) -> TargetProfile:
    if profile_version == DEFAULT_TARGET_PROFILE.profile_version:
        return DEFAULT_TARGET_PROFILE
    # Keep profile version explicit even when evaluating under a bumped version override.
    return TargetProfile(
        profile_version=profile_version,
        name=DEFAULT_TARGET_PROFILE.name,
        description=DEFAULT_TARGET_PROFILE.description,
        criteria=DEFAULT_TARGET_PROFILE.criteria,
        decision_rules=DEFAULT_TARGET_PROFILE.decision_rules,
    )
