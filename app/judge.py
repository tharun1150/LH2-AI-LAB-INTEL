import json
from dataclasses import dataclass
from typing import Any, Literal, Optional, Protocol

import httpx
from pydantic import BaseModel, Field

from app.core.target_profile import get_target_profile

PROMPT_VERSION = "v2.0"


class AmbiguousLLMTimeoutError(Exception):
    """Raised when an external LLM call times out after dispatch (billing/result unknown)."""


class PermanentLLMError(Exception):
    """Raised when an LLM call fails definitively before execution (e.g. missing key / 4xx)."""


class CompanyVerdict(BaseModel):
    is_ai_lab: bool
    fit: Optional[Literal["fit", "partial_fit", "not_fit", "insufficient_data"]] = None
    fit_score: int = Field(..., ge=0, le=100)
    category: Literal["frontier_lab", "applied_ai", "ai_infra", "adjacent", "not_ai"]
    confidence: Literal["low", "medium", "high"]
    summary: str = Field(..., min_length=1, max_length=1000)
    reasoning: Optional[str] = Field(default=None, max_length=4000)
    criterion_assessments: list[dict[str, Any]] = Field(default_factory=list)
    missing_information: list[str] = Field(default_factory=list, max_length=12)
    follow_up_question: Optional[str] = Field(default=None, max_length=500)
    key_signals: list[str] = Field(default_factory=list, max_length=8)
    risks: list[str] = Field(default_factory=list, max_length=8)
    evidence_urls: list[str] = Field(default_factory=list, max_length=10)

    def resolved_fit(self) -> str:
        if self.fit is not None:
            return self.fit
        if self.fit_score >= 70:
            return "fit"
        if self.fit_score >= 40:
            return "partial_fit"
        return "not_fit"

    def resolved_reasoning(self) -> str:
        return self.reasoning or self.summary


@dataclass(frozen=True)
class LLMCallResult:
    provider_name: str
    provider_model: str
    provider_request_id: Optional[str]
    raw_response: dict[str, Any]


class CompanyJudge(Protocol):
    provider_name: str
    provider_model: str

    async def evaluate(
        self,
        *,
        company_name: str,
        website: str,
        evidence_snapshot: dict[str, Any],
        profile_version: int,
    ) -> LLMCallResult: ...


def build_judge_prompt(
    *,
    company_name: str,
    website: str,
    evidence_snapshot: dict[str, Any],
    profile_version: int,
    max_chars: int = 16000,
) -> str:
    profile = get_target_profile(profile_version)
    profile_json = json.dumps(profile.to_prompt_dict(), ensure_ascii=False)
    evidence_json = json.dumps(evidence_snapshot, ensure_ascii=False)[:max_chars]
    return (
        f"You are an analyst for LH2 AI Labs (prompt_version={PROMPT_VERSION}).\n"
        "Evaluate this company strictly against the Target Profile below using ONLY the provided evidence.\n"
        f"Target Profile:\n{profile_json}\n\n"
        "Return ONLY valid JSON matching this schema:\n"
        "{"
        '"is_ai_lab": boolean, '
        '"fit": "fit"|"partial_fit"|"not_fit"|"insufficient_data", '
        '"fit_score": integer 0-100, '
        '"category": "frontier_lab"|"applied_ai"|"ai_infra"|"adjacent"|"not_ai", '
        '"confidence": "low"|"medium"|"high", '
        '"summary": string, '
        '"reasoning": string, '
        '"criterion_assessments": [{"criterion": string, "score": integer, "note": string}], '
        '"missing_information": string[], '
        '"follow_up_question": string, '
        '"key_signals": string[], '
        '"risks": string[], '
        '"evidence_urls": string[]'
        "}\n\n"
        f"Company: {company_name}\n"
        f"Website: {website}\n"
        f"Evidence:\n{evidence_json}"
    )


def parse_verdict_from_raw(raw_response: dict[str, Any]) -> CompanyVerdict:
    """Extract and strictly validate CompanyVerdict JSON from a Gemini API response."""
    candidates = raw_response.get("candidates") or []
    if not candidates:
        raise ValueError("LLM response contained no candidates")
    parts = candidates[0].get("content", {}).get("parts") or []
    if not parts or "text" not in parts[0]:
        raise ValueError("LLM response contained no text content")

    raw_text = str(parts[0]["text"]).strip()
    if raw_text.startswith("```"):
        raw_text = raw_text.strip("`").strip()
        if raw_text.lower().startswith("json"):
            raw_text = raw_text[4:].strip()
    parsed = json.loads(raw_text)
    return CompanyVerdict.model_validate(parsed)


class GeminiJudge:
    """Evaluates company evidence via the Gemini REST API (no heavy SDK required)."""

    provider_name = "gemini"

    def __init__(
        self,
        *,
        api_key: Optional[str],
        model: str = "gemini-2.5-flash",
        timeout_seconds: int = 60,
        max_evidence_chars: int = 16000,
    ) -> None:
        self._api_key = api_key
        self.provider_model = model
        self._timeout_seconds = timeout_seconds
        self._max_evidence_chars = max_evidence_chars

    async def evaluate(
        self,
        *,
        company_name: str,
        website: str,
        evidence_snapshot: dict[str, Any],
        profile_version: int,
    ) -> LLMCallResult:
        if not self._api_key:
            raise PermanentLLMError("GEMINI_API_KEY is not configured")

        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.provider_model}:generateContent"
        )
        prompt = build_judge_prompt(
            company_name=company_name,
            website=website,
            evidence_snapshot=evidence_snapshot,
            profile_version=profile_version,
            max_chars=self._max_evidence_chars,
        )
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
            },
        }
        try:
            async with httpx.AsyncClient(timeout=self._timeout_seconds) as client:
                resp = await client.post(
                    url,
                    params={"key": self._api_key},
                    json=body,
                )
        except httpx.TimeoutException as exc:
            raise AmbiguousLLMTimeoutError(f"Gemini request timed out: {exc}") from exc

        if resp.status_code >= 500:
            raise AmbiguousLLMTimeoutError(
                f"Gemini returned ambiguous server error HTTP {resp.status_code}"
            )
        if resp.status_code >= 400:
            raise PermanentLLMError(
                f"Gemini rejected request HTTP {resp.status_code}: {resp.text[:300]}"
            )

        data = resp.json()
        request_id = resp.headers.get("x-request-id") or data.get("responseId")
        return LLMCallResult(
            provider_name=self.provider_name,
            provider_model=self.provider_model,
            provider_request_id=request_id,
            raw_response=data,
        )
