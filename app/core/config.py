from functools import lru_cache
from typing import Optional

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "LH2 AI Lab Intel"
    environment: str = "development"
    port: int = 8000
    log_level: str = "INFO"

    # PostgreSQL / Neon
    database_url: Optional[str] = None
    db_pool_size: int = Field(default=5, ge=1)
    db_max_overflow: int = Field(default=10, ge=0)
    db_echo: bool = False

    # Google Cloud / Sheets / Drive
    google_service_account_json: Optional[str] = None
    google_sheet_id: Optional[str] = None
    google_sheets_worksheet: str = "Sheet1"
    google_sheets_range: str = "A:E"
    google_sheets_api_timeout_seconds: int = Field(default=30, ge=1)
    google_sheets_max_retries: int = Field(default=3, ge=0)
    google_drive_webhook_url: Optional[str] = None

    # API Security
    admin_api_key: Optional[str] = None
    dashboard_public_read: bool = False

    # Single-container auto-execution (enabled in Render Docker image; disabled in Compose/tests)
    enable_embedded_workers: bool = False
    embedded_worker_poll_seconds: float = Field(default=15.0, gt=0)
    embedded_worker_max_jobs_per_cycle: int = Field(default=25, ge=1, le=100)

    # Ingestion / Reconciliation tuning
    ingestion_debounce_seconds: int = Field(default=10, ge=0)
    ingestion_max_debounce_seconds: int = Field(default=60, ge=0)
    ingestion_safety_scan_interval_seconds: int = Field(default=1800, ge=10)
    ingestion_worker_poll_interval_seconds: float = Field(default=2.0, gt=0)
    ingestion_outbox_poll_interval_seconds: float = Field(default=2.0, gt=0)
    ingestion_lease_seconds: int = Field(default=300, ge=10)
    ingestion_max_attempts: int = Field(default=5, ge=1)
    ingestion_backoff_base_seconds: int = Field(default=5, ge=1)
    ingestion_backoff_max_seconds: int = Field(default=300, ge=1)
    ingestion_max_revision_retries: int = Field(default=3, ge=1)
    ingestion_missing_confirmation_threshold: int = Field(default=2, ge=1)
    ingestion_allow_empty_snapshot_deletions: bool = False
    ingestion_min_rows_for_drop_anomaly: int = Field(default=10, ge=1)
    ingestion_max_missing_drop_ratio: float = Field(default=0.30, gt=0.0, le=1.0)
    ingestion_max_invalid_spike_ratio: float = Field(default=0.25, gt=0.0, le=1.0)
    ingestion_max_duplicate_spike_count: int = Field(default=5, ge=1)
    intelligence_target_profile_version: int = Field(default=1, ge=1)
    # Drive files.watch max expiration is 24 hours (86400s).
    ingestion_channel_renew_before_seconds: int = Field(default=7200, ge=60)
    ingestion_channel_ttl_seconds: int = Field(default=86400, ge=300, le=86400)
    ingestion_staging_retention_days: int = Field(default=14, ge=1)

    # Company Intelligence Agent (Gemini + Playwright + News RSS)
    gemini_api_key: Optional[str] = None
    gemini_model: str = "gemini-3.1-flash-lite"
    gemini_api_timeout_seconds: int = Field(default=60, ge=5)
    intelligence_max_evidence_chars: int = Field(default=16000, ge=1000)
    intelligence_max_jobs_per_run: int = Field(default=10, ge=1)
    intelligence_max_llm_calls_per_day: int = Field(default=100, ge=1)
    intelligence_max_llm_calls_per_company_day: int = Field(default=3, ge=1)
    intelligence_writeback_worksheet: str = "Results"
    intelligence_writeback_source_sheet: bool = True
    intelligence_evidence_worksheet: str = "Evidence"
    intelligence_runs_worksheet: str = "Pipeline Runs"
    sheet_timezone: str = "Asia/Kolkata"
    intelligence_writeback_enabled: bool = True
    company_requirements_path: str = "company_requirements.txt"

    # Optimised concurrency, caching, LLM quota gateway, and batching
    intelligence_http_max_concurrency: int = Field(default=16, ge=1, le=64)
    intelligence_per_domain_concurrency: int = Field(default=2, ge=1, le=8)
    intelligence_browser_max_pages: int = Field(default=5, ge=1, le=16)
    intelligence_domain_cache_ttl_seconds: int = Field(default=21600, ge=0)
    intelligence_llm_batch_size: int = Field(default=5, ge=1, le=15)
    intelligence_wave_size: int = Field(default=20, ge=1, le=100)
    intelligence_llm_max_concurrency: int = Field(default=4, ge=1, le=10)
    gemini_rpm_limit: int = Field(default=10, ge=1)
    gemini_tpm_limit: int = Field(default=200000, ge=1000)

    # Distinct free-tier LLM fallback providers (1 key per provider; never rotate duplicate accounts)
    groq_api_key: Optional[str] = None
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_model: str = "openai/gpt-oss-120b"
    groq_rpm_limit: int = Field(default=20, ge=1)
    groq_tpm_limit: int = Field(default=100000, ge=1000)
    groq_daily_limit: int = Field(default=1000, ge=1)

    cerebras_api_key: Optional[str] = None
    cerebras_base_url: str = "https://api.cerebras.ai/v1"
    cerebras_model: str = "llama-3.3-70b"
    cerebras_rpm_limit: int = Field(default=20, ge=1)
    cerebras_tpm_limit: int = Field(default=100000, ge=1000)
    cerebras_daily_limit: int = Field(default=1000, ge=1)

    openrouter_api_key: Optional[str] = None
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    openrouter_model: str = "nvidia/nemotron-3.5-lightning:free"
    openrouter_rpm_limit: int = Field(default=15, ge=1)
    openrouter_tpm_limit: int = Field(default=100000, ge=1000)
    openrouter_daily_limit: int = Field(default=200, ge=1)

    # Optional 5th generic OpenAI-compatible provider (e.g. Mistral / Together / Fireworks)
    fallback_llm_api_key: Optional[str] = None
    fallback_llm_base_url: Optional[str] = None
    fallback_llm_model: Optional[str] = None
    fallback_llm_provider_name: str = "fallback"
    fallback_llm_rpm_limit: int = Field(default=20, ge=1)
    fallback_llm_tpm_limit: int = Field(default=100000, ge=1000)
    fallback_llm_daily_limit: int = Field(default=500, ge=1)

    # Optional local OpenAI-compatible LLM (e.g. Ollama / LM Studio; disabled by default for Render/CI)
    local_llm_enabled: bool = False
    local_llm_provider_name: str = "ollama"
    local_llm_base_url: str = "http://localhost:11434/v1"
    local_llm_model: str = "qwen2.5:3b"
    local_llm_api_key: Optional[str] = "ollama"
    local_llm_timeout_seconds: int = Field(default=120, ge=10)
    local_llm_rpm_limit: int = Field(default=30, ge=1)
    local_llm_tpm_limit: int = Field(default=100000, ge=1000)
    local_llm_daily_limit: int = Field(default=5000, ge=1)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
