FROM node:22-alpine AS frontend-builder

WORKDIR /frontend
COPY frontend/package.json frontend/package-lock.json* ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# Keep this version identical to `playwright==...` in requirements.txt.
FROM mcr.microsoft.com/playwright/python:v1.66.1-noble

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    ENABLE_EMBEDDED_WORKERS=true \
    DASHBOARD_PUBLIC_READ=true \
    INTELLIGENCE_BROWSER_MAX_PAGES=2

WORKDIR /app

# Drop root privileges using Playwright's built-in non-root user when present.
RUN if ! id -u pwuser >/dev/null 2>&1; then \
        groupadd --system pwuser && useradd --system --gid pwuser --create-home pwuser; \
    fi \
    && chown pwuser:pwuser /app

COPY requirements.txt .
RUN pip install --no-compile -r requirements.txt

COPY --chown=pwuser:pwuser app ./app
COPY --chown=pwuser:pwuser scheduler ./scheduler
COPY --chown=pwuser:pwuser alembic ./alembic
COPY --chown=pwuser:pwuser alembic.ini company_requirements.txt ./
COPY --from=frontend-builder --chown=pwuser:pwuser /frontend/dist ./frontend/dist

USER pwuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('PORT', '8000') + '/health', timeout=4).read()"]

CMD ["sh", "-c", "if [ -n \"${DATABASE_URL:-}\" ]; then alembic upgrade head; fi && exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}"]
