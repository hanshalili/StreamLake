# One image for the made-up shop and for the report.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY queries queries
COPY streamlake streamlake

ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER nobody
