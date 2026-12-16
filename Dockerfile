FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /uvx /bin/

ARG SERVICE=api
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY src ./src
COPY config ./config

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --extra ${SERVICE}

RUN useradd --create-home --uid 10001 lettuce
USER lettuce

ENV PATH="/app/.venv/bin:$PATH"
CMD ["python", "-m", "lettuce.api"]