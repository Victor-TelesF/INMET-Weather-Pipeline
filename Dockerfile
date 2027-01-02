# Imagem do pipeline completo. Uso: docker compose run --rm pipeline [ano ...]

FROM ghcr.io/astral-sh/uv:0.12.3 AS uv

FROM python:3.14.4-slim-trixie AS build
COPY --from=uv /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
# As dependências ficam em uma camada própria: mudar o código não as reinstala.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY README.md ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM python:3.14.4-slim-trixie
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 PIPELINE_IN_CONTAINER=1
WORKDIR /app
COPY --from=build /app/.venv ./.venv
COPY reference ./reference
COPY --chmod=755 run_pipeline.sh docker/entrypoint.sh ./
ENTRYPOINT ["./entrypoint.sh"]
