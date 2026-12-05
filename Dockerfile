FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

WORKDIR /app

ENV UV_LINK_MODE=copy

COPY pyproject.toml uv.lock README.md LICENSE spec-pin.json ./
COPY src ./src
COPY scripts ./scripts
RUN uv sync --frozen --no-dev

ENV PATH="/app/.venv/bin:$PATH"

# The OpenAPI document is fetched and digest-verified at build time and lives only in the image.
RUN python scripts/fetch_spec.py --dest /opt/spec/openapi.json
ENV EMULATOR_SPEC_PATH=/opt/spec/openapi.json

EXPOSE 8000 8001

CMD ["python", "-m", "serverless_emulator"]
