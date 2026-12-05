FROM python:3.12-slim AS base

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

WORKDIR /app

ENV UV_LINK_MODE=copy

COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src
COPY scripts ./scripts
RUN uv sync --frozen --no-dev

ENV PATH="/app/.venv/bin:$PATH"

# The OpenAPI document, as a stage holding /openapi.json. A plain `docker build` fetches
# it here. CI (and anyone with a verified copy) replaces this stage with a directory
# holding openapi.json: `docker build --build-context spec=<dir> ...`, so the build does
# not depend on the live URL. Either way the final stage verifies the pinned digest.
FROM base AS fetch-spec
RUN python scripts/fetch_spec.py --dest /out/openapi.json

FROM scratch AS spec
COPY --from=fetch-spec /out/openapi.json /openapi.json

FROM base

COPY --from=spec /openapi.json /opt/spec/openapi.json
ENV EMULATOR_SPEC_PATH=/opt/spec/openapi.json
RUN python -c "import pathlib, serverless_emulator.spec as s; s.load_spec(path=pathlib.Path('$EMULATOR_SPEC_PATH'))"

EXPOSE 8000 8001

CMD ["python", "-m", "serverless_emulator"]
