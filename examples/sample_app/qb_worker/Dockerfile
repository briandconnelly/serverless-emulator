FROM python:3.12-slim

# uv, from its official image at a pinned tag; the pin below matches uv.lock.
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
RUN uv pip install --system --no-cache "runpod==2.4.1"

# Unbuffered, so the worker's output reaches `docker logs` at once.
ENV PYTHONUNBUFFERED=1
# A CPU test image: skip the SDK's memory and disk minimums, which must not depend on the
# host that runs the tests.
ENV RUNPOD_SKIP_AUTO_SYSTEM_CHECKS=1
WORKDIR /app
COPY handler.py .
CMD ["python", "handler.py"]
