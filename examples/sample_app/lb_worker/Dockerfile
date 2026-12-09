FROM python:3.12-slim

# uv, from its official image at a pinned tag; the pins below match uv.lock.
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
RUN uv pip install --system --no-cache "starlette==1.10.0" "uvicorn[standard]==0.55.0"

# Unbuffered, so the worker's output reaches `docker logs` at once.
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY app.py .
EXPOSE 8000
# Listens on $PORT, as Runpod sets it for a load-balanced worker; 8000 when unset.
CMD ["sh", "-c", "exec uvicorn app:app --host 0.0.0.0 --port \"${PORT:-8000}\""]
