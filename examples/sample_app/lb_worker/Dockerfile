FROM python:3.12-slim

# uv, from its official image at a pinned tag; the pins below match uv.lock.
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv
RUN uv pip install --system --no-cache "starlette==1.10.0" "uvicorn[standard]==0.55.0"

WORKDIR /app
COPY app.py .
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
