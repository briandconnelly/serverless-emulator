FROM python:3.12-slim

# Pinned to the versions in uv.lock when this image was built.
RUN pip install --no-cache-dir fastapi==0.165.1 "uvicorn[standard]==0.55.0"

WORKDIR /app
COPY conformance/lb_handler/ lb_handler/

CMD ["python", "-u", "-m", "lb_handler"]
