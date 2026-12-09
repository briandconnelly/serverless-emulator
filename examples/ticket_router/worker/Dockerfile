# The ticket router's worker. Build for linux/amd64:
#   docker build --platform linux/amd64 -t <registry>/ticket-router-worker:<tag> .
# PyTorch's CUDA 13.0 wheels bring their own CUDA libraries, so the base is plain Python (as
# in karpo-decision's own serving image); the GPU host's driver must support CUDA 13.0.
FROM python:3.12-slim

# Triton compiles kernel launchers with the system C compiler at run time.
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev git \
    && rm -rf /var/lib/apt/lists/*

# uv, from its official image at a pinned tag (the repo's uv version).
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv

ENV PYTHONUNBUFFERED=1 UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-cache

# Bake the weights in at a pinned revision, so cold starts don't download 1.7 GB.
ARG MODEL_REVISION=fae75d7bf93fc7e5c37b1ff631b64e9474e4d797
RUN uv run --frozen --no-sync python -c "from huggingface_hub import snapshot_download; \
snapshot_download('MachinePulseAI/karpo-decision-0.8B', revision='${MODEL_REVISION}', \
local_dir='/models/karpo-decision-0.8B')"

# Fail the build, not the GPU worker, if the model's kernels can't be imported.
RUN uv run --frozen --no-sync python -c \
    "from karpo_decision.families.qwen.packed import _kernels; _kernels()"

COPY handler.py .
CMD ["uv", "run", "--frozen", "--no-sync", "python", "handler.py"]
