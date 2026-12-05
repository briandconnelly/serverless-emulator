FROM python:3.12-slim

# The public runpod SDK, pinned to the release current when this image was built.
RUN pip install --no-cache-dir runpod==2.4.1

WORKDIR /app
COPY handler.py .

CMD ["python", "-u", "handler.py"]
