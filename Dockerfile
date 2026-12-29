FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY requirements.txt requirements-dev.txt ./

RUN pip install --no-cache-dir -r requirements-dev.txt
COPY src/ src/
COPY proto/ proto/
COPY configs/ configs/
COPY scripts/ scripts/
COPY tests/ tests/

RUN python scripts/generate_proto.py