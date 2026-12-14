# Generated with cloud onboarding skills selector @2026-11-14T18:38:00-03:00
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline_djen_to_postgres.py ./

ENTRYPOINT ["python3", "pipeline_djen_to_postgres.py"]
