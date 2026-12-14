#!/usr/bin/env bash
# Generated with cloud onboarding skills selector @2026-11-14T18:38:00-03:00
# =============================================================================
# Script de Provisionamento via gcloud CLI (Para Revisão antes da Execução)
# Arquitetura Paralela:
#   Cloud Storage (.json) -> Cloud Workflows (Orquestrador de Shards)
#   -> Cloud Run Job (N Shards com Parallelism Limitado) -> Cloud SQL PostgreSQL
# =============================================================================

set -euo pipefail

PROJECT_ID="${GCP_PROJECT_ID:-techub-spanner-demo}"
REGION="${GCP_REGION:-southamerica-east1}"
DB_INSTANCE="radar-pg-enterprise"
DB_NAME="radar"
DB_USER="radar"
BUCKET_NAME="${GCS_BUCKET_NAME:-diarios-dev}"
JOB_NAME="job-radar-djen-pipeline"
WORKFLOW_NAME="workflow-orquestrador-djen"
IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/radar-repo/djen-pipeline:latest"

# Configuração de Sharding (Calibrada p/ ~1.467 arquivos / 1,43M expedientes por dia)
DEFAULT_TASKS=48
MAX_PARALLEL_DB_WRITERS=4

export CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity"

echo "=== 1. Criando Bucket no Cloud Storage (gs://${BUCKET_NAME}) ==="
gcloud storage buckets create "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --default-storage-class=STANDARD \
  --uniform-bucket-level-access \
  --labels=resource_generated_by=cloud_db_onboarding_skill

echo "=== 2. Provisionando Cloud SQL for PostgreSQL Enterprise ==="
gcloud beta sql instances create "${DB_INSTANCE}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --database-version=POSTGRES_17 \
  --edition=ENTERPRISE \
  --tier=db-g1-small \
  --storage-type=SSD \
  --storage-size=10GB \
  --storage-auto-increase \
  --availability-type=ZONAL \
  --backup-start-time=03:00 \
  --labels=resource_generated_by=cloud_db_onboarding_skill

echo "=== 3. Criando Database e Usuário no Cloud SQL ==="
gcloud beta sql databases create "${DB_NAME}" \
  --instance="${DB_INSTANCE}" \
  --project="${PROJECT_ID}"

echo "Informe a senha para o usuário '${DB_USER}' no PostgreSQL:"
read -r -s DB_PASSWORD

gcloud beta sql users create "${DB_USER}" \
  --instance="${DB_INSTANCE}" \
  --password="${DB_PASSWORD}" \
  --project="${PROJECT_ID}"

echo "=== 4. Criando Cloud Run Job Paralelo (Tasks=${DEFAULT_TASKS}, Parallelism=${MAX_PARALLEL_DB_WRITERS}) ==="
CONNECTION_NAME="$(gcloud beta sql instances describe "${DB_INSTANCE}" --project="${PROJECT_ID}" --format='value(connectionName)')"

gcloud beta run jobs create "${JOB_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --image="${IMAGE_URI}" \
  --tasks="${DEFAULT_TASKS}" \
  --parallelism="${MAX_PARALLEL_DB_WRITERS}" \
  --set-cloudsql-instances="${CONNECTION_NAME}" \
  --set-env-vars="GCS_BUCKET_NAME=${BUCKET_NAME},POSTGRES_DSN=postgresql://${DB_USER}:${DB_PASSWORD}@/${DB_NAME}?host=/cloudsql/${CONNECTION_NAME},MAX_DOWNLOAD_THREADS=4,DB_BATCH_SIZE=100" \
  --max-retries=2 \
  --task-timeout=1800s \
  --labels=resource_generated_by=cloud_db_onboarding_skill

echo "=== 5. Publicando Orquestrador Serverless (Cloud Workflows) e Agendamento Diário ==="
gcloud workflows deploy "${WORKFLOW_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --source="infra/workflow_orquestrador.yaml" \
  --labels=resource_generated_by=cloud_db_onboarding_skill

gcloud scheduler jobs create http trigger-diario-djen \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --schedule="0 6 * * *" \
  --time-zone="America/Sao_Paulo" \
  --uri="https://workflowexecutions.googleapis.com/v1/projects/${PROJECT_ID}/locations/${REGION}/workflows/${WORKFLOW_NAME}/executions" \
  --http-method=POST \
  --message-body="{\"argument\": \"{\\\"bucket_name\\\": \\\"${BUCKET_NAME}\\\", \\\"job_name\\\": \\\"${JOB_NAME}\\\", \\\"arquivos_por_shard\\\": 10, \\\"max_tasks\\\": 50}\"}" \
  --oauth-service-account-email="${PROJECT_ID}@appspot.gserviceaccount.com"
