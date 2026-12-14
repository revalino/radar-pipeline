# Generated with cloud onboarding skills selector @2026-11-14T18:38:00-03:00

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.30.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region

  default_labels = {
    resource_generated_by = "cloud_db_onboarding_skill"
    system                = "radar-djen"
  }
}

# -----------------------------------------------------------------------------
# 1. Cloud Storage Bucket (Armazenamento barato dos JSONs brutos do DJEN)
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "djen_raw_bucket" {
  name                        = var.gcs_bucket_name
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true

  # Após 30 dias, move automaticamente para ARCHIVE (custo ~US$ 0.0012/GB/mês)
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "ARCHIVE"
    }
  }

  labels = {
    resource_generated_by = "cloud_db_onboarding_skill"
  }
}

# -----------------------------------------------------------------------------
# 2. Cloud SQL for PostgreSQL Enterprise (Banco de Dados Principal do SaaS)
# -----------------------------------------------------------------------------
resource "google_sql_database_instance" "radar_postgres" {
  name                = var.db_instance_name
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = true

  settings {
    tier              = var.db_tier
    edition           = "ENTERPRISE"
    availability_type = "ZONAL" # Custo otimizado inicial; altere para "REGIONAL" para HA 99.95%
    disk_autoresize   = true
    disk_size         = 10
    disk_type         = "PD_SSD"

    backup_configuration {
      enabled                        = true
      start_time                     = "03:00"
      point_in_time_recovery_enabled = true
    }

    user_labels = {
      resource_generated_by = "cloud_db_onboarding_skill"
    }
  }
}

resource "google_sql_database" "radar_db" {
  name     = var.db_name
  instance = google_sql_database_instance.radar_postgres.name
}

resource "google_sql_user" "radar_user" {
  name     = var.db_user
  instance = google_sql_database_instance.radar_postgres.name
  password = var.db_password
}

# -----------------------------------------------------------------------------
# 3. Service Account + Cloud Run Job Paralelo (Sharding + Controle de Concorrência)
# -----------------------------------------------------------------------------
resource "google_service_account" "pipeline_sa" {
  account_id   = "sa-radar-djen-pipeline"
  display_name = "Service Account do Pipeline e Orquestrador DJEN"
}

resource "google_storage_bucket_iam_member" "sa_gcs_viewer" {
  bucket = google_storage_bucket.djen_raw_bucket.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "sa_cloudsql_client" {
  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "sa_run_developer" {
  project = var.project_id
  role    = "roles/run.developer"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "sa_workflows_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_cloud_run_v2_job" "djen_pipeline_job" {
  name     = "job-radar-djen-pipeline"
  location = var.region

  labels = {
    resource_generated_by = "cloud_db_onboarding_skill"
  }

  template {
    # Sharding + Controle de Concorrência para proteger o PostgreSQL:
    # - `task_count` divide os arquivos em N shards (CLOUD_RUN_TASK_INDEX = 0..N-1)
    # - `parallelism` garante que no máximo `max_parallel_db_writers` instâncias
    #   rodem ao mesmo tempo, evitando saturar conexões e locks no Cloud SQL!
    task_count  = var.default_task_count
    parallelism = var.max_parallel_db_writers

    template {
      service_account = google_service_account.pipeline_sa.email
      max_retries     = 2
      timeout         = "1800s"

      volumes {
        name = "cloudsql"
        cloud_sql_instance {
          instances = [google_sql_database_instance.radar_postgres.connection_name]
        }
      }

      containers {
        image = var.container_image

        env {
          name  = "GCS_BUCKET_NAME"
          value = google_storage_bucket.djen_raw_bucket.name
        }
        env {
          name  = "POSTGRES_DSN"
          value = "postgresql://${var.db_user}:${var.db_password}@/${var.db_name}?host=/cloudsql/${google_sql_database_instance.radar_postgres.connection_name}"
        }
        env {
          name  = "MAX_DOWNLOAD_THREADS"
          value = "4"
        }
        env {
          name  = "DB_BATCH_SIZE"
          value = "100"
        }

        volume_mounts {
          name       = "cloudsql"
          mount_path = "/cloudsql"
        }
      }
    }
  }
}

# -----------------------------------------------------------------------------
# 4. Orquestrador Serverless (Cloud Workflows) + Agendamento (Cloud Scheduler)
# -----------------------------------------------------------------------------
resource "google_workflows_workflow" "djen_orchestrator" {
  name            = "workflow-orquestrador-djen"
  region          = var.region
  description     = "Orquestrador que conta arquivos JSON em gs://<bucket>/<yyyymmdd>/<tribunal>/, calcula shards e dispara o Cloud Run Job"
  service_account = google_service_account.pipeline_sa.id
  source_contents = file("${path.module}/workflow_orquestrador.yaml")

  labels = {
    resource_generated_by = "cloud_db_onboarding_skill"
  }
}

resource "google_cloud_scheduler_job" "djen_daily_trigger" {
  name        = "trigger-diario-djen"
  description = "Dispara diariamente o Cloud Workflow Orquestrador do DJEN as 06:00 BRT"
  schedule    = "0 6 * * *"
  time_zone   = "America/Sao_Paulo"
  region      = var.region

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/${google_workflows_workflow.djen_orchestrator.id}/executions"
    body = base64encode(jsonencode({
      argument = jsonencode({
        bucket_name        = google_storage_bucket.djen_raw_bucket.name
        job_name           = google_cloud_run_v2_job.djen_pipeline_job.name
        arquivos_por_shard = 30
        max_tasks          = 60
      })
    }))

    oauth_token {
      service_account_email = google_service_account.pipeline_sa.email
    }
  }
}
