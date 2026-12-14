# Generated with cloud onboarding skills selector @2026-11-14T17:51:00-03:00

output "cloud_sql_connection_name" {
  description = "Connection name da instancia Cloud SQL for PostgreSQL Enterprise"
  value       = google_sql_database_instance.radar_postgres.connection_name
}

output "cloud_sql_public_ip" {
  description = "IP publico da instancia Cloud SQL (para conexao inicial / aplicacao do DDL)"
  value       = google_sql_database_instance.radar_postgres.public_ip_address
}

output "gcs_bucket_url" {
  description = "URI do bucket no Cloud Storage para os arquivos JSON/NDJSON do DJEN"
  value       = google_storage_bucket.djen_raw_bucket.url
}

output "cloud_run_job_name" {
  description = "Nome do Cloud Run Job diario"
  value       = google_cloud_run_v2_job.djen_pipeline_job.name
}
