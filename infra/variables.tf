# Generated with cloud onboarding skills selector @2026-11-14T18:38:00-03:00

variable "project_id" {
  description = "ID do projeto Google Cloud"
  type        = string
  default     = "techub-spanner-demo"
}

variable "region" {
  description = "Região do Google Cloud (ex.: southamerica-east1 para São Paulo)"
  type        = string
  default     = "southamerica-east1"
}

variable "db_instance_name" {
  description = "Nome da instância Cloud SQL for PostgreSQL Enterprise"
  type        = string
  default     = "radar-pg-enterprise"
}

variable "db_tier" {
  description = "Machine tier para suportar indice GIN tsvector sem OOM (recomendado: db-g1-small p/ inicio ou db-custom-2-7680 p/ producao)"
  type        = string
  default     = "db-g1-small"
}

variable "db_name" {
  description = "Nome do banco de dados do sistema Radar"
  type        = string
  default     = "radar"
}

variable "db_user" {
  description = "Usuário da aplicação no PostgreSQL"
  type        = string
  default     = "radar"
}

variable "db_password" {
  description = "Senha do usuário do banco PostgreSQL"
  type        = string
  sensitive   = true
}

variable "gcs_bucket_name" {
  description = "Nome do bucket no Cloud Storage com estrutura yyyymmdd/tribunal/*.json"
  type        = string
  default     = "diarios-dev"
}

variable "container_image" {
  description = "Imagem Docker do Cloud Run Job no Artifact Registry"
  type        = string
  default     = "southamerica-east1-docker.pkg.dev/techub-spanner-demo/radar-repo/djen-pipeline:latest"
}

variable "default_task_count" {
  description = "Quantidade padrao de shards/tasks para dividir os ~1.467 arquivos JSON diarios (~30 arquivos por shard)"
  type        = number
  default     = 48
}

variable "max_parallel_db_writers" {
  description = "Limite máximo de containers rodando simultaneamente (protege conexões e escrita no PostgreSQL)"
  type        = number
  default     = 4
}
