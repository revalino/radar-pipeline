# Guia de Setup de Ambiente — Desenvolvimento (Local) e Produção (GCP)

Passo a passo completo para configurar, executar e testar o **Pipeline DJEN (Opção B — 3 Fases + Particionamento Diário + Controle de Idempotência por Arquivo)** tanto em ambiente de **desenvolvimento local** (usando [orquestrador_djen.py](file:///Users/revalino/dev/pipeline/orquestrador_djen.py)) quanto em **produção no Google Cloud Platform** (usando Cloud Workflows + Cloud Run Jobs com [Dockerfile](file:///Users/revalino/dev/pipeline/Dockerfile)).

---

## 1. Papel de Cada Arquivo nos Dois Ambientes

| Componente | Desenvolvimento (Local) | Produção (GCP) |
| :--- | :--- | :--- |
| **Worker principal** | [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) (rodado via `.venv`) | [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) (único script copiado no [Dockerfile](file:///Users/revalino/dev/pipeline/Dockerfile)) |
| **Orquestrador das 3 Fases** | [orquestrador_djen.py](file:///Users/revalino/dev/pipeline/orquestrador_djen.py) (`--mode=local-multiprocess` ou `--mode=cloud-run`) | **Cloud Workflows** ([infra/workflow_orquestrador.yaml](file:///Users/revalino/dev/pipeline/infra/workflow_orquestrador.yaml)) acionado pelo Cloud Scheduler |
| **Banco de Dados** | PostgreSQL 17 local via Docker (ou instância dev no Cloud SQL) | Cloud SQL for PostgreSQL 17 Enterprise (`radar-pg-enterprise` via Unix socket `/cloudsql/...`) |
| **Entrada de JSONs** | [djen-exemplo.json](file:///Users/revalino/dev/pipeline/djen-exemplo.json), pasta local ou bucket `gs://diarios-dev` | Cloud Storage (`gs://<bucket>/<yyyymmdd>/<tribunal>/*.json`) |

---

## 2. Pré-Requisitos

* **Python 3.12+** (`python3 --version`)
* **Docker** (para PostgreSQL 17 local em dev e/ou testes de container)
* **PostgreSQL Client (`psql`)** (para aplicar os scripts SQL)
* **Google Cloud CLI (`gcloud`)** autenticado (para acessar o bucket GCS em dev e fazer deploy em produção)
* **Terraform 1.5+** *(opcional, caso provisione a infraestrutura via [infra/main.tf](file:///Users/revalino/dev/pipeline/infra/main.tf))*

---

## 3. Setup do Ambiente de Desenvolvimento (Local)

### 3.1. Criar Ambiente Virtual Python e Instalar Dependências

Na raiz do projeto:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

> Dependências instaladas ([requirements.txt](file:///Users/revalino/dev/pipeline/requirements.txt)): `google-cloud-storage`, `psycopg[binary]` e `pyahocorasick`.

### 3.2. Autenticar no GCP (necessário se for ler arquivos do bucket GCS localmente)

```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project techub-spanner-demo
```

### 3.3. Teste Rápido Sem Banco de Dados (`--simulate-local`)

Valida limpeza HTML e todos os 5 tipos de pesquisa (`S1`/`S3` OAB direta, `S2` Processo direto, `S4` exata e `S5` Google-like no Aho-Corasick) sobre [djen-exemplo.json](file:///Users/revalino/dev/pipeline/djen-exemplo.json) sem conectar ao PostgreSQL nem ao GCS:

```bash
# 1. Simulando o orquestrador multiprocesso local (recomendado):
.venv/bin/python orquestrador_djen.py \
  --mode=local-multiprocess \
  --simulate-local \
  --data-ref=20261110 \
  --num-shards=4 \
  --max-concurrent-db-writers=2

# 2. Simulando um único worker isolado:
.venv/bin/python pipeline_djen_to_postgres.py \
  --simulate-local \
  --data-ref=20261110 \
  --task-index=0 \
  --task-count=1
```

### 3.4. Subir PostgreSQL 17 Local (Docker) para Testes Ponta a Ponta

Suba uma instância descartável do PostgreSQL 17 com o mesmo usuário (`radar`) e database (`radar`) de produção:

```bash
docker run -d \
  --name radar-pg-local \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=radar \
  -p 5432:5432 \
  postgres:17
```

Crie o papel `radar`, aplique o DDL base do Radar ([radar.zip](file:///Users/revalino/dev/pipeline/radar.zip)) e em seguida a migration da Opção B:

```bash
# 1. Cria o usuário da aplicação (`radar`)
psql "postgresql://postgres:postgres@localhost:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -c "CREATE ROLE radar WITH LOGIN PASSWORD 'radar_dev';"

# 2. Aplica o schema base do novo modelo Radar + cargas cadastrais (orgao, diario, advogado, filtros S1..S5)
psql "postgresql://postgres:postgres@localhost:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -f <caminho_do_novo_radar_schema_e_dados.sql>

# 3. Aplica o particionamento diário, schema staging, controle_arquivo_djen e sequências 64-bit
psql "postgresql://postgres:postgres@localhost:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -f sql/03_particionamento_e_controle_arquivos.sql
```

### 3.5. Como Usar o `orquestrador_djen.py` Localmente (3 Fases Completas)

Defina a string de conexão como o usuário `radar`:

```bash
export POSTGRES_DSN="postgresql://radar:radar_dev@localhost:5432/radar"
```

#### Opção A — Rodar lendo arquivos locais (`--usar-local`)
Útil para desenvolver offline usando [djen-exemplo.json](file:///Users/revalino/dev/pipeline/djen-exemplo.json) ou uma pasta local espelhando `yyyymmdd/tribunal/*.json`:

```bash
.venv/bin/python orquestrador_djen.py \
  --mode=local-multiprocess \
  --usar-local \
  --local-path=./djen-exemplo.json \
  --data-ref=20261110 \
  --tribunal=TJDFT \
  --postgres-dsn="$POSTGRES_DSN" \
  --num-shards=2 \
  --max-concurrent-db-writers=2
```

#### Opção B — Rodar localmente lendo direto do bucket GCS (ex.: apenas `TJDFT`)
Executa Fase 1 (`prepare_run`) → Fase 2 (`process_shard` com 4× `COPY` em `staging`) → Fase 3 (`finalize_partition` com `ATTACH PARTITION` ou merge incremental):

```bash
.venv/bin/python orquestrador_djen.py \
  --mode=local-multiprocess \
  --gcs-bucket="diarios-dev" \
  --data-ref="20261113" \
  --tribunal="TJDFT" \
  --postgres-dsn="$POSTGRES_DSN" \
  --num-shards=4 \
  --max-concurrent-db-writers=2
```

#### Opção C — Rodar cada fase manualmente no `pipeline_djen_to_postgres.py` (para debug)

```bash
# Fase 1: prepara staging, cria edicao_diario (1x) e checa controle de arquivos
.venv/bin/python pipeline_djen_to_postgres.py \
  --worker-mode=prepare_run \
  --usar-local \
  --data-ref=20261110 \
  --tribunal=TJDFT \
  --postgres-dsn="$POSTGRES_DSN"

# Fase 2: executa o shard 0/1 gravando 4x COPY em staging + controle_arquivo_djen
.venv/bin/python pipeline_djen_to_postgres.py \
  --worker-mode=process_shard \
  --usar-local \
  --local-path=./djen-exemplo.json \
  --data-ref=20261110 \
  --tribunal=TJDFT \
  --task-index=0 \
  --task-count=1 \
  --postgres-dsn="$POSTGRES_DSN"

# Fase 3: cria índices em lote e faz ATTACH PARTITION (ou merge incremental)
.venv/bin/python pipeline_djen_to_postgres.py \
  --worker-mode=finalize_partition \
  --usar-local \
  --data-ref=20261110 \
  --tribunal=TJDFT \
  --postgres-dsn="$POSTGRES_DSN"
```

#### Opção D — Usar `orquestrador_djen.py` para disparar o Cloud Run Job no GCP via CLI
Alternativa manual ao Cloud Workflows (suporta `--dry-run` para inspecionar o plano e os comandos `gcloud` antes de disparar):

```bash
.venv/bin/python orquestrador_djen.py \
  --mode=cloud-run \
  --project-id="techub-spanner-demo" \
  --region="southamerica-east1" \
  --job-name="job-radar-djen-pipeline" \
  --gcs-bucket="diarios-dev" \
  --data-ref="20261113" \
  --tribunal="TJDFT" \
  --arquivos-por-shard=30 \
  --max-concurrent-db-writers=16 \
  --dry-run
```
*(Remova `--dry-run` para executar de fato no GCP; adicione `--force-reprocess` para reconstruir o escopo.)*

### 3.6. Variáveis de Ambiente Suportadas

| Variável | Padrão | Descrição |
| :--- | :--- | :--- |
| `POSTGRES_DSN` | *(obrigatória fora de `--simulate-local`)* | DSN de conexão PostgreSQL (`postgresql://user:pass@host:5432/radar` ou socket `/cloudsql/...`) |
| `WORKER_MODE` | `process_shard` | `prepare_run` (alias `build_index`), `process_shard` ou `finalize_partition` |
| `GCS_BUCKET_NAME` | `diarios-dev` | Bucket com estrutura `<yyyymmdd>/<tribunal>/*.json` |
| `DJEN_DATA_REF` | Data atual BRT (`yyyymmdd`) | Data de referência (estritamente 8 dígitos `yyyymmdd`) |
| `DJEN_TRIBUNAL` | *(vazio = todos)* | Sigla opcional de um tribunal isolado (ex.: `TJDFT`) |
| `GCS_DJEN_URI` | Montada automaticamente | URI explícita opcional (ex.: `gs://diarios-dev/20261113/TJDFT/*.json`) |
| `INDEX_CACHE_GCS_PREFIX` | `gs://<bucket>/_cache/<yyyymmdd>` | Prefixo do cache da Fase 1 (auto-resolvido na Fase 2 fora de `--usar-local`) |
| `ALLOW_DB_FALLBACK` | `false` | Permite ler filtros (`S1`..`S5`) direto do Postgres sem cache GCS **apenas** em debug com `task_count=1` (bloqueado se `task_count > 1`) |
| `MAX_FILTROS_POR_PARTICAO` | `250000` | Limite de filtros por partição Aho-Corasick |
| `MAX_DOWNLOAD_THREADS` | `8` | Threads de download paralelo do GCS por worker |
| `FORCE_REPROCESS` | `false` | Se `true`, ignora arquivos `PUBLICADO` e força reconstrução do escopo |
| `PG_MAINTENANCE_WORK_MEM` | `128MB` | Memória de criação de índices na Fase 3 (ajuste conforme RAM do Cloud SQL) |

---

## 4. Setup do Ambiente de Produção (Google Cloud Platform)

### 4.1. Habilitar APIs e Provisionar Infraestrutura Base

```bash
export GCP_PROJECT_ID="techub-spanner-demo"
export GCP_REGION="southamerica-east1"

gcloud services enable \
  sqladmin.googleapis.com \
  run.googleapis.com \
  workflows.googleapis.com \
  workflowexecutions.googleapis.com \
  cloudscheduler.googleapis.com \
  cloudbuild.googleapis.com \
  artifactregistry.googleapis.com \
  storage.googleapis.com \
  secretmanager.googleapis.com \
  --project="$GCP_PROJECT_ID"
```

Você pode provisionar os recursos via **Terraform** ([infra/main.tf](file:///Users/revalino/dev/pipeline/infra/main.tf)):

```bash
cd infra
terraform init
terraform plan -var="db_password=<SENHA_FORTE_RADAR>"
terraform apply -var="db_password=<SENHA_FORTE_RADAR>"
cd ..
```

#### Permissões IAM necessárias na Service Account (`sa-radar-djen-pipeline`)
Certifique-se de que a Service Account usada pelo Cloud Run Job e pelo Cloud Workflows possua:
* **`roles/storage.objectUser`** no bucket de diários (precisa ler `yyyymmdd/tribunal/*.json` **e** gravar/ler `_cache/<yyyymmdd>/*`);
* **`roles/cloudsql.client`** no projeto (para conectar via Cloud SQL Auth Proxy / socket `/cloudsql/...`);
* **`roles/run.developer`** no projeto (para o Cloud Workflows disparar o Cloud Run Job);
* **`roles/workflows.invoker`** no projeto (para o Cloud Scheduler acionar o Cloud Workflows).

```bash
SA_EMAIL="sa-radar-djen-pipeline@${GCP_PROJECT_ID}.iam.gserviceaccount.com"

gcloud storage buckets add-iam-policy-binding "gs://diarios-dev" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectUser"
```

### 4.2. Bootstrap e Migration do Banco Cloud SQL (PostgreSQL 17)

Execute **como usuário `postgres`** (via Cloud SQL Auth Proxy ou IP autorizado) para garantir a criação do schema `staging` e a transferência de ownership para `radar`:

```bash
# 1. (Apenas em banco novo vazio) Aplica o novo DDL base do Radar (órgãos, diários, cidades, advogados, filtros S1..S5)
psql "postgresql://postgres:<SENHA_POSTGRES>@<HOST_OU_PROXY>:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -f <caminho_do_novo_radar_schema_e_dados.sql>

# 2. Aplica a arquitetura da Opção B (particionamento diário + staging + controle_arquivo_djen)
psql "postgresql://postgres:<SENHA_POSTGRES>@<HOST_OU_PROXY>:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -f sql/03_particionamento_e_controle_arquivos.sql
```

> **Importante:** O script [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql) preserva `orgao`, `diario`, `edicao_diario`, `advogado`, `advogado_filtro`, `advogado_filtro_item`, `advogado_rotulo`, `clipping` e `chave_api`, e recria vazias e particionadas `expediente`, `parte_expediente`, `advogado_expediente` e `advogado_filtro_item_expediente` (além de descartar eventual `clipping_expediente` legada).

### 4.3. Build e Publicação da Imagem Docker no Artifact Registry

O [Dockerfile](file:///Users/revalino/dev/pipeline/Dockerfile) empacota **exclusivamente** `pipeline_djen_to_postgres.py` (imagem enxuta `python:3.12-slim` sem `orquestrador_djen.py`):

```bash
# Cria o repositório Docker (apenas na primeira vez)
gcloud artifacts repositories create radar-repo \
  --repository-format=docker \
  --location="$GCP_REGION" \
  --project="$GCP_PROJECT_ID" \
  --description="Repositorio Docker do sistema Radar DJEN"

# Build e push via Cloud Build
gcloud builds submit \
  --project="$GCP_PROJECT_ID" \
  --tag "${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/radar-repo/djen-pipeline:latest" .
```

### 4.4. Configurar/Atualizar o Cloud Run Job e o Cloud Workflow

```bash
IMAGE_URI="${GCP_REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/radar-repo/djen-pipeline:latest"
CONNECTION_NAME="${GCP_PROJECT_ID}:${GCP_REGION}:radar-pg-enterprise"

# Atualiza imagem, recursos (2 vCPU / 2 GiB), paralelismo e variáveis do Cloud Run Job
gcloud run jobs update job-radar-djen-pipeline \
  --project="$GCP_PROJECT_ID" \
  --region="$GCP_REGION" \
  --image="$IMAGE_URI" \
  --cpu=2 \
  --memory=2Gi \
  --parallelism=16 \
  --max-retries=2 \
  --task-timeout=1800s \
  --set-cloudsql-instances="$CONNECTION_NAME" \
  --update-env-vars="GCS_BUCKET_NAME=diarios-dev,MAX_DOWNLOAD_THREADS=8,PG_MAINTENANCE_WORK_MEM=128MB"

# Deploy do Cloud Workflow em 3 fases (prepare_run -> process_shard -> finalize_partition)
gcloud workflows deploy workflow-orquestrador-djen \
  --project="$GCP_PROJECT_ID" \
  --location="$GCP_REGION" \
  --source="infra/workflow_orquestrador.yaml" \
  --service-account="sa-radar-djen-pipeline@${GCP_PROJECT_ID}.iam.gserviceaccount.com"
```

### 4.5. Validação Pós-Deploy e Execução em Produção

```bash
# 1. Smoke test com apenas 1 tribunal (TJDFT)
gcloud workflows run workflow-orquestrador-djen \
  --location="$GCP_REGION" --project="$GCP_PROJECT_ID" \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","tribunal":"TJDFT","arquivos_por_shard":30,"max_tasks":60}'

# 2. Execução do dia completo (todos os 65 tribunais)
gcloud workflows run workflow-orquestrador-djen \
  --location="$GCP_REGION" --project="$GCP_PROJECT_ID" \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","arquivos_por_shard":30,"max_tasks":60}'

# 3. Teste de idempotência: reexecute o comando acima — deve retornar status "SKIPPED_IDEMPOTENT" em ~2s!
```

---

## 5. Checklist de Endurecimento para Produção Real

Antes de virar a chave para produção com clientes reais, recomenda-se aplicar os ajustes abaixo sobre o ambiente inicial de testes:

| Item | Ambiente de Teste/Dev (`db-g1-small`) | Recomendação para Produção |
| :--- | :--- | :--- |
| **Credencial do Banco (`POSTGRES_DSN`)** | Variável de ambiente direta | Armazenar no **Secret Manager** e injetar via `--set-secrets=POSTGRES_DSN=radar-postgres-dsn:latest` no Cloud Run Job |
| **Tier / RAM do Cloud SQL** | `db-g1-small` (1,7 GB RAM, `ZONAL`) | `db-custom-2-7680` (2 vCPU / 7,5 GB RAM) ou superior com `availability_type = "REGIONAL"` (HA 99,95%) |
| **`PG_MAINTENANCE_WORK_MEM`** | `128MB` | `512MB` (acelera ainda mais o `CREATE INDEX` na Fase 3) |
| **Rede do Cloud SQL** | IP Público + Socket Cloud Run | **Private IP** + Direct VPC Egress no Cloud Run Job (desativar IP público) |
| **Retenção no GCS** | `STANDARD` → `ARCHIVE` após 30 dias | Manter regra de lifecycle + limpeza periódica de `_cache/<yyyymmdd>/` com lifecycle de 7 dias |
| **Retenção de Partições no Postgres** | Manual | Agendar job mensal executando `DROP TABLE` das partições diárias fora da janela de retenção |
