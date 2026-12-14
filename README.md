# Pipeline Paralelo DJEN: Cloud Storage ($\text{.json}$) $\rightarrow$ Orquestrador + Workers Python $\rightarrow$ Cloud SQL (PostgreSQL)

Guia de arquitetura, banco de dados provisionado e execução paralela de importação, higienização de HTML e filtragem em 2 estágios (`nr_oab + uf_oab` e Full-Text Search **Aho-Corasick**) das comunicações processuais do **DJEN (CNJ)** para o **Cloud SQL for PostgreSQL Enterprise**.

---

## 1. Informações do Banco de Dados Provisionado no GCP

A instância do PostgreSQL já está criada, ativa (`RUNNABLE`) e populada com o schema e a carga inicial completa no projeto **`techub-spanner-demo`**:

| Propriedade | Valor |
| :--- | :--- |
| **Projeto GCP** | `techub-spanner-demo` (Conta: `admin@revalino.altostrat.com`) |
| **Nome da Instância** | `radar-pg-enterprise` |
| **Edição / Versão** | Cloud SQL Enterprise — `POSTGRES_17` |
| **Tier / Recursos** | `db-g1-small` (1,7 GB RAM, 10 GB SSD com *auto-increase* ativado) |
| **Região / Zona** | `southamerica-east1-c` (São Paulo) |
| **Connection Name** | `techub-spanner-demo:southamerica-east1:radar-pg-enterprise` |
| **IP Público Primário** | `35.247.218.210` |
| **Database** | `radar` |
| **Usuário / Senha** | `radar` / `Radar2026Djen` |
| **DSN (Via Socket Cloud Run)** | `postgresql://radar:Radar2026Djen@/radar?host=/cloudsql/techub-spanner-demo:southamerica-east1:radar-pg-enterprise` |
| **DSN (Via IP Público / Proxy)** | `postgresql://radar:Radar2026Djen@35.247.218.210:5432/radar` |

### Carga Inicial Já Aplicada no Banco (`sql/00_schema_e_carga_inicial.sql`):
* **`public.seccional`:** `1` registro (`OAB-DF`)
* **`public.orgao`:** `96` órgãos/tribunais (STF, CNJ, STJ, STM, CJF, TRFs 1–6, TRTs 1–24, TST, TREs, TSE, TJs estaduais, TJMs e OAB)
* **`public.diario`:** `83` diários cadastrados (`*_DJEN` e `OAB-*-DEOAB`)
* **`public.cidade`:** `5.463` municípios brasileiros (`seq_cidade` ajustada para `5.570`)
* **`public.advogado`:** `9.692` advogados da OAB/DF cadastrados (`seq_advogado` ajustada para `10.105`)

---

## 2. Volumetria Real e Benchmark Executado (`gs://diarios-dev/20261113`)

* **Total de Expedientes Varridos no Dia:** **`1.430.315` publicações** (100% dos 65 tribunais/órgãos do Brasil)
* **Total de Arquivos JSON:** **`1.467` arquivos** (`6,65 GiB` brutos no GCS)
* **Configuração da Execução (`job-radar-djen-pipeline-9lxz4`):** **`49` shards** (`~30` arquivos por shard, `parallelism = 16` containers simultâneos, `2 vCPU / 2 GiB RAM` por container)
* **Tempo do Cloud Run Job (49/49 tasks com sucesso):** **`3 minutos e 50 segundos` (`3m50.49s`)**
* **Tempo Total Ponta a Ponta (Cloud Workflow + Cloud Run Job):** **`4 minutos e 40 segundos` (`280,50s`)**
* **Taxa de Processamento:** **~`6.205` expedientes/segundo** (~`29,5 MiB/s` de JSON bruto lido, limpo de HTML e filtrado com Aho-Corasick)
* **Resultados Gravados no Cloud SQL (`radar-pg-enterprise` `db-g1-small` com `0` deadlocks/retries):**
  * **Expedientes selecionados (`public.expediente`):** `34.921` (`2,44%` do total; `97,56%` descartados em RAM)
  * **Partes vinculadas (`public.parte_expediente`):** `354.457`
  * **Vínculos por OAB (`public.advogado_expediente` - Estágio 1):** `26.719`
  * **Vínculos Full-Text Aho-Corasick (`public.advogado_filtro_item_expediente` - Estágio 2):** `15.796`
  * **Micro-batches commitados:** `195` lotes (de 200 expedientes)

---

## 3. Arquitetura de Execução Paralela e Proteção de Escrita no Banco

```mermaid
flowchart LR
    CS["Cloud Scheduler\n(06:00 BRT)"]
    WF["Orquestrador\n(Cloud Workflows ou\norquestrador_djen.py)"]
    GCS["Cloud Storage (gs://diarios-dev)\n1.467 Arquivos .json/dia\n(6,65 GiB / 1,43M expedientes)"]

    subgraph Pool["Cloud Run Jobs (Sharding: ~49 Tasks | Max Parallelism = 4)"]
        W0["Worker 0 (Shard i%N==0)\nThreads GCS + Limpeza HTML\n+ OAB O(1) + Aho-Corasick"]
        W1["Worker 1 (Shard i%N==1)\nThreads GCS + Limpeza HTML\n+ OAB O(1) + Aho-Corasick"]
        WN["Worker N-1 (Shard i%N==N-1)\nThreads GCS + Limpeza HTML\n+ OAB O(1) + Aho-Corasick"]
    end

    CSQL[("Cloud SQL for PostgreSQL\nradar-pg-enterprise\n(35.247.218.210)")]

    CS -->|"1. Aciona"| WF
    WF -->|"2. Conta arquivos .json\ne calcula Shards (taskCount)"| GCS
    WF -->|"3. Dispara ~49 Shards\n(limitando 4 simultâneos)"| Pool
    GCS -->|"4. Cada Worker baixa\n~30 arquivos (~138 MiB)"| Pool
    Pool -->|"5. Connect-on-Write em lotes de 100\n(Ordenado anti-deadlock)"| CSQL
```

### Como maximizamos o processamento dos 1,43M de expedientes sem engargalar o PostgreSQL:
1. **Particionamento Determinístico em Round-Robin (Sharding `i % task_count == task_index`):**
   * Espalha uniformemente os tribunais gigantes (`TJSP` e `TJPR`, que têm 248 arquivos cada) entre todos os shards, evitando *data skew*.
   * Com `arquivos_por_shard = 30`, os **1.467 arquivos** são divididos em **49 shards** de ~30 arquivos (~138 MiB / ~29.190 expedientes por shard).
2. **Download Paralelo Intra-Worker (`--max-download-threads=4`):**
   * Dentro de cada instância do job, um `ThreadPoolExecutor` baixa e faz o parse de múltiplos arquivos `.json` do GCS simultaneamente.
3. **Filtro Pesado 100% na CPU Antes de Abrir Conexão com o Banco (*Connect-on-Write*):**
   * Os workers **não mantêm conexão aberta** com o PostgreSQL enquanto baixam os JSONs, limpam tags/entidades HTML (com *fast-path* para textos sem `<` ou `&`) e rodam o filtro $O(1)$ (`nr_oab + uf_oab`) e o **Autômato de Aho-Corasick** (`advogado_filtro_item`).
4. **4 Camadas de Proteção de Escrita no PostgreSQL:**
   * **Limite de Concorrência (`parallelism = 4` / `--max-concurrent-db-writers`):** Garante que no máximo `4` containers escrevam simultaneamente na instância `radar-pg-enterprise` (`db-g1-small`).
   * **Cache de Tabelas de Cabeçalho (`orgao`, `diario`, `edicao_diario`):** Faz upsert apenas 1 vez por combinação única e guarda os IDs em cache.
   * **Ordenação Determinística Anti-Deadlock:** Ordena por `(id_orgao, dt_disponibilizacao_diario, cd_expediente)` antes de gravar.
   * **Micro-Batches (`--db-batch-size=100` + `executemany` + `synchronous_commit = off`) + Retry com Exponential Backoff + Jitter.**

---

## 4. Estrutura de Arquivos do Projeto

```text
.
├── Dockerfile                          # Imagem Docker para o Cloud Run Job
├── README.md                           # Este guia de arquitetura, banco e execução
├── djen-exemplo.json                   # Arquivo de exemplo real do DJEN (CNJ)
├── orquestrador_djen.py                # Orquestrador paralelo (Multiprocess Local + Cloud Run Shards)
├── pipeline_djen_to_postgres.py        # Worker paralelo (Sharding + HTML Clean + OAB + Aho-Corasick)
├── radar-dados.zip                     # Arquivo zip original com a carga inicial
├── radar-schema-only.sql               # DDL completo do banco PostgreSQL (com constraints corrigidas)
├── requirements.txt                    # Dependências Python (google-cloud-storage, psycopg, pyahocorasick)
├── infra/
│   ├── main.tf                         # Recursos GCP (GCS, Cloud SQL, Cloud Run Job, Cloud Workflows, Scheduler)
│   ├── variables.tf                    # Variáveis do Terraform (bucket diarios-dev, tier db-g1-small, 48 tasks)
│   ├── outputs.tf                      # Outputs (IP do banco, connection name, bucket URL)
│   ├── workflow_orquestrador.yaml      # Definição do Google Cloud Workflows (Orquestrador Serverless)
│   └── provision_gcloud.sh             # Script de provisionamento via gcloud CLI
└── sql/
    ├── 00_schema_e_carga_inicial.sql   # Script consolidado (DDL + 5 cargas iniciais + setval sequences)
    ├── 01_ajustes_constraints.sql      # Migration avulsa de constraints UNIQUE
    └── dados_iniciais/                 # Arquivos descompactados do radar-dados.zip
        ├── radar-dados-seccional.sql   # 1 seccional (OAB-DF)
        ├── radar-dados-orgao.sql       # 96 órgãos/tribunais
        ├── radar-dados-diario.sql      # 83 diários
        ├── radar-dados-cidade.sql      # 5.463 cidades
        └── radar-dados-advogado.sql    # 9.692 advogados (OAB/DF)
```

---

## 5. Como Testar Localmente (Worker Único e Orquestrador Paralelo)

### 5.1. Simular o Orquestrador Multi-Processos Localmente
```bash
python3 orquestrador_djen.py \
  --mode=local-multiprocess \
  --simulate-local \
  --num-shards=4 \
  --max-concurrent-db-writers=2
```

### 5.2. Simular um Único Worker
```bash
python3 pipeline_djen_to_postgres.py --simulate-local --task-index=0 --task-count=1
```

### 5.3. Criar Ambiente Virtual Local (`.venv`)
```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

---

## 6. Como Fazer Build e Provisionar o Cloud Run Job + Orquestrador no GCP

### Passo 6.1: Criar o Repositório e Fazer Build da Imagem Docker (Artifact Registry)
```bash
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
gcloud artifacts repositories create radar-repo \
  --repository-format=docker \
  --location=southamerica-east1 \
  --project=techub-spanner-demo \
  --account=admin@revalino.altostrat.com \
  --description="Repositorio Docker do sistema Radar DJEN"

CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
gcloud builds submit \
  --project=techub-spanner-demo \
  --account=admin@revalino.altostrat.com \
  --tag southamerica-east1-docker.pkg.dev/techub-spanner-demo/radar-repo/djen-pipeline:latest .
```

### Passo 6.2: Reimportar o Schema / Carga Inicial no Cloud SQL (Caso Necessário)
O banco `radar` em `radar-pg-enterprise` **já está criado e populado**. Caso um dia precise recriar ou reimportar o [sql/00_schema_e_carga_inicial.sql](file:///Users/revalino/dev/pipeline/sql/00_schema_e_carga_inicial.sql) via Cloud SQL Import:
```bash
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
gcloud storage cp sql/00_schema_e_carga_inicial.sql "gs://diarios-dev/_bootstrap/00_schema_e_carga_inicial.sql" \
  --account="admin@revalino.altostrat.com" \
  --project="techub-spanner-demo"

CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
gcloud sql import sql radar-pg-enterprise "gs://diarios-dev/_bootstrap/00_schema_e_carga_inicial.sql" \
  --database=radar \
  --user=postgres \
  --account="admin@revalino.altostrat.com" \
  --project="techub-spanner-demo"
```

---

## 7. Como Executar o Pipeline em Paralelo Sobre o Bucket `diarios-dev`

### Estrutura no Bucket (`gs://diarios-dev`)
`gs://diarios-dev/<yyyymmdd>/<tribunal>/<arquivos.json>`
* **Um tribunal específico (ex.: `TJDFT` — 12 arquivos / 11.351 expedientes):** `gs://diarios-dev/20261113/TJDFT/*.json`
* **Todos os 65 tribunais da data (`20261113` — 1.467 arquivos / 1.430.315 expedientes):** `gs://diarios-dev/20261113/*/*.json`

### 7.1. Opção 1: Disparar o Orquestrador Serverless no GCP (Cloud Workflows)
* **Para processar TODOS os 65 tribunais de uma data (`20261113`):**
  ```bash
  CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
  gcloud workflows run workflow-orquestrador-djen \
    --location=southamerica-east1 \
    --project=techub-spanner-demo \
    --account=admin@revalino.altostrat.com \
    --data='{"bucket_name":"diarios-dev","data_ref":"20261113","arquivos_por_shard":30,"max_tasks":60}'
  ```
* **Para processar APENAS um tribunal específico (`TJDFT`) na data `20261113`:**
  ```bash
  CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
  gcloud workflows run workflow-orquestrador-djen \
    --location=southamerica-east1 \
    --project=techub-spanner-demo \
    --account=admin@revalino.altostrat.com \
    --data='{"bucket_name":"diarios-dev","data_ref":"20261113","tribunal":"TJDFT","arquivos_por_shard":30,"max_tasks":60}'
  ```

### 7.2. Opção 2: Usar o Orquestrador Python (`orquestrador_djen.py`)
* **Para calcular os shards e disparar o Cloud Run Job no GCP:**
  ```bash
  .venv/bin/python orquestrador_djen.py \
    --mode=cloud-run \
    --project-id="techub-spanner-demo" \
    --region="southamerica-east1" \
    --gcs-bucket="diarios-dev" \
    --data-ref="20261113" \
    --arquivos-por-shard=30 \
    --max-concurrent-db-writers=4
  ```
* **Para rodar apenas o `TJDFT` do dia `20261113` gravando em `radar-pg-enterprise` (`35.247.218.210`):**
  ```bash
  .venv/bin/python orquestrador_djen.py \
    --mode=local-multiprocess \
    --gcs-bucket="diarios-dev" \
    --data-ref="20261113" \
    --tribunal="TJDFT" \
    --postgres-dsn="postgresql://radar:Radar@2026!Djen@35.247.218.210:5432/radar" \
    --num-shards=4 \
    --max-concurrent-db-writers=2
  ```
