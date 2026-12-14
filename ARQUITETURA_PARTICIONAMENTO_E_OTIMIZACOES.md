# Arquitetura de Particionamento Bidimensional (Arquivos $\times$ Palavras-Chave) e Otimizações de Escala

Este documento detalha a arquitetura de **Particionamento Unificado (Opções A + B combinadas)** implementada para escalar o processamento diário do DJEN (`1,43 milhão` de expedientes / `6,65 GiB` por dia) desde milhares até **dezenas de milhões de palavras-chave (`advogado_filtro_item`)**, mantendo o uso de memória RAM constante por container e protegendo o banco de dados **Cloud SQL for PostgreSQL (`radar-pg-enterprise`)**.

---

## 1. O Problema de Escala em Sistemas de Clipping Jurídico ($N \text{ Textos} \times M \text{ Termos}$)

Em um dia típico no Brasil (`1.467` arquivos JSON, `1.430.315` expedientes), o pipeline precisa cruzar cada publicação contra duas bases:
1. **Estágio 1 (Estruturado):** Carteira de advogados (`public.advogado` por `uf_oab + nr_oab`).
2. **Estágio 2 (Full-Text Search):** Regras de recorte (`public.advogado_filtro_item` com operadores `'E'` e `'OU'` sobre nomes de partes, nomes de clientes, CPFs, CNPJs, números de processo e OABs no meio do texto livre).

Quando a base de filtros (`M`) cresce para **centenas de milhares ou milhões de palavras-chave**, surgem três desafios clássicos:
1. **Tempestade de Conexões na Largada (*Thundering Herd*):** Se 49 containers paralelos fizerem `SELECT` de 1 milhão de filtros no PostgreSQL ao mesmo tempo, o banco precisará transmitir 49 milhões de registros pela rede antes mesmo de o processamento começar.
2. **Recompilação Redundante de CPU:** Todos os 49 containers gastariam CPU e tempo compilando exatamente a mesma árvore (Trie) de Aho-Corasick 49 vezes.
3. **Estouro de Memória RAM (*Out-of-Memory*):** Acima de ~2 milhões de termos (~850 MB a 1 GB por Trie compilada), um único autômato deixa de caber com folga em containers leves de `2 GiB` de RAM.

---

## 2. A Solução Implementada: Snapshot Pré-Compilado no GCS (Opção A) + Sharding Elástico de Palavras-Chave (Opção B)

Unificamos as **Opções A e B** sob o comando de **um único Orquestrador** (`workflow-orquestrador-djen` no Cloud Workflows e `orquestrador_djen.py`), dividindo a execução em **duas fases coordenadas**:

```mermaid
flowchart TD
    ORQ["Orquestrador Único\n(workflow-orquestrador-djen / orquestrador_djen.py)"]

    subgraph Fase1["Fase 1: Index Builder & Keyword Sharding (1 Task - WORKER_MODE=build_index)"]
        PG_READ[("Cloud SQL PostgreSQL\n(1 única leitura SQL)")]
        BLD["Index Builder\n• Compila Hash Table O(1) de OABs\n• Divide filtros em K partições de até 250k termos\n• Compila K Autômatos Aho-Corasick em C"]
        GCS_CACHE["GCS Index Cache (gs://diarios-dev/_cache/yyyymmdd/)\n• manifest.json\n• advogados_oab.bin\n• aho_part_0.bin ... aho_part_K-1.bin"]
        PG_READ -->|"1 conexão única"| BLD -->|"Upload binário"| GCS_CACHE
    end

    subgraph Fase2["Fase 2: Workers de Processamento Paralelo (49 Shards - WORKER_MODE=process_shard)"]
        GCS_JSON["GCS: 1.467 Arquivos .json\n(6,65 GiB / 1,43M expedientes)"]
        W["Workers Paralelos (Shard 0 .. F-1)\n1. Baixam advogados_oab.bin do GCS (0 queries no Postgres!)\n2. Baixam e limpam HTML de sua fatia (~30 arquivos JSON)\n3. Avaliam K partições Aho-Corasick sob demanda\n4. Liberam RAM a cada partição"]
        PG_WRITE[("Cloud SQL PostgreSQL\n(Escrita em Micro-Batches Ordenados)")]
        GCS_JSON --> W
        GCS_CACHE -->|"Download rápido\n(banda ilimitada GCS)"| W
        W -->|"Connect-on-Write\n(apenas matches)"| PG_WRITE
    end

    ORQ -->|"Passo 1: Dispara Build"| Fase1
    Fase1 -->|"Retorna K partições"| ORQ
    ORQ -->|"Passo 2: Calcula F Shards e Dispara"| Fase2
```

---

### 2.1. Como funciona a Fase 1 (`--build-index-cache` / `WORKER_MODE=build_index`)
Antes de iniciar a leitura dos 1.467 arquivos JSON, o orquestrador executa **1 única task** em modo `build_index`:
1. Abre **1 única conexão** com o Cloud SQL (`radar-pg-enterprise`) e lê `public.advogado` e `public.advogado_filtro_item`.
2. Gera e serializa o dicionário $O(1)$ de OABs em `gs://diarios-dev/_cache/<yyyymmdd>/advogados_oab.bin`.
3. Particiona os filtros ativos em blocos de tamanho máximo `MAX_FILTROS_POR_PARTICAO` (padrão: **`250.000` filtros por partição**, ocupando no máximo ~`90–100 MB` de RAM por partição):
   $$K = \left\lceil \frac{\text{Total de Filtros Ativos}}{\text{MAX\_FILTROS\_POR\_PARTICAO}} \right\rceil$$
4. Para cada partição $p \in [0 \dots K-1]$, compila o autômato Aho-Corasick (`AhoCorasickMatcher` / `pyahocorasick` em C) e salva o binário pré-compilado em `gs://diarios-dev/_cache/<yyyymmdd>/aho_part_<p>.bin`.
5. Publica o arquivo `gs://diarios-dev/_cache/<yyyymmdd>/manifest.json` com os metadados e URIs das partições.

---

### 2.2. Como funciona a Fase 2 nos Workers (`WORKER_MODE=process_shard`)
Os **49 containers paralelos** iniciam em modo `process_shard` recebendo `INDEX_CACHE_GCS_PREFIX=gs://diarios-dev/_cache/<yyyymmdd>`:

1. **Zero `SELECT` no PostgreSQL na Largada:**
   * Os 49 containers **não conectam no PostgreSQL ao iniciar**. Eles baixam `manifest.json` e `advogados_oab.bin` diretamente do Cloud Storage em ~150ms.
2. **Download e Limpeza de HTML Uma Única Vez por Arquivo:**
   * Cada worker baixa apenas a sua fatia Round-Robin de ~30 arquivos JSON (`indice_arquivo % F == shard_arquivo`), limpa tags/entidades HTML uma única vez e executa o Estágio 1 (`nr_oab + uf_oab`).
3. **Execução Elástica das $K$ Partições Aho-Corasick (2 Modos Suportados):**
   * **Modo Streaming de Partições (Padrão — Ideal para $1 \le K \le 10$):**
     Com os ~30 arquivos do shard já limpos e normalizados em memória, o worker carrega `aho_part_0.bin` do GCS, varre os textos em passada única, acumula os IDs de filtro que deram *match*, e **descarta `aho_part_0.bin` da memória (`del` + `gc.collect()`)** antes de carregar `aho_part_1.bin`!
     * *Vantagem:* O consumo de memória RAM do container permanece **plano e constante (~200 MB)** mesmo que existam **2,5 milhões de filtros divididos em 10 partições**, e os `6,65 GiB` de arquivos JSON são baixados e limpos de HTML **apenas 1 vez**!
   * **Modo Grade Bidimensional $F \times K$ (`--keyword-partition-index` / `KEYWORD_PARTITION_COUNT` — Ideal para $K > 10$):**
     Se o número de partições $K$ for muito alto e você quiser paralelizar também o tempo de CPU das partições em containers distintos, o mesmo orquestrador pode disparar $F \times K$ tasks, onde cada container calcula automaticamente:
     $$\text{file\_shard} = \lfloor \text{task\_index} / K \rfloor, \quad \text{kw\_partition} = \text{task\_index} \bmod K$$

---

## 3. Resumo de Todas as 8 Otimizações Implementadas no Código

| # | Otimização | Onde está implementada | Ganho Prático |
| :-: | :--- | :--- | :--- |
| **1** | **Sharding Round-Robin de Arquivos (`idx % F == i`)** | `selecionar_fatia_do_shard()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Elimina o *data skew* de `TJPR` e `TJSP` (que detêm 34,6% dos processos do país), distribuindo suas 496 páginas igualmente entre todos os workers. |
| **2** | **Snapshot Pré-Compilado no GCS (Opção A)** | `construir_e_publicar_cache_indices_gcs()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Reduz de `49` para **`1`** a leitura de advogados e filtros no PostgreSQL e evita recompilar a Trie 49 vezes. |
| **3** | **Particionamento Elástico de Palavras-Chave (Opção B)** | `carregar_particao_aho_do_gcs()` + loop de partições em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Limita cada autômato a `250.000` filtros (~100 MB RAM), permitindo escalar para milhões de palavras-chave em containers de `2 GiB`. |
| **4** | **Avaliação Booleana Esparsa $O(\text{matches})$** | `avaliar_filtros_no_expediente()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Em vez de iterar sobre todos os filtros da partição, extrai o `item_id` diretamente da chave encontrada pelo Aho-Corasick (`"501:1"` $\rightarrow$ `mapa_filtros[501]`). |
| **5** | **Fast-Path de Limpeza HTML (`'<' in txt or '&' in txt`)** | `limpar_html_texto()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Evita rodar expressões regulares pesadas e `html.unescape` nos textos que já são texto puro, acelerando a limpeza em ~8x. |
| **6** | **Download Paralelo Intra-Worker (`ThreadPoolExecutor`)** | `ler_payloads_json_do_gcs_paralelo()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Baixa e parseia 8 arquivos JSON simultaneamente por container, saturando a rede interna de alta velocidade do GCP. |
| **7** | **Connect-on-Write + Controle de Paralelismo (`parallelism=16`)** | `gravar_expedientes_filtrados_postgres()` + Cloud Run Job | Só abre conexão com o PostgreSQL quando toda a filtragem em RAM já terminou e apenas se houver expedientes selecionados. |
| **8** | **Ordenação Anti-Deadlock + Micro-Batches (`synchronous_commit=off`)** | `gravar_expedientes_filtrados_postgres()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py) | Ordena por `(id_orgao, dt_disponibilizacao, cd_expediente)`, faz cache de cabeçalhos e usa `executemany` em lotes de 200 com `0` deadlocks. |

---

## 4. Benchmark Real Executado com 9.692 Filtros Ativos (`2026-11-10` — Brasil Inteiro)

Após popular `public.advogado_filtro` e `public.advogado_filtro_item` via [sql/02_seed_filtros_advogados.sql](file:///Users/revalino/dev/pipeline/sql/02_seed_filtros_advogados.sql) com **`9.692` regras compostas (`NOME_ADV OU OAB_ADV`, gerando `~67.800` padrões/variantes compilados no Autômato de Aho-Corasick)**, foi executado o processamento completo do dia **`20261110` (`1.232` arquivos JSON / `6,16 GiB`)**:

* **Execução Cloud Workflow:** `c2368a82-d648-4958-a863-981bb660cf27` (`SUCCEEDED`)
* **Fase 1 — Index Builder (`job-radar-djen-pipeline-rmkp7`):**
  * Leu os `9.692` advogados e os `9.692` filtros do PostgreSQL, compilou o Autômato Aho-Corasick em C e publicou `advogados_oab.bin` + `aho_part_0.bin` + `manifest.json` em `gs://diarios-dev/_cache/20261110` em apenas **`2,469 segundos`**!
* **Fase 2 — 42 Shards Paralelos (`job-radar-djen-pipeline-hp2w6`):**
  * **Status:** **`42 / 42` shards concluídos com 100% de sucesso (`0` erros, `0` retries/deadlocks)**
  * **Tempo de execução do Cloud Run Job (Fase 2):** **`12 minutos e 09 segundos` (`12m 09,84s`)**
  * **Tempo Total Ponta a Ponta (Fase 1 + Fase 2 no Workflow):** **`13 minutos e 05 segundos` (`785,41s`)**

| Métrica Consolidada (`2026-11-10` — `9.692` Filtros Aho-Corasick) | Valor Medido |
| :--- | ---: |
| **Arquivos JSON Processados (`gs://diarios-dev/20261110/*/*.json`)** | **`1.232` arquivos (`6,16 GiB`)** |
| **Total de Publicações Varridas** | **`1.195.846` expedientes** |
| **Expedientes Selecionados e Gravados (`public.expediente`)** | **`105.887` (`8,85%`)** |
| **Partes Gravadas (`public.parte_expediente`)** | **`614.173`** |
| **Vínculos por OAB Estruturada (`public.advogado_expediente` — Estágio 1)** | **`26.504`** |
| **Vínculos Full-Text Aho-Corasick (`public.advogado_filtro_item_expediente` — Estágio 2)** | **`124.882`** |
| **Total de Registros Persistidos no Cloud SQL (`db-g1-small`)** | **`871.446` linhas (`546` batches)** |
| **Erros, Deadlocks ou Retries de Contenção** | **`0`** |

---

## 5. Comandos para Executar o Fluxo Completo (Opções A + B)

### 4.1. Via Orquestrador Serverless no GCP (Cloud Workflows)
O próprio `workflow-orquestrador-djen` executa automaticamente a **Fase 1 (`build_index`)** e em seguida dispara os **49 Shards da Fase 2 (`process_shard`)**:
```bash
CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:+$CLOUDSDK_METRICS_ENVIRONMENT }datacloud.antigravity" \
gcloud workflows run workflow-orquestrador-djen \
  --location=southamerica-east1 \
  --project=techub-spanner-demo \
  --account=admin@revalino.altostrat.com \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","arquivos_por_shard":30,"max_tasks":50,"max_filtros_por_particao":250000}'
```

### 4.2. Via Linha de Comando / Orquestrador Python (`orquestrador_djen.py`)
```bash
# Construir manualmente o cache particionado de índices no GCS (Fase 1):
python3 pipeline_djen_to_postgres.py \
  --worker-mode=build_index \
  --gcs-bucket="diarios-dev" \
  --data-ref="20261113" \
  --max-filtros-por-particao=250000 \
  --postgres-dsn="postgresql://radar:Radar2026Djen@35.247.218.210:5432/radar"

# Executar um worker lendo diretamente do cache pré-compilado no GCS (Fase 2):
python3 pipeline_djen_to_postgres.py \
  --worker-mode=process_shard \
  --gcs-bucket="diarios-dev" \
  --data-ref="20261113" \
  --index-cache-gcs-prefix="gs://diarios-dev/_cache/20261113" \
  --postgres-dsn="postgresql://radar:Radar2026Djen@35.247.218.210:5432/radar"
```
