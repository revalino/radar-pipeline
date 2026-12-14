# Arquitetura de Máxima Performance e Idempotência — Pipeline DJEN (Opção B)

Documentação técnica completa das soluções de engenharia adotadas no pipeline **DJEN → Google Cloud Storage → Cloud Workflows + Cloud Run Jobs (Python) → Cloud SQL for PostgreSQL 17**, projetado para processar **~1,43 milhão de expedientes/dia (`1.467` arquivos JSON / `6,65 GiB`/dia)** com tempo mínimo de execução, escalabilidade multi-ano e **idempotência ponta a ponta** (em nível de arquivo, shard, transação e partição).

---

## 1. Contexto, Volumetria e Premissas de Negócio

| Dimensão | Cenário / Premissa |
| :--- | :--- |
| **Volume Diário Nacional** | `~1.430.315` publicações em `1.467` arquivos `.json` (`~6,65 GiB`/dia, `~146 GiB`/mês) distribuídos em `65` órgãos/tribunais |
| **Assimetria (*Data Skew*)** | `TJPR` + `TJSP` concentram `34,6%` de todas as publicações do Brasil (`496` arquivos) |
| **Formato de Entrada** | `gs://<bucket>/<yyyymmdd>/<tribunal>/*.json` (data sempre no formato estrito `yyyymmdd`) |
| **Chave Primária (`expediente.id`)** | Mantida como *surrogate key* `bigint` via `public.seq_expediente` (não utiliza `cd_expediente` como PK, preservando compatibilidade com futuras fontes além do DJEN) |
| **Tabelas Pré-Populadas** | `public.orgao` e `public.diario` vêm pré-cadastradas (zero escrita nessas tabelas durante o pipeline) |
| **Escopos Suportados** | Execução do **dia completo** (todos os tribunais) **e** execução de **tribunal isolado** (`--tribunal=TJDFT`) em uma data específica |
| **Banco Destino** | Cloud SQL for PostgreSQL 17 Enterprise (`radar-pg-enterprise`) |

---

## 2. Arquitetura Geral em 3 Fases

A execução é dividida em **3 fases coordenadas** pelo [infra/workflow_orquestrador.yaml](file:///Users/revalino/dev/pipeline/infra/workflow_orquestrador.yaml) (ou [orquestrador_djen.py](file:///Users/revalino/dev/pipeline/orquestrador_djen.py)), todas implementadas no mesmo container ([pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py)) alternando via `WORKER_MODE`:

```mermaid
flowchart TD
    SCHED["Cloud Scheduler (06:00 BRT)\nou Execução Manual / CLI"]
    WF["Orquestrador Serverless\nCloud Workflows / orquestrador_djen.py"]
    GCS_RAW["Cloud Storage: JSONs Brutos\ngs://diarios-dev/yyyymmdd/tribunal/*.json"]

    SCHED --> WF
    WF -->|"Lista objetos do escopo"| GCS_RAW

    subgraph F1["FASE 1: prepare_run (1 única task — Zero concorrência)"]
        F1_CHK["1. Compara blobs GCS (gcs_generation)\ncom public.controle_arquivo_djen"]
        F1_ED["2. Cria public.edicao_diario 1 única vez\n(INSERT ... WHERE NOT EXISTS)"]
        F1_STG["3. Cria/preserva 4 tabelas staging.*_YYYYMMDD\n(Sem índices e sem FKs)"]
        F1_IDX["4. Lê advogado_filtro_item JOIN advogado_filtro (S1..S5)\nCompila filtros_diretos.bin (S1/S2/S3) + K Aho (S4/S5)"]
        F1_CHK --> F1_ED --> F1_STG --> F1_IDX
    end

    GCS_CACHE["GCS Cache Pré-Compilado (v4)\ngs://diarios-dev/_cache/yyyymmdd/\n• manifest.json (+ edicoes_por_orgao)\n• filtros_diretos.bin (S1/S3 OAB + S2 Processo)\n• aho_part_0..K-1.bin (S4 Exata + S5 Google-like)"]

    WF -->|"Dispara Fase 1 (taskCount=1)"| F1
    F1_IDX -->|"Upload binário"| GCS_CACHE

    DEC_SKIP{"manifest.skip_run == true?\n(100% PUBLICADO e inalterado)"}
    WF -->|"Lê manifest.json"| DEC_SKIP
    DEC_SKIP -->|"Sim"| END_SKIP(["Encerra em ~2s\nSTATUS: SKIPPED_IDEMPOTENT"])

    DEC_PEND{"arquivos_pendentes == 0?\n(Todos já em CARREGADO_STAGING)"}
    DEC_SKIP -->|"Não"| DEC_PEND

    subgraph F2["FASE 2: process_shard (F Shards Paralelos em Round-Robin)"]
        W0["Shard 0 (idx % F == 0)\n1. Pula arquivos já controlados\n2. Download paralelo + S1/S2/S3 O(1) no JSON\n3. HTML Clean + S4/S5 Aho-Corasick RAM\n4. 1 TX: nextval + 4x COPY + controle"]
        W1["Shard 1 (idx % F == 1)\n1. Pula arquivos já controlados\n2. Download paralelo + S1/S2/S3 O(1) no JSON\n3. HTML Clean + S4/S5 Aho-Corasick RAM\n4. 1 TX: nextval + 4x COPY + controle"]
        WN["Shard F-1 (idx % F == F-1)\n1. Pula arquivos já controlados\n2. Download paralelo + S1/S2/S3 O(1) no JSON\n3. HTML Clean + S4/S5 Aho-Corasick RAM\n4. 1 TX: nextval + 4x COPY + controle"]
    end

    DEC_PEND -->|"Não (F = ceil(pendentes / 30))"| F2
    GCS_RAW -->|"Apenas arquivos pendentes"| F2
    GCS_CACHE -->|"Download rápido (0 SELECT em filtros/diario)"| F2

    PG_STG[("PostgreSQL: Schema staging\n• staging.expediente_YYYYMMDD\n• staging.parte_expediente_YYYYMMDD\n• staging.advogado_expediente_YYYYMMDD\n• staging.advogado_filtro_item_expediente_YYYYMMDD")]
    PG_CTRL[("PostgreSQL: Controle\npublic.controle_arquivo_djen")]

    F2 -->|"4x COPY puro (sem índices/FKs)"| PG_STG
    F2 -->|"Checkpoint na MESMA TX"| PG_CTRL

    subgraph F3["FASE 3: finalize_partition (1 única task)"]
        F3_VAL["1. Valida 100% dos arquivos no controle"]
        F3_DED["2. Consolida eventual (edicao, nr_processo, cd_expediente)\nduplicado entre arquivos (~20ms fast-path)"]
        F3_PUB["3. Publicação Atômica:\n• Dia novo / --force-reprocess completo:\n  CREATE INDEX em lote + CHECK + ATTACH PARTITION\n• Tribunal isolado em dia já publicado:\n  Merge set-based na partição existente"]
        F3_ANA["4. status = PUBLICADO + ANALYZE"]
        F3_VAL --> F3_DED --> F3_PUB --> F3_ANA
    end

    DEC_PEND -->|"Sim (pula direto p/ Fase 3)"| F3
    F2 -->|"Todos os shards concluídos"| F3
    PG_STG --> F3
    F3 --> PG_PUB[("PostgreSQL: Tabelas Particionadas\npublic.expediente (RANGE dt_disponibilizacao)\npublic.parte_expediente\npublic.advogado_expediente\npublic.advogado_filtro_item_expediente")]
```

---

## 3. Fluxo Temporal de Interações (Sequência)

O diagrama abaixo mostra exatamente quantas interações cada componente realiza com o PostgreSQL e o Cloud Storage. Note que a tabela `public.advogado` **não é lida em nenhuma fase**, e na **Fase 2** os 49 shards **não fazem nenhum `SELECT` ou `INSERT` em `advogado_filtro`, `advogado_filtro_item`, `orgao`, `diario` ou `edicao_diario`**, executando apenas **1 leitura leve no controle de arquivos** e **1 única transação atômica de escrita (`COPY` + checkpoint)**.

```mermaid
sequenceDiagram
    autonumber
    participant WF as Cloud Workflows
    participant GCS as Cloud Storage
    participant F1 as Cloud Run (Fase 1)
    participant F2 as Cloud Run (N Shards Fase 2)
    participant F3 as Cloud Run (Fase 3)
    participant PG as Cloud SQL PostgreSQL 17

    WF->>GCS: Lista blobs em yyyymmdd/[tribunal]/
    WF->>F1: Executa taskCount=1 (WORKER_MODE=prepare_run)

    F1->>PG: SELECT controle_arquivo_djen + to_regclass(public/staging)
    alt 100% já PUBLICADO com mesmo gcs_generation
        F1->>GCS: Upload manifest.json (skip_run=true)
        WF->>GCS: Lê manifest.json
        WF-->>WF: Retorna SKIPPED_IDEMPOTENT (~2s)
    else Há arquivos pendentes ou retomada
        F1->>PG: 1x INSERT edicao_diario (WHERE NOT EXISTS) + SELECT mapa
        F1->>PG: CREATE TABLE IF NOT EXISTS staging.*_YYYYMMDD (sem índices/FKs)
        F1->>PG: 1x SELECT streaming advogado_filtro_item JOIN advogado_filtro (vigentes)
        F1->>GCS: Upload filtros_diretos.bin (S1/S2/S3) + aho_part_*.bin (S4/S5) + manifest.json

        WF->>GCS: Lê manifest.json (obtém arquivos_pendentes)
        WF->>F2: Dispara F = ceil(arquivos_pendentes / 30) shards (WORKER_MODE=process_shard)

        par Execução paralela em F containers
            F2->>GCS: Download manifest.json (+ edicoes_por_orgao), filtros_diretos.bin, aho_part_*.bin
            F2->>PG: 1x SELECT controle_arquivo_djen (pula arquivos já carregados)
            F2->>GCS: Download paralelo (8 threads) APENAS dos JSONs pendentes
            F2->>F2: S1/S2/S3 O(1) no JSON + Fast-Path HTML Clean + S4/S5 Aho-Corasick RAM
            F2->>PG: BEGIN -> 1x nextval(seq_expediente, N) -> 4x COPY staging -> INSERT controle_arquivo_djen -> COMMIT
        end

        WF->>F3: Executa taskCount=1 (WORKER_MODE=finalize_partition)
        F3->>PG: Valida 100% dos arquivos em controle_arquivo_djen
        F3->>PG: Dedup defensivo na staging (fast-path ~20ms)
        F3->>PG: Cria PK, UK, índices secundários e CHECK em lote na staging
        F3->>PG: BEGIN -> [DETACH/DROP se replace] -> SET SCHEMA public -> ATTACH PARTITION -> status=PUBLICADO -> COMMIT
        F3->>PG: ANALYZE nas 4 partições do dia
    end
```

---

## 3.1. Motor de Pesquisa Unificado por `advogado_filtro.cd_tipo` (`S1`..`S5`)

Todos os expedientes selecionados são gravados a partir de matches em `public.advogado_filtro_item` (cujos pais `advogado_filtro` e o próprio item estejam vigentes contra `now()`), gravando cada match em `public.advogado_filtro_item_expediente` e todos os advogados do expediente em `public.advogado_expediente` (sem `id_advogado`):

| `cd_tipo` | Motor / Complexidade | Campo Alvo no JSON | Regra de Matching |
| :-: | :--- | :--- | :--- |
| **`S1`** e **`S3`** | Hash O(1) em `filtros_diretos.bin` *(fora da Trie)* | `destinatarioadvogados[].advogado.{uf_oab, numero_oab}` | String `UF + numero` (ex.: `DF002345` → `DF2345`, `SP4348A` → `SP4348`): descarta letras finais e zeros à esquerda do número (no filtro e no JSON). |
| **`S2`** | Hash O(1) em `filtros_diretos.bin` *(fora da Trie)* | `numero_processo` *(fallback: `numeroprocessocommascara`)* | Igualdade exata comparando apenas dígitos (remove máscara/pontuação de ambos os lados). |
| **`S4`** | Aho-Corasick em C (`aho_part_*.bin`) | Corpus normalizado (`S4`/`S5`) | Pesquisa **exata** (insensível a maiúsculas/acentos, fronteira de palavra nos dois lados, sem interpretar `+`, `-`, `*`, `"` como operadores). Hit direto sem pós-verificação. |
| **`S5`** | Aho-Corasick em C + Pós-verificação (`aho_part_*.bin`) | Corpus normalizado (`S4`/`S5`) | Pesquisa **inteligente (Google-like)**: `"..."` agrupa frases com espaço; espaço fora de aspas = `OR`; `+` = `AND` (precedência maior que `OR`); `-` = `NOT` global (`A + B C - D` ≡ `((A AND B) OR C) AND NOT D`; hífen interno como `INTIME-SE` é literal); `*` posicional (`termo*` começa com, `*termo` termina com, `*termo*` contém, `"A * B"` trecho intermediário no corpus). |

> **Composição do Corpus de `S4` e `S5`:** `texto` (sem HTML) + `siglaTribunal` + `tipoComunicacao` + `nomeOrgao` + `numero_processo` + `numeroprocessocommascara` + `destinatarios[].nome` + `destinatarioadvogados[].advogado.nome` + `UF+numero_limpo` (sempre `UF+numero`, ex.: `DF28787`, sem `numero+UF`).

---

## 4. Todas as Otimizações de Performance Implementadas

As otimizações atuam em **todas as camadas do pipeline** — da distribuição dos arquivos no GCS até a forma física como o PostgreSQL grava páginas em disco e constrói árvores B-tree.

### 4.1. Camada de Leitura, CPU e Memória (Shards Python)

| # | Otimização | Onde está no código | Por que acelera |
| :-: | :--- | :--- | :--- |
| **1** | **Sharding Round-Robin por Arquivo (`idx % F == i`)** | `selecionar_fatia_do_shard()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L1645) | Neutraliza o *data skew* de `TJSP` e `TJPR` (248 arquivos cada), espalhando-os igualmente entre todos os workers. |
| **2** | **Download Paralelo Intra-Worker (`ThreadPoolExecutor`)** | `ler_payloads_json_do_gcs_paralelo()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L1718) | Baixa e faz parse JSON de `8` arquivos simultaneamente por container, saturando a banda interna do GCP. |
| **3** | **Fast-Path de Limpeza HTML + Strip de `\x00`** | `limpar_html_texto()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L195) | Só aciona regex e `html.unescape` quando `'<' in txt or '&' in txt` (~8× mais rápido) e remove NUL bytes que abortariam o `COPY`. |
| **4** | **Separação `S1`/`S2`/`S3` O(1) + `S4`/`S5` Aho-Corasick com Âncora, Bitmask de Fronteira e Pós-verificação** | `buscar_matches_diretos_json()` ([L528](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L528)), `construir_indice_filtros_aho_corasick()` ([L841](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L841)) e `avaliar_filtros_no_expediente()` ([L979](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L979)) | `S1`/`S3` (OAB) e `S2` (Processo) saem da Trie e rodam em `O(1)` direto no JSON. Apenas `S4` e `S5` entram no autômato em C com chaves inteiras (zero `mapa_regras`, zero `.split(":")`, bitmask de fronteira por padrão para `*`) e **Âncora + Pós-verificação** (em ramos `S5`, apenas o termo mais raro entra na Trie; demais `+`, `-` e `"A * B"` só rodam nos candidatos). |
| **5** | **Snapshot Pré-Compilado v4 em Streaming + Anti-*Thundering Herd*** | `construir_e_publicar_cache_indices_gcs()` ([L1043](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L1043)) e guarda da Fase 2 ([L3272-L3306](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L3272-L3306)) | Fase 1 faz **1 única varredura em streaming** (`fetchmany(50_000)` via cursor nomeado, sem `dict_row` e zero leitura de `public.advogado`) validando vigência em `advogado_filtro` e `advogado_filtro_item`, publica `filtros_diretos.bin` e libera cada `aho_part_<p>.bin` (`250.000` filtros + `gc.collect()`). Na Fase 2, o cache GCS é auto-resolvido e fallback direto ao Postgres é **bloqueado** quando `task_count > 1`. |
| **6** | **Dimensionamento Dinâmico por Arquivos Pendentes** | `calcular_shards_dinamicos` em [infra/workflow_orquestrador.yaml](file:///Users/revalino/dev/pipeline/infra/workflow_orquestrador.yaml#L136-L139) | Calcula `F = ceil(arquivos_pendentes / arquivos_por_shard)`. Em retomada onde faltam 30 arquivos, sobe apenas **1 container** (e não 49); se faltam 0 arquivos, pula a Fase 2 inteira. |

---

### 4.2. Camada de Banco de Dados (PostgreSQL 17 — Onde está o maior ganho)

| # | Otimização | Onde está no código / SQL | Ganho prático |
| :-: | :--- | :--- | :--- |
| **7** | **Zero escrita em `orgao` e `diario` + Pré-criação única de `edicao_diario` na Fase 1** | `_preparar_edicoes_diario_fase1()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L1934) | Elimina ~150 round-trips por shard, zera a contenção de escrita em `edicao_diario` entre os 49 shards e evita desperdiçar ~3.100 valores/dia de `seq_edicao_diario`. O mapa `{id_orgao: id_edicao_diario}` (< 1 KB) vai dentro do `manifest.json`. |
| **8** | **Reserva em Lote de `seq_expediente` + Sequências 64-bit com `CACHE`** | [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql#L55-L98) e `gravar_shard_staging_copy_postgres()` ([L2352-L2356](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2352-L2356)) | Mantém `expediente.id` como *surrogate key* `bigint` (sem usar `cd_expediente` como PK), mas pede `N` IDs em **1 única query** (`SELECT nextval('public.seq_expediente') FROM generate_series(1, N)`), quebrando a dependência de `RETURNING` e permitindo `COPY` direto nas 4 tabelas. `NO MAXVALUE` evita estouro de 32 bits e `CACHE 1000`/`5000` elimina contention de sequência. |
| **9** | **4× `COPY ... FROM STDIN` Paralelos em `staging` (Sem Índices / Sem FKs)** | `gravar_shard_staging_copy_postgres()` em [pipeline_djen_to_postgres.py](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2358-L2429) | Substitui centenas de milhares de `INSERT`s individuais via `executemany` (ex.: 614 mil linhas só em `parte_expediente`) por 4 fluxos binários/texto `COPY`. Múltiplos `COPY`s simultâneos na mesma tabela usam lock `ROW EXCLUSIVE` (não se bloqueiam) e escrevem páginas sequenciais puras no heap, sem manter B-trees nem validar FKs linha a linha. |
| **10** | **Criação de Índices em Lote (`CREATE INDEX`) + `CHECK` + `ATTACH PARTITION`** | `_construir_indices_e_checks_staging()` ([L2619](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2619)) e `finalizar_particao_dia_postgres()` ([L2739](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2739)) | Construir B-tree de uma vez (*bottom-up sort* em memória com `maintenance_work_mem = '128MB'`) é drasticamente mais rápido e gera índices mais compactos do que inserir linha a linha. A constraint `CHECK (dt_disponibilizacao IS NOT NULL AND dt >= D AND dt < D+1)` faz o `ATTACH PARTITION` **pular o full table scan**, anexando a partição em milissegundos. |
| **11** | **Particionamento Declarativo Diário (`PARTITION BY RANGE`) com Coluna Líder Otimizada** | [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql#L131-L234) | Mantém a partição e os índices do dia sempre minúsculos e **100% na RAM** mesmo após anos de operação (sem degradação de performance ao longo do tempo). Colocar `id` / `id_edicao_diario` / `id_expediente` **antes** de `dt_disponibilizacao` nas PKs/UKs garante uso de B-tree mesmo em queries sem filtro de data. Expurgo histórico vira `DROP PARTITION` instantâneo (zero `DELETE`/`VACUUM`). |
| **12** | **Remoção de Índices Redundantes na Fase 3** | [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql#L140-L234) | Como `uk_expediente` lidera por `id_edicao_diario`, `uk_parte_expediente`, `uk_advogado_expediente` e `uk_advogado_filtro_item_expediente` lideram por `id_expediente`, dispensam-se índices duplicados sobre essas colunas líderes na Fase 3 — mantendo apenas os 3 índices secundários realmente necessários (`nm_parte`, `nm_advogado` e `id_advogado_filtro_item`). |

---

### 4.3. Comparativo Direto: Arquitetura Anterior vs. Arquitetura Atual (Opção B)

| Aspecto | Arquitetura Anterior (`VALUES` + `executemany`) | Arquitetura Atual (Opção B + Controle por Arquivo) |
| :--- | :--- | :--- |
| **Escrita em `orgao` e `diario`** | `INSERT ... ON CONFLICT` em todos os 49 shards | **Zero** (tabelas pré-populadas) |
| **Escrita em `edicao_diario`** | `INSERT ... ON CONFLICT` em todos os 49 shards (~3.100 seqs perdidas/dia) | **1 única vez na Fase 1** (`WHERE NOT EXISTS`), cache no `manifest.json` |
| **Escrita em `expediente` e 3 filhas** | Micro-batches de 200 com `DO UPDATE ... RETURNING` + até 614k `executemany` | **4× `COPY ... FROM STDIN` puros** sem índices/FKs em `staging` |
| **Transações no Postgres por shard** | 1 de cabeçalhos + várias micro-transações (ex.: 4–15 por shard) | **1 única transação atômica** por shard (`nextval` + 4× `COPY` + checkpoint) |
| **Manutenção de B-trees durante carga** | Atualizada linha a linha em tabela monolítica crescente | **Zero durante `COPY`**; construída em lote (`CREATE INDEX`) só na partição do dia |
| **Degradação após 1+ ano de dados** | Índices crescem para dezenas de GB e saem da RAM do `db-g1-small` | **Constante**: partição diária sempre pequena na RAM |
| **Reprocessamento acidental do mesmo dia** | Baixa `6,65 GiB`, limpa HTML, roda Aho, faz `DO UPDATE` (gera bloat + queima seq) | **~2 segundos (`SKIPPED_IDEMPOTENT`)**: zero download, zero CPU, zero escrita |
| **Retomada após falha de 1 de 49 shards** | Reprocessa todos os 49 shards (`6,65 GiB`) | Sobe **apenas 1 shard**, baixa só os ~30 arquivos faltantes |
| **Expurgo de dados antigos** | `DELETE` pesado (WAL + bloat + `VACUUM`) | `DROP TABLE public.<tabela>_YYYYMMDD` (instantâneo) |

---

## 5. Modelo de Dados Particionado e Relacionamentos

O diagrama abaixo representa a estrutura criada por [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql), destacando o schema `staging`, o controle de arquivos e as chaves compostas exigidas pelo particionamento declarativo do PostgreSQL 17:

```mermaid
erDiagram
    ORGAO ||--|| DIARIO : "1:1 (pre-populado)"
    DIARIO ||--o{ EDICAO_DIARIO : "1:N (criado 1x na Fase 1)"
    EDICAO_DIARIO ||--o{ EXPEDIENTE : "1:N"

    EXPEDIENTE ||--o{ PARTE_EXPEDIENTE : "FK (id_expediente, dt_disponibilizacao)"
    EXPEDIENTE ||--o{ ADVOGADO_EXPEDIENTE : "FK (id_expediente, dt_disponibilizacao)"
    EXPEDIENTE ||--o{ ADVOGADO_FILTRO_ITEM_EXPEDIENTE : "FK (id_expediente, dt_disponibilizacao)"

    ADVOGADO_FILTRO ||--o{ ADVOGADO_FILTRO_ITEM : "1:N (cd_tipo S1..S5 + vigencia)"
    ADVOGADO_FILTRO_ITEM ||--o{ ADVOGADO_FILTRO_ITEM_EXPEDIENTE : "1:N"

    CONTROLE_ARQUIVO_DJEN {
        bigint id PK
        date data_ref UK
        varchar tribunal
        varchar bucket UK
        varchar blob_path UK
        bigint gcs_generation
        varchar status "CARREGADO_STAGING ou PUBLICADO"
        int nr_shard
        int qtd_lidos
        int qtd_selecionados
    }

    EXPEDIENTE {
        bigint id PK "seq_expediente (64-bit, CACHE 1000)"
        date dt_disponibilizacao PK "PARTITION BY RANGE"
        bigint id_edicao_diario FK "UK (id_edicao_diario, nr_processo, cd_expediente, dt)"
        varchar nr_processo "vazio '' quando ausente"
        bigint cd_expediente
        text ds_conteudo_texto
    }

    PARTE_EXPEDIENTE {
        bigint id PK "seq_parte_expediente (CACHE 5000)"
        date dt_disponibilizacao PK "PARTITION BY RANGE"
        bigint id_expediente FK "UK (id_expediente, nm_parte, dt)"
        varchar cd_polo
        varchar nm_parte
    }

    ADVOGADO_EXPEDIENTE {
        bigint id PK "seq_advogado_expediente (64-bit)"
        date dt_disponibilizacao PK "PARTITION BY RANGE"
        bigint id_expediente FK "UK (id_expediente, nm_advogado, dt)"
        varchar nm_advogado "NOT NULL (todos os advogados do expediente)"
        bigint nr_oab
        varchar uf_oab
    }

    ADVOGADO_FILTRO_ITEM_EXPEDIENTE {
        bigint id PK "CACHE 1000"
        date dt_disponibilizacao PK "PARTITION BY RANGE"
        bigint id_expediente FK "UK (id_expediente, id_advogado_filtro_item, dt)"
        bigint id_advogado_filtro_item FK "IX (id_advogado_filtro_item)"
    }
```

> **Por que a ordem das colunas nos índices importa?**
> Nas 4 tabelas particionadas, a PK é `(id, dt_disponibilizacao)`, `uk_expediente` lidera por `(id_edicao_diario, nr_processo, cd_expediente, dt_disponibilizacao)`, e as UKs das 3 tabelas filhas lideram por `id_expediente`. Como cada partição diária possui apenas um único valor de `dt_disponibilizacao`, manter a chave de negócio **antes** de `dt_disponibilizacao` garante uso de B-tree mesmo em queries sem filtro de data — e o índice secundário em `advogado_filtro_item_expediente(id_advogado_filtro_item)` acelera a geração de clippings por filtro.

---

## 6. Arquitetura de Idempotência em 4 Camadas

A idempotência não depende de um único mecanismo — ela é garantida por **4 camadas complementares** que cobrem desde a leitura do arquivo no GCS até o *swap* DDL da partição.

### 6.1. Máquina de Estados por Arquivo (`public.controle_arquivo_djen`)

Cada arquivo `.json` do bucket é identificado pela chave `(data_ref, bucket, blob_path)` e versionado pelo **`gcs_generation`** (número imutável gerado pelo Cloud Storage a cada gravação/sobrescrita do objeto).

```mermaid
stateDiagram-v2
    [*] --> Pendente: Novo arquivo .json no GCS

    Pendente --> EmProcessamento: Shard baixa, limpa HTML e filtra em RAM

    EmProcessamento --> Pendente: Falha antes do COMMIT (ROLLBACK dos 4 COPYs e controle)

    EmProcessamento --> CARREGADO_STAGING: COMMIT atômico (4x COPY + controle_arquivo_djen)

    CARREGADO_STAGING --> PUBLICADO: Fase 3 (ATTACH PARTITION ou Merge Incremental)

    CARREGADO_STAGING --> Pendente: gcs_generation alterado ou staging ausente (recria staging)

    PUBLICADO --> PUBLICADO: Reexecução com mesmo gcs_generation (SKIPPED_IDEMPOTENT)

    PUBLICADO --> Pendente: Novo gcs_generation no GCS ou --force-reprocess
```

### 6.2. Detalhamento das 4 Camadas de Proteção

#### Camada 1 — Idempotência no Nível de Arquivo GCS (`controle_arquivo_djen`)
* **Short-circuit imediato (`Fase 1`):** se 100% dos arquivos do escopo já constam como `PUBLICADO` com o mesmo `gcs_generation` e a partição `public.expediente_<yyyymmdd>` existe, o `manifest.json` é gravado com `skip_run = true`. O Cloud Workflow lê esse campo e encerra em ~2 segundos sem subir nenhum shard.
* **Retomada cirúrgica (`Fase 2`):** antes de baixar qualquer arquivo do GCS, cada shard consulta `public.controle_arquivo_djen` e descarta de sua lista todos os arquivos já em `CARREGADO_STAGING` ou `PUBLICADO` com o mesmo `gcs_generation`.
* **Detecção de alteração real no bucket:** se um tribunal republicar um arquivo corrigido com o mesmo nome (`blob_path`), o GCS atribui um novo `gcs_generation`. O pipeline detecta automaticamente a divergência e reprocessa o arquivo.
* **Arquivos sem matches também são registrados:** se um JSON de 1.000 expedientes gerar `0` matches (`qtd_selecionados = 0`), o shard ainda grava esse registro em `controle_arquivo_djen` para evitar re-download em retries.

#### Camada 2 — Atomicidade Transacional por Shard (`COPY` + Checkpoint na Mesma TX)
* No PostgreSQL, `COPY ... FROM STDIN` é **totalmente transacional**.
* Em `gravar_shard_staging_copy_postgres()` ([L2281](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2281)), a reserva de `seq_expediente`, os **4 `COPY`s em `staging`** e o **`INSERT` em `controle_arquivo_djen`** acontecem **dentro da mesma transação** com `synchronous_commit = on` (como há apenas 1 commit por shard, o custo é ~5 ms e garante durabilidade total).
* **Resultado:**
  * Queda no meio do 3º `COPY` → `ROLLBACK` total → zero linhas órfãs na `staging`, zero arquivos marcados indevidamente.
  * Retry automático do Cloud Run após um `COMMIT` bem-sucedido → o shard relê `controle_arquivo_djen`, vê todos os seus arquivos já `CARREGADO_STAGING` e encerra em <1s sem duplicar nada.

#### Camada 3 — Guarda de Completude, Deduplicação Defensiva e Retry Seguro na Fase 3
* **Guarda de completude:** antes de indexar ou publicar, `finalizar_particao_dia_postgres()` ([L2739](file:///Users/revalino/dev/pipeline/pipeline_djen_to_postgres.py#L2739)) compara todos os blobs do GCS no escopo contra `controle_arquivo_djen`. Se faltar sequer 1 arquivo, aborta com `RuntimeError` — **nunca anexa uma partição incompleta**.
* **Deduplicação cross-file na `staging`:** caso raro em que a mesma chave `(id_edicao_diario, nr_processo, cd_expediente)` venha repetida em 2 arquivos JSON distintos do DJEN no mesmo dia:
  * Executa um *fast-path* (`SELECT 1 FROM staging.expediente_... GROUP BY id_edicao_diario, nr_processo, cd_expediente HAVING COUNT(*) > 1 LIMIT 1` — ~20 ms).
  * Se 0 duplicatas (99,99% dos dias): segue direto para `CREATE INDEX`.
  * Se houver duplicata: consolida `old_id → keep_id` nas 3 tabelas filhas da `staging`, remove o `expediente` duplicado e deduplica as filhas por `ctid` + `ROW_NUMBER()` antes de criar as constraints `UNIQUE`.
* **Idempotência de retry da própria Fase 3:** `_construir_indices_e_checks_staging()` checa `pg_constraint` antes de `ADD CONSTRAINT` e usa `CREATE INDEX IF NOT EXISTS`. Se a Fase 3 cair após criar índices e antes do `ATTACH`, o retry aproveita os índices já criados sem erro; se cair após o `ATTACH`, detecta que `staging` já foi promovida e retorna `ALREADY_PUBLISHED`.

#### Camada 4 — Publicação Atômica (`ATTACH PARTITION`) vs. Merge Incremental (Tribunal Isolado)

A Fase 3 escolhe automaticamente o caminho de publicação seguro conforme o estado da partição e o escopo da execução:

```mermaid
flowchart TD
    START["Início Fase 3: finalize_partition\n(100% arquivos validados + staging deduplicada)"]
    CHK_PUB{"Partição public.expediente_YYYYMMDD\njá existe?"}

    START --> CHK_PUB

    CHK_PUB -->|"Não (Dia Novo — 99% dos casos)"| PATH1_NEW["PATH 1A: ATTACH_PARTITION_ATOMIC\n1. Cria PK, UK, índices e CHECK na staging\n2. TX Atômica:\n   • SET SCHEMA public (4 tabelas)\n   • ATTACH PARTITION (pai -> 3 filhas)\n   • DROP CHECK temporário\n   • status = PUBLICADO\n3. ANALYZE nas 4 partições"]

    CHK_PUB -->|"Sim (Partição do dia já existe)"| CHK_FORCE{"force_reprocess == true\nE tribunal == TODOS?"}

    CHK_FORCE -->|"Sim (Reprocessamento Dia Completo)"| PATH1_REP["PATH 1B: REPLACE_PARTITION_ATOMIC\n1. Cria PK, UK, índices e CHECK na staging\n2. TX Atômica:\n   • DETACH PARTITION (3 filhas -> pai)\n   • DROP partições antigas (3 filhas -> pai)\n   • SET SCHEMA public (4 tabelas)\n   • ATTACH PARTITION (pai -> 3 filhas)\n   • status = PUBLICADO\n3. ANALYZE nas 4 partições"]

    CHK_FORCE -->|"Não (Tribunal isolado ou\narquivos tardios/atualizados)"| PATH2["PATH 2: INCREMENTAL_MERGE\n1. TX Atômica (preserva os outros tribunais!):\n   • INSERT expediente (WHERE NOT EXISTS + DO NOTHING)\n   • TEMP TABLE tmp_stg_to_pub_id (mapeia stg_id -> pub_id)\n   • 3x INSERT ... SELECT JOIN tmp_stg_to_pub_id\n     (ON CONFLICT DO NOTHING)\n   • status = PUBLICADO\n   • DROP TABLE staging.*_YYYYMMDD\n2. ANALYZE nas 4 partições"]
```

> **Swap limpo no novo DDL:**
> Como `public.clipping_expediente` foi removida no novo modelo (o vínculo de `public.clipping` passou a ser direto com `public.advogado_filtro`), `public.expediente` possui apenas suas 3 filhas particionadas como dependentes de FK — tornando o `DETACH PARTITION` / `REPLACE_PARTITION_ATOMIC` e o expurgo histórico por `DROP TABLE` completamente livres de bloqueios externos.

---

## 7. Fluxo de Recuperação de Falhas e Matriz de Cenários

```mermaid
flowchart LR
    ERR1["Cenário A:\nShard 48 de 49 falha\nno meio do COPY"]
    R1["1. ROLLBACK automático do Shard 48\n2. Reexecução: Fase 1 preserva staging\n3. Workflow lê arquivos_pendentes=30\n4. Sobe APENAS 1 shard (não 49)\n5. Fase 3 valida 100% e faz ATTACH"]
    ERR1 --> R1

    ERR2["Cenário B:\n49/49 shards OK,\nFase 3 cai no meio"]
    R2["1. Reexecução: Fase 1 vê 0 pendentes\n2. Workflow PULA Fase 2 inteira\n3. Fase 3 reaproveita índices prontos\n4. Conclui ATTACH PARTITION"]
    ERR2 --> R2

    ERR3["Cenário C:\nJob disparado 2x\nno mesmo dia"]
    R3["1. Fase 1 vê 100% PUBLICADO\n   com mesmo gcs_generation\n2. Grava skip_run=true no manifest\n3. Workflow encerra em ~2s (0 shards)"]
    ERR3 --> R3
```

### Tabela Resumo de Todos os Cenários Operacionais

| Cenário | Fase 1 (`prepare_run`) | Fase 2 (`process_shard`) | Fase 3 (`finalize_partition`) | Efeito no Banco |
| :--- | :--- | :--- | :--- | :--- |
| **Dia novo (06:00 BRT — Todos os tribunais)** | Cria `edicao_diario` (1x), cria `staging`, compila cache GCS | 49 shards fazem 4× `COPY` + checkpoint | Cria índices + `ATTACH_PARTITION_ATOMIC` | Máxima velocidade física; 0 `INSERT` nas tabelas de fato |
| **Reexecução acidental do mesmo dia** | Detecta 100% `PUBLICADO` → `skip_run=true` | **Não executa (0 shards)** | **Não executa** | Zero escrita; encerra em ~2s |
| **Retomada após falha de N shards** | Preserva `staging`; calcula `arquivos_pendentes` | Sobe apenas `ceil(pendentes/30)` shards; pula arquivos prontos | Valida 100% → `ATTACH_PARTITION_ATOMIC` | Zero retrabalho nos shards concluídos; zero duplicatas |
| **Tribunal isolado (`TJDFT`) em dia novo** | Cria `edicao_diario` (TJDFT) + `staging` | 1 shard faz 4× `COPY` dos 12 arquivos | `ATTACH_PARTITION_ATOMIC` | Partição do dia criada já com TJDFT |
| **Tribunal isolado (`TJSP`) em dia que já tem `TJDFT`** | Preserva `TJDFT` publicado; cria `staging` p/ `TJSP` | Shards fazem 4× `COPY` de `TJSP` | `INCREMENTAL_MERGE_EXISTING_PARTITION` | Mescla `TJSP` sem apagar `TJDFT` |
| **Arquivo novo ou sobrescrito no GCS (novo `gcs_generation`)** | Detecta divergência de `gcs_generation`; cria `staging` | Baixa e faz `COPY` apenas do arquivo alterado | `INCREMENTAL_MERGE_EXISTING_PARTITION` | Atualiza apenas o delta e o novo `gcs_generation` |
| **Reprocessamento completo (`--force-reprocess`, sem `--tribunal`)** | Limpa controle do dia e recria `staging` vazia | Todos os 49 shards recarregam via 4× `COPY` | `REPLACE_PARTITION_ATOMIC` (`DETACH`/`DROP`/`ATTACH`) | Partição do dia substituída atomicamente (zero bloat) |
| **Reprocessamento de 1 tribunal (`--force-reprocess --tribunal=TJDFT`)** | Limpa apenas controle de `TJDFT` e recria `staging` | Shards recarregam `TJDFT` via 4× `COPY` | `INCREMENTAL_MERGE_EXISTING_PARTITION` | Reprocessa `TJDFT` sem desanexar os outros 64 tribunais |

---

## 8. Guia Operacional (Aplicação, Execução e Diagnóstico)

### 8.1. Aplicar a Migration SQL no Cloud SQL (1 única vez)
Execute [sql/03_particionamento_e_controle_arquivos.sql](file:///Users/revalino/dev/pipeline/sql/03_particionamento_e_controle_arquivos.sql) como usuário `postgres` (para atribuir ownership dos schemas, sequências e tabelas ao usuário `radar`):

```bash
psql "postgresql://postgres:<SENHA>@35.247.218.210:5432/radar" \
  -v ON_ERROR_STOP=1 \
  -f sql/03_particionamento_e_controle_arquivos.sql
```

### 8.2. Build da Imagem Docker e Deploy do Cloud Workflow

```bash
gcloud builds submit \
  --project=techub-spanner-demo \
  --tag southamerica-east1-docker.pkg.dev/techub-spanner-demo/radar-repo/djen-pipeline:latest .

gcloud workflows deploy workflow-orquestrador-djen \
  --location=southamerica-east1 \
  --project=techub-spanner-demo \
  --source=infra/workflow_orquestrador.yaml
```

### 8.3. Exemplos de Execução (Cloud Workflows)

```bash
# 1. Execução normal do dia inteiro (todos os 65 tribunais):
gcloud workflows run workflow-orquestrador-djen \
  --location=southamerica-east1 --project=techub-spanner-demo \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","arquivos_por_shard":30,"max_tasks":60}'

# 2. Execução de apenas um tribunal isolado (preserva outros tribunais se o dia já existir):
gcloud workflows run workflow-orquestrador-djen \
  --location=southamerica-east1 --project=techub-spanner-demo \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","tribunal":"TJDFT","arquivos_por_shard":30,"max_tasks":60}'

# 3. Reprocessamento forçado completo do dia (substitui partição via DETACH/ATTACH):
gcloud workflows run workflow-orquestrador-djen \
  --location=southamerica-east1 --project=techub-spanner-demo \
  --data='{"bucket_name":"diarios-dev","data_ref":"20261113","force_reprocess":true,"maintenance_work_mem":"128MB"}'
```

### 8.4. Queries SQL de Monitoramento e Auditoria

```sql
-- 1. Progresso e status por dia e tribunal (controle de idempotência)
SELECT data_ref, status, COUNT(*) AS arquivos,
       SUM(qtd_lidos) AS publicacoes_varridas,
       SUM(qtd_selecionados) AS expedientes_selecionados
FROM public.controle_arquivo_djen
GROUP BY data_ref, status
ORDER BY data_ref DESC, status;

-- 2. Partições anexadas em public.expediente e tamanho em disco (tabela + índices)
SELECT child.relname AS particao,
       pg_size_pretty(pg_relation_size(child.oid)) AS tamanho_dados,
       pg_size_pretty(pg_indexes_size(child.oid)) AS tamanho_indices,
       pg_size_pretty(pg_total_relation_size(child.oid)) AS tamanho_total
FROM pg_inherits i
JOIN pg_class parent ON parent.oid = i.inhparent
JOIN pg_class child  ON child.oid = i.inhrelid
WHERE parent.relname = 'expediente'
ORDER BY child.relname DESC;

-- 3. Verificar se restou alguma tabela órfã no schema staging
SELECT tablename, pg_size_pretty(pg_total_relation_size('staging.' || quote_ident(tablename))) AS tamanho
FROM pg_tables
WHERE schemaname = 'staging'
ORDER BY tablename;

-- 4. Expurgo instantâneo de um dia antigo (ex.: após política de retenção)
--    (Desanexa/remove filhas primeiro, depois expediente)
DROP TABLE IF EXISTS
    public.advogado_filtro_item_expediente_20250101,
    public.advogado_expediente_20250101,
    public.parte_expediente_20250101,
    public.expediente_20250101;
```
