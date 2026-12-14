# Relatório de Volumetria Nacional e Benchmark de Processamento DJEN (`2026-11-13`)

Documento técnico consolidando a radiografia completa de um dia típico de publicações judiciais no Brasil (`gs://diarios-dev/20261113`), as decisões de arquitetura e *sharding* adotadas a partir dos dados reais, e o resultado do benchmark de processamento ponta a ponta executado no Google Cloud (`techub-spanner-demo`).

---

## 1. Resumo Executivo

| Indicador | Resultado Medido |
| :--- | :--- |
| **Data de Referência Analisada** | `2026-11-13` (`gs://diarios-dev/20261113/*/*.json`) |
| **Total de Órgãos / Tribunais Publicantes no Dia** | **`65` órgãos** |
| **Total de Arquivos JSON no Bucket** | **`1.467` arquivos** (paginados em até 1.000 itens/arquivo) |
| **Volume Bruto Total de Dados no Dia** | **`6,65 GiB`** (`7.141.821.353 bytes` $\approx$ `6.811,0 MiB`) |
| **Volume Mensal Estimado (22 dias úteis)** | **`~146,3 GiB / mês`** (~31,4 milhões de expedientes/mês) |
| **Total Exato de Expedientes no Dia** | **`1.430.315` publicações** |
| **Tamanho Médio por Expediente** | **`~4,99 KB`** |
| **Tempo do Cloud Run Job (Brasil Inteiro — 49 Shards)** | **`3 minutos e 50 segundos` (`3m 50,49s`)** |
| **Tempo Total Ponta a Ponta (Cloud Workflow + Cloud Run Job)** | **`4 minutos e 40 segundos` (`280,50s`)** |
| **Taxa Média de Processamento** | **`~6.205` expedientes/segundo** (`~29,5 MiB/s`) |
| **Taxa de Descarte em Memória RAM (Sem tocar no Postgres)** | **`97,56%`** (`1.395.394` expedientes descartados na CPU) |
| **Expedientes Selecionados e Gravados no PostgreSQL** | **`34.921` expedientes (`2,44%`)** |
| **Erros, Deadlocks ou Retries de Banco** | **`0`** |

---

## 2. Análise da Movimentação de um Dia Típico no Brasil (`2026-11-13`)

### 2.1. Concentração de Volume e Assimetria (*Data Skew*)
A análise dos `1.430.315` expedientes revelou uma forte concentração geográfica e jurisdicional:
* **Top 2 Tribunais (`TJPR` + `TJSP`):** Somam sozinhos **`494.511` expedientes (`34,57%` de todo o movimento nacional)** e **`1,79 GiB`** em `496` arquivos.
* **Top 10 Tribunais (`TJPR`, `TJSP`, `TJMG`, `TJBA`, `TJGO`, `TJRS`, `TJRJ`, `TJSC`, `TRT2`, `TRF1`):** Concentram **`929.301` expedientes (`64,97%` do Brasil)**.
* **Cauda Longa:** Os últimos `25` tribunais somados representam menos de **`3,8%`** do volume diário.

> [!IMPORTANT]
> **Impacto Direto na Decisão de Sharding:**
> Essa assimetria comprova que **particionar por Tribunal (1 worker por tribunal) seria um erro grave de arquitetura**: os workers do `TJSP` e `TJPR` levariam quase 400 vezes mais tempo que os workers do `STM` ou `CJF`.
> Por isso, o pipeline implementa **Sharding Round-Robin no nível de arquivo (`indice_arquivo % task_count == task_index`)**: os `248` arquivos do `TJPR` e os `248` arquivos do `TJSP` são distribuídos igualmente entre todos os `49` shards, garantindo que cada container processe exatamente **`~30` arquivos (`~138 MiB` / `~29.190` expedientes)**.

---

### 2.2. Distribuição Completa dos 65 Tribunais / Órgãos (`2026-11-13`)

| # | Tribunal / Órgão | Expedientes no Dia | Arquivos JSON | Volume (MiB) | % do Total Nacional | % Acumulado |
| :-: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | **TJPR** | 247.263 | 248 | 817,4 MiB | 17,29% | 17,29% |
| 2 | **TJSP** | 247.248 | 248 | 1.015,2 MiB | 17,29% | 34,57% |
| 3 | **TJMG** | 96.303 | 97 | 390,8 MiB | 6,73% | 41,31% |
| 4 | **TJBA** | 54.487 | 55 | 237,1 MiB | 3,81% | 45,12% |
| 5 | **TJGO** | 53.183 | 54 | 343,7 MiB | 3,72% | 48,83% |
| 6 | **TJRS** | 52.513 | 53 | 259,8 MiB | 3,67% | 52,51% |
| 7 | **TJRJ** | 50.929 | 51 | 204,3 MiB | 3,56% | 56,07% |
| 8 | **TJSC** | 47.883 | 48 | 222,8 MiB | 3,35% | 59,41% |
| 9 | **TRT2** | 45.492 | 46 | 205,6 MiB | 3,18% | 62,59% |
| 10 | **TRF1** | 34.928 | 35 | 323,5 MiB | 2,44% | 65,04% |
| 11 | **TRF4** | 30.060 | 31 | 129,1 MiB | 2,10% | 67,14% |
| 12 | **TRF5** | 26.189 | 27 | 130,4 MiB | 1,83% | 68,97% |
| 13 | **TRF3** | 22.277 | 23 | 142,8 MiB | 1,56% | 70,53% |
| 14 | **TST** | 22.083 | 23 | 209,0 MiB | 1,54% | 72,07% |
| 15 | **TRT15** | 20.928 | 21 | 118,0 MiB | 1,46% | 73,53% |
| 16 | **TRT1** | 20.168 | 21 | 104,7 MiB | 1,41% | 74,94% |
| 17 | **TJAM** | 19.413 | 20 | 77,9 MiB | 1,36% | 76,30% |
| 18 | **TRT3** | 18.901 | 19 | 124,6 MiB | 1,32% | 77,62% |
| 19 | **TRT4** | 18.016 | 19 | 82,8 MiB | 1,26% | 78,88% |
| 20 | **TRF2** | 16.933 | 17 | 79,5 MiB | 1,18% | 80,07% |
| 21 | **TJCE** | 15.978 | 16 | 110,8 MiB | 1,12% | 81,18% |
| 22 | **TJMT** | 15.902 | 16 | 94,3 MiB | 1,11% | 82,29% |
| 23 | **TJPE** | 15.187 | 16 | 88,5 MiB | 1,06% | 83,36% |
| 24 | **TJMS** | 13.744 | 14 | 44,0 MiB | 0,96% | 84,32% |
| 25 | **TJMA** | 12.841 | 13 | 89,0 MiB | 0,90% | 85,22% |
| 26 | **TJPI** | 12.076 | 13 | 90,4 MiB | 0,84% | 86,06% |
| 27 | **TRT9** | 11.835 | 12 | 65,1 MiB | 0,83% | 86,89% |
| 28 | **TJRN** | 11.724 | 12 | 73,7 MiB | 0,82% | 87,71% |
| 29 | **TRF6** | 11.469 | 12 | 50,0 MiB | 0,80% | 88,51% |
| 30 | **TJDFT** | 11.351 | 12 | 55,4 MiB | 0,79% | 89,30% |
| 31 | **TJSE** | 10.482 | 11 | 35,3 MiB | 0,73% | 90,03% |
| 32 | **TJPA** | 10.237 | 11 | 63,0 MiB | 0,72% | 90,75% |
| 33 | **TJTO** | 10.090 | 11 | 59,9 MiB | 0,71% | 91,46% |
| 34 | **TRT12** | 9.664 | 10 | 59,6 MiB | 0,68% | 92,13% |
| 35 | **TJPB** | 9.036 | 10 | 60,6 MiB | 0,63% | 92,76% |
| 36 | **STJ** | 9.032 | 10 | 58,8 MiB | 0,63% | 93,39% |
| 37 | **TRT5** | 8.831 | 9 | 43,5 MiB | 0,62% | 94,01% |
| 38 | **TJES** | 8.370 | 9 | 51,1 MiB | 0,59% | 94,60% |
| 39 | **TJAL** | 8.180 | 9 | 34,3 MiB | 0,57% | 95,17% |
| 40 | **TRT6** | 7.858 | 8 | 50,4 MiB | 0,55% | 95,72% |
| 41 | **TJRO** | 6.614 | 7 | 34,1 MiB | 0,46% | 96,18% |
| 42 | **TRT18** | 6.311 | 7 | 34,5 MiB | 0,44% | 96,62% |
| 43 | **TRT8** | 4.475 | 5 | 20,1 MiB | 0,31% | 96,93% |
| 44 | **TRT10** | 4.373 | 5 | 25,4 MiB | 0,31% | 97,24% |
| 45 | **TRT7** | 4.191 | 5 | 22,6 MiB | 0,29% | 97,53% |
| 46 | **TRT17** | 4.184 | 5 | 20,9 MiB | 0,29% | 97,83% |
| 47 | **TRT13** | 3.401 | 4 | 16,6 MiB | 0,24% | 98,06% |
| 48 | **TRT23** | 3.293 | 4 | 18,0 MiB | 0,23% | 98,29% |
| 49 | **TJAP** | 3.280 | 4 | 14,3 MiB | 0,23% | 98,52% |
| 50 | **TRT16** | 2.557 | 3 | 15,6 MiB | 0,18% | 98,70% |
| 51 | **TRT11** | 2.407 | 3 | 12,8 MiB | 0,17% | 98,87% |
| 52 | **TJRR** | 2.348 | 3 | 9,6 MiB | 0,16% | 99,03% |
| 53 | **TRT20** | 2.027 | 3 | 9,1 MiB | 0,14% | 99,18% |
| 54 | **TRT21** | 1.913 | 2 | 16,5 MiB | 0,13% | 99,31% |
| 55 | **TRT24** | 1.889 | 2 | 10,0 MiB | 0,13% | 99,44% |
| 56 | **TRT19** | 1.883 | 2 | 9,8 MiB | 0,13% | 99,57% |
| 57 | **TRT14** | 1.612 | 2 | 8,0 MiB | 0,11% | 99,69% |
| 58 | **TRT22** | 1.395 | 2 | 6,6 MiB | 0,10% | 99,78% |
| 59 | **OAB** | 1.376 | 2 | 2,4 MiB | 0,10% | 99,88% |
| 60 | **TJAC** | 1.365 | 2 | 5,8 MiB | 0,10% | 99,98% |
| 61 | **CJF** | 128 | 1 | 0,5 MiB | 0,01% | 99,98% |
| 62 | **TJMSP** | 64 | 1 | 0,2 MiB | <0,01% | 99,99% |
| 63 | **STM** | 62 | 1 | 0,4 MiB | <0,01% | 99,99% |
| 64 | **TJMMG** | 58 | 1 | 0,2 MiB | <0,01% | 100,00% |
| 65 | **TJMRS** | 25 | 1 | 0,1 MiB | <0,01% | 100,00% |
| — | **TOTAL NACIONAL** | **1.430.315** | **1.467** | **6.811,0 MiB (6,65 GiB)** | **100,00%** | **100,00%** |

---

## 3. Avaliação e Ajustes de Arquitetura Aplicados

Com base nos números reais (`1,43 milhão` de expedientes e `6,65 GiB`/dia), a arquitetura **Cloud Storage $\rightarrow$ Cloud Workflows $\rightarrow$ Cloud Run Jobs (Python + Aho-Corasick) $\rightarrow$ Cloud SQL for PostgreSQL Enterprise** foi validada e calibrada nos seguintes pontos:

1. **Por que Python + Aho-Corasick no Cloud Run Jobs superou BigQuery, Postgres puro e Bigtable:**
   * **Zero Conversão de Arquivos:** Os `1.467` arquivos já estão salvos como JSONs paginados (`{"count": 1000, "items": [...]}`). O Python lê esse formato nativamente da memória sem precisar reescrever `6,65 GiB`/dia em formato NDJSON.
   * **Descarte de `97,56%` na CPU:** Dos `1.430.315` expedientes do dia, `1.395.394` foram descartados diretamente na memória RAM dos containers Cloud Run. O PostgreSQL recebeu apenas os `34.921` expedientes relevantes para a carteira de `9.692` advogados da OAB/DF e filtros cadastrados.
   * **Passada Única $O(N)$ com `pyahocorasick` em C:** Compila todos os termos de `public.advogado_filtro_item` em uma Trie com *failure links* em C e avalia todo o texto de cada publicação uma única vez.
2. **Otimizações de Engenharia Aplicadas para Escala Nacional:**
   * **Fast-Path de Limpeza HTML:** Verifica a presença de `'<'` ou `'&'` antes de acionar expressões regulares pesadas e `html.unescape`, reduzindo em ~8x o custo de CPU na higienização dos 1,43 milhão de textos.
   * **Dimensionamento de Shards (`arquivos_por_shard = 30` $\rightarrow$ `49` Shards):** Divide os `1.467` arquivos em `49` tasks de ~30 arquivos (`~138 MiB` por task) com `parallelism = 16` containers simultâneos (`2 vCPU`, `2 GiB RAM`).
   * **Proteção Anti-Gargalo e Anti-Deadlock no Cloud SQL (`db-g1-small`):**
     * Conexão efêmera (*Connect-on-Write*);
     * Cache local das tabelas de cabeçalho (`orgao`, `diario`, `edicao_diario`) usando `ON CONFLICT DO NOTHING`;
     * Ordenação determinística das chaves antes do insert;
     * Lotes de `200` expedientes com `executemany` e `SET LOCAL synchronous_commit = off`.

---

## 4. Resultados dos Benchmarks Executados no GCP (`techub-spanner-demo`)

### 4.1. Teste 1 — Execução Isolada de Um Tribunal (`TJDFT`)
* **Execução Cloud Workflow:** `a3320d7c-3c30-4551-a5c9-041f17fe7846`
* **Execução Cloud Run Job:** `job-radar-djen-pipeline-bz6zw`
* **Escopo:** `gs://diarios-dev/20261113/TJDFT/*.json` (`12` arquivos / `55,4 MiB`)
* **Shards Disparados:** `4` tasks paralelas (`3` arquivos por task)
* **Tempo Total Ponta a Ponta:** **`30,03 segundos`**

| Métrica (`TJDFT`) | Valor |
| :--- | ---: |
| **Publicações Varridas** | `11.351` (100% do TJDFT) |
| **Expedientes Selecionados (`public.expediente`)** | `3.880` (`34,18%` — alta densidade por ser carteira OAB/DF) |
| **Partes Inseridas (`public.parte_expediente`)** | `6.837` |
| **Vínculos por OAB (`public.advogado_expediente` — Estágio 1)** | `4.720` |
| **Vínculos Full-Text Aho-Corasick (`public.advogado_filtro_item_expediente` — Estágio 2)** | `168` |
| **Erros / Retries no Banco** | `0` |

---

### 4.2. Teste 2 — Carga Nacional Completa (`TODOS OS 65 TRIBUNAIS DO BRASIL`)
* **Execução Cloud Workflow:** `569e68cd-af70-4f0e-90df-1f25f2d9a664`
* **Execução Cloud Run Job:** `job-radar-djen-pipeline-9lxz4`
* **Escopo:** `gs://diarios-dev/20261113/*/*.json` (`1.467` arquivos / `6,65 GiB`)
* **Shards Disparados:** `49` tasks (`parallelism = 16` simultâneos, `8` threads de download por container)
* **Tempo do Cloud Run Job (49/49 tasks concluídas):** **`3 minutos e 50 segundos` (`3m 50,49s`)**
* **Tempo Total Ponta a Ponta (Workflow + Job):** **`4 minutos e 40 segundos` (`280,50s`)**

| Métrica (`Brasil Inteiro — 65 Órgãos`) | Valor |
| :--- | ---: |
| **Publicações Varridas** | **`1.430.315`** (100% do Brasil) |
| **Publicações Descartadas em RAM** | **`1.395.394`** (`97,56%`) |
| **Expedientes Selecionados e Gravados (`public.expediente`)** | **`34.921`** (`2,44%`) |
| **Partes Gravadas (`public.parte_expediente`)** | **`354.457`** |
| **Vínculos por OAB (`public.advogado_expediente` — Estágio 1)** | **`26.719`** |
| **Vínculos Full-Text Aho-Corasick (`public.advogado_filtro_item_expediente` — Estágio 2)** | **`15.796`** |
| **Micro-Batches Commitados no PostgreSQL** | **`195` lotes** |
| **Erros, Deadlocks ou Retries de Contenção** | **`0`** |

---

### 4.3. Estimativa de Custo Operacional no GCP para esse Volume (`1,43M` expedientes/dia)

1. **Cloud Run Jobs (`49` shards $\times$ ~`45s` médios por container de `2 vCPU / 2 GiB RAM`):**
   * Consumo por execução diária: `~4.410 vCPU-segundos` e `~4.410 GiB-segundos`.
   * Em 22 dias úteis/mês: `~97.020 vCPU-segundos/mês` e `~97.020 GiB-segundos/mês`.
   * Como o **Free Tier mensal do Cloud Run** inclui gratuitamente **`180.000 vCPU-segundos`** e **`360.000 GiB-segundos`** por mês, **o custo de computação do pipeline diário para processar o Brasil inteiro fica dentro da faixa gratuita (US$ 0,00/mês)**!
2. **Cloud Workflows (`workflow-orquestrador-djen`):**
   * ~10 passos internos por dia = ~220 passos/mês (Free Tier = `5.000` passos gratuitos/mês $\rightarrow$ **US$ 0,00/mês**).
3. **Cloud SQL for PostgreSQL Enterprise (`radar-pg-enterprise` — `db-g1-small`):**
   * Único custo fixo da arquitetura (~US$ 25 a US$ 30/mês ligada 24x7 + SSD).
