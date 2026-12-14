-- =============================================================================
-- Migration 03: Particionamento Diário (Opção B) + Controle de Arquivos DJEN
-- =============================================================================
-- Objetivo:
--   1. Criar o schema `staging` (para COPY paralelo sem índices/FKs) e a tabela
--      `public.controle_arquivo_djen` (idempotência no nível de arquivo GCS).
--   2. Ajustar as sequências para 64-bit (`NO MAXVALUE`) com `CACHE` elevado
--      para suportar reserva em lote de IDs sem gargalo.
--   3. Recriar as 4 tabelas de fato particionadas por `dt_disponibilizacao`
--      (`PARTITION BY RANGE (dt_disponibilizacao)`), mantendo `expediente.id`
--      como chave substituta (`bigint` via `seq_expediente`) e alinhadas ao
--      DDL atual do Radar (`radar.zip`):
--        - `expediente`: `uk_expediente (id_edicao_diario, nr_processo, cd_expediente, dt_disponibilizacao)`
--        - `parte_expediente`: `uk_parte_expediente (id_expediente, nm_parte, dt_disponibilizacao)`
--        - `advogado_expediente`: sem `id_advogado`, `nm_advogado NOT NULL`,
--          `uk_advogado_expediente (id_expediente, nm_advogado, dt_disponibilizacao)`
--        - `advogado_filtro_item_expediente`: `uk_advogado_filtro_item_expediente (id_expediente, id_advogado_filtro_item, dt_disponibilizacao)`
--          + índice secundário em `(id_advogado_filtro_item)`
--        - `clipping_expediente`: removida (não recriada)
--
-- ATENÇÃO:
--   Este script descarta e recria `advogado_filtro_item_expediente`,
--   `advogado_expediente`, `parte_expediente` e `expediente` (sem preservar
--   dados de teste atuais) e remove eventual `clipping_expediente` legada.
--   As tabelas cadastrais (`orgao`, `diario`, `edicao_diario`, `cidade`,
--   `advogado`, `advogado_filtro`, `advogado_filtro_item`, `advogado_rotulo`,
--   `clipping`, `chave_api`, etc.) são preservadas intactas.
--
-- Como executar (como usuário `postgres` ou superusuário do Cloud SQL):
--   psql "postgresql://postgres:<SENHA>@<HOST>:5432/radar" \
--     -v ON_ERROR_STOP=1 \
--     -f sql/03_particionamento_e_controle_arquivos.sql
-- =============================================================================

BEGIN;

-- Garante que `postgres` pode atribuir ownership ao papel `radar` (Cloud SQL)
GRANT radar TO postgres;

-- -----------------------------------------------------------------------------
-- 1. Permissões nos Schemas `public` e `staging` para o usuário `radar`
--    (Necessário para CREATE TABLE em staging, SET SCHEMA public e ATTACH/DETACH)
-- -----------------------------------------------------------------------------
GRANT USAGE, CREATE ON SCHEMA public TO radar;

-- -----------------------------------------------------------------------------
-- 2. Drop das tabelas de fato atuais, staging e controle (ordem respeitando FKs)
-- -----------------------------------------------------------------------------
DROP SCHEMA IF EXISTS staging CASCADE;
DROP TABLE IF EXISTS public.controle_arquivo_djen CASCADE;
DROP TABLE IF EXISTS public.clipping_expediente CASCADE;
DROP TABLE IF EXISTS public.advogado_filtro_item_expediente CASCADE;
DROP TABLE IF EXISTS public.advogado_expediente CASCADE;
DROP TABLE IF EXISTS public.parte_expediente CASCADE;
DROP TABLE IF EXISTS public.expediente CASCADE;

CREATE SCHEMA staging AUTHORIZATION radar;
GRANT ALL PRIVILEGES ON SCHEMA staging TO radar;

-- -----------------------------------------------------------------------------
-- 3. Sequências 64-bit otimizadas com CACHE para carga em lote / COPY
-- -----------------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS public.seq_expediente
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1000;
ALTER SEQUENCE public.seq_expediente NO MAXVALUE CACHE 1000;
ALTER SEQUENCE public.seq_expediente OWNER TO radar;
SELECT setval('public.seq_expediente', 1, false);

CREATE SEQUENCE IF NOT EXISTS public.seq_parte_expediente
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 5000;
ALTER SEQUENCE public.seq_parte_expediente NO MAXVALUE CACHE 5000;
ALTER SEQUENCE public.seq_parte_expediente OWNER TO radar;
SELECT setval('public.seq_parte_expediente', 1, false);

CREATE SEQUENCE IF NOT EXISTS public.seq_advogado_expediente
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1000;
ALTER SEQUENCE public.seq_advogado_expediente NO MAXVALUE CACHE 1000;
ALTER SEQUENCE public.seq_advogado_expediente OWNER TO radar;
SELECT setval('public.seq_advogado_expediente', 1, false);

CREATE SEQUENCE IF NOT EXISTS public.advogado_filtro_item_expediente_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1000;
ALTER SEQUENCE public.advogado_filtro_item_expediente_id_seq NO MAXVALUE CACHE 1000;
ALTER SEQUENCE public.advogado_filtro_item_expediente_id_seq OWNER TO radar;
SELECT setval('public.advogado_filtro_item_expediente_id_seq', 1, false);

-- -----------------------------------------------------------------------------
-- 4. Tabela de Controle de Idempotência por Arquivo JSON (GCS)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.controle_arquivo_djen (
    id                bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    data_ref          date NOT NULL,
    tribunal          character varying(20) NOT NULL,
    bucket            character varying(100) NOT NULL,
    blob_path         character varying(500) NOT NULL,
    gcs_generation    bigint NOT NULL,
    status            character varying(20) NOT NULL,
    nr_shard          integer,
    qtd_lidos         integer DEFAULT 0 NOT NULL,
    qtd_selecionados  integer DEFAULT 0 NOT NULL,
    ts_processamento  timestamp without time zone DEFAULT now() NOT NULL,
    CONSTRAINT pk_controle_arquivo_djen PRIMARY KEY (id),
    CONSTRAINT uk_controle_arquivo_djen UNIQUE (data_ref, bucket, blob_path),
    CONSTRAINT ck_controle_arquivo_djen_status CHECK (
        status IN ('CARREGADO_STAGING', 'PUBLICADO')
    )
);

ALTER TABLE public.controle_arquivo_djen OWNER TO radar;

CREATE INDEX IF NOT EXISTS ix_controle_arquivo_djen_data_status
    ON public.controle_arquivo_djen USING btree (data_ref, status);

CREATE INDEX IF NOT EXISTS ix_controle_arquivo_djen_data_tribunal
    ON public.controle_arquivo_djen USING btree (data_ref, tribunal);

-- -----------------------------------------------------------------------------
-- 5. Tabela Particionada: public.expediente
--    - Mantém `id` (bigint via `seq_expediente`) como surrogate PK.
--    - `uk_expediente` inicia por `id_edicao_diario` (cobrindo buscas por
--      `id_edicao_diario` sem exigir índice secundário redundante na Fase 3).
--    - Sem coluna `ds_conteudo_texto_tokens` nem índice GIN (busca em RAM).
-- -----------------------------------------------------------------------------
CREATE TABLE public.expediente (
    id                   bigint DEFAULT nextval('public.seq_expediente'::regclass) NOT NULL,
    dt_disponibilizacao  date NOT NULL,
    id_edicao_diario     bigint NOT NULL,
    ds_tipo_comunicacao  character varying(50) NOT NULL,
    nm_unidade           character varying(200) NOT NULL,
    nr_processo          character varying(26),
    cd_classe            bigint,
    ds_classe            character varying(150),
    ds_link_expediente   character varying(500),
    cd_expediente        bigint,
    ds_conteudo_texto    text NOT NULL,
    CONSTRAINT pk_expediente PRIMARY KEY (id, dt_disponibilizacao),
    CONSTRAINT uk_expediente UNIQUE (id_edicao_diario, nr_processo, cd_expediente, dt_disponibilizacao),
    CONSTRAINT fk_expediente_edicao_diario FOREIGN KEY (id_edicao_diario)
        REFERENCES public.edicao_diario(id)
) PARTITION BY RANGE (dt_disponibilizacao);

ALTER TABLE public.expediente OWNER TO radar;

-- -----------------------------------------------------------------------------
-- 6. Tabela Particionada: public.parte_expediente
--    - `uk_parte_expediente` unicizada por `(id_expediente, nm_parte, dt_disponibilizacao)`
--      (já inicia por `id_expediente`, atendendo joins/FKs).
-- -----------------------------------------------------------------------------
CREATE TABLE public.parte_expediente (
    id                   bigint DEFAULT nextval('public.seq_parte_expediente'::regclass) NOT NULL,
    dt_disponibilizacao  date NOT NULL,
    nm_parte             character varying(300) NOT NULL,
    cd_polo              character varying(1) NOT NULL,
    id_expediente        bigint NOT NULL,
    CONSTRAINT pk_parte_expediente PRIMARY KEY (id, dt_disponibilizacao),
    CONSTRAINT uk_parte_expediente UNIQUE (id_expediente, nm_parte, dt_disponibilizacao),
    CONSTRAINT fk_parte_expediente_expediente_id FOREIGN KEY (id_expediente, dt_disponibilizacao)
        REFERENCES public.expediente(id, dt_disponibilizacao)
) PARTITION BY RANGE (dt_disponibilizacao);

ALTER TABLE public.parte_expediente OWNER TO radar;

CREATE INDEX idx_parte_expediente_nm_parte
    ON public.parte_expediente USING btree (nm_parte);

-- -----------------------------------------------------------------------------
-- 7. Tabela Particionada: public.advogado_expediente
--    - Sem `id_advogado` e sem FK para `public.advogado` (armazena todos os
--      advogados extraídos do expediente, `nm_advogado NOT NULL`).
--    - `uk_advogado_expediente` já inicia por `id_expediente` (cobrindo buscas
--      por `id_expediente` sem índice secundário redundante).
--    - `id` promovido para `bigint` para suportar crescimento multi-ano.
-- -----------------------------------------------------------------------------
CREATE TABLE public.advogado_expediente (
    id                   bigint DEFAULT nextval('public.seq_advogado_expediente'::regclass) NOT NULL,
    dt_disponibilizacao  date NOT NULL,
    id_expediente        bigint NOT NULL,
    nm_advogado          character varying(100) NOT NULL,
    nr_oab               bigint,
    uf_oab               character varying(2),
    CONSTRAINT pk_advogado_expediente PRIMARY KEY (id, dt_disponibilizacao),
    CONSTRAINT uk_advogado_expediente UNIQUE (id_expediente, nm_advogado, dt_disponibilizacao),
    CONSTRAINT fk_advogado_expediente_expediente_id FOREIGN KEY (id_expediente, dt_disponibilizacao)
        REFERENCES public.expediente(id, dt_disponibilizacao)
) PARTITION BY RANGE (dt_disponibilizacao);

ALTER TABLE public.advogado_expediente OWNER TO radar;

CREATE INDEX idx_advogado_expediente_nm_advogado
    ON public.advogado_expediente USING btree (nm_advogado);

-- -----------------------------------------------------------------------------
-- 8. Tabela Particionada: public.advogado_filtro_item_expediente
--    - `uk_advogado_filtro_item_expediente` invertida para iniciar por
--      `id_expediente`, cobrindo buscas por `id_expediente`.
--    - Índice secundário mantido em `(id_advogado_filtro_item)` para acelerar
--      montagem de clipping e consultas por filtro do advogado.
-- -----------------------------------------------------------------------------
CREATE TABLE public.advogado_filtro_item_expediente (
    id                       bigint DEFAULT nextval('public.advogado_filtro_item_expediente_id_seq'::regclass) NOT NULL,
    dt_disponibilizacao      date NOT NULL,
    id_advogado_filtro_item  bigint NOT NULL,
    id_expediente            bigint NOT NULL,
    CONSTRAINT pk_advogado_filtro_item_expediente PRIMARY KEY (id, dt_disponibilizacao),
    CONSTRAINT uk_advogado_filtro_item_expediente UNIQUE (id_expediente, id_advogado_filtro_item, dt_disponibilizacao),
    CONSTRAINT fk_advogado_filtro_item_expediente_id_advogado_filtro_item FOREIGN KEY (id_advogado_filtro_item)
        REFERENCES public.advogado_filtro_item(id),
    CONSTRAINT fk_advogado_filtro_item_expediente_id_expediente FOREIGN KEY (id_expediente, dt_disponibilizacao)
        REFERENCES public.expediente(id, dt_disponibilizacao)
) PARTITION BY RANGE (dt_disponibilizacao);

ALTER TABLE public.advogado_filtro_item_expediente OWNER TO radar;

CREATE INDEX ix_advogado_filtro_item_expediente_id_advogado_filtro_item
    ON public.advogado_filtro_item_expediente USING btree (id_advogado_filtro_item);

-- -----------------------------------------------------------------------------
-- 9. Garantias finais de privilégios para o usuário `radar`
-- -----------------------------------------------------------------------------
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO radar;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO radar;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA staging TO radar;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA staging TO radar;

COMMIT;
