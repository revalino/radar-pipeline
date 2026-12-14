#!/usr/bin/env python3
"""
Orquestrador de Execução Paralela do Pipeline DJEN — Opção B (3 Fases)
com Controle de Idempotência por Arquivo JSON (`public.controle_arquivo_djen`).

Estrutura de Bucket Suportada (default: `diarios-dev`):
  `gs://<bucket>/<yyyymmdd>/<tribunal>/<arquivos.json>`
  Exemplos:
    - Todos os tribunais da data: `gs://diarios-dev/20261113/*/*.json`
    - Tribunal específico:        `gs://diarios-dev/20261113/TJDFT/*.json`
"""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
import json
import math
import os
import subprocess
import time
from pathlib import Path
from typing import Any

from pipeline_djen_to_postgres import (
    carregar_filtros_postgres,
    carregar_manifest_do_cache_gcs,
    compilar_todos_os_filtros,
    construir_gcs_uri_estruturada,
    construir_indice_filtros_aho_corasick,
    extrair_metadados_caminho_blob,
    filtrar_itens_em_memoria,
    finalizar_particao_dia_postgres,
    gravar_shard_staging_copy_postgres,
    ler_payloads_json_do_gcs_paralelo,
    ler_payloads_json_locais,
    listar_blobs_gcs,
    normalizar_data_ref_yyyymmdd,
    normalizar_tribunal,
    obter_arquivos_controlados_postgres,
    preparar_execucao_staging_e_cache,
)


def _executar_shard_filtro_em_processo(
    shard_args: dict[str, Any],
) -> dict[str, Any]:
    inicio = time.perf_counter()
    task_index = shard_args["task_index"]
    task_count = shard_args["task_count"]
    gcs_uri = shard_args.get("gcs_uri")
    local_path = shard_args.get("local_path")
    filtros_diretos = shard_args["filtros_diretos"]
    particao_aho = shard_args["particao_aho_precompilada"]
    dt_iso = shard_args["dt_disponibilizacao_iso"]
    controle_por_blob = shard_args.get("controle_por_blob")
    max_download_threads = shard_args.get("max_download_threads", 4)

    fonte = (
        ler_payloads_json_do_gcs_paralelo(
            gcs_uri,
            task_index=task_index,
            task_count=task_count,
            max_download_threads=max_download_threads,
            controle_por_blob=controle_por_blob,
        )
        if gcs_uri
        else ler_payloads_json_locais(
            Path(local_path),
            task_index=task_index,
            task_count=task_count,
            controle_por_blob=controle_por_blob,
        )
    )

    filtrados, total_lidos, stats_arquivos = filtrar_itens_em_memoria(
        fonte,
        filtros_diretos=filtros_diretos,
        particao_aho_precompilada=particao_aho,
        dt_disponibilizacao_iso=dt_iso,
    )
    duracao_s = round(time.perf_counter() - inicio, 3)

    return {
        "task_index": task_index,
        "total_lidos": total_lidos,
        "registros_filtrados": filtrados,
        "stats_arquivos": stats_arquivos,
        "duracao_filtro_s": duracao_s,
    }


def orquestrar_multiprocess_controlado(
    gcs_uri: str | None,
    local_path: Path,
    postgres_dsn: str | None,
    bucket_name: str,
    data_ref: str,
    tribunal: str | None,
    num_shards_cpu: int,
    max_concurrent_db_writers: int,
    force_reprocess: bool = False,
    maintenance_work_mem: str = "128MB",
    simulate_local: bool = False,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    data_ref_str, data_ref_date, _ = normalizar_data_ref_yyyymmdd(data_ref)
    dt_iso = data_ref_date.isoformat()
    trib_norm = normalizar_tribunal(tribunal)
    bucket_controle = bucket_name if gcs_uri else "local"

    controle_por_blob: dict[str, dict[str, Any]] | None = None
    resumo_fase1: dict[str, Any] = {}

    if simulate_local:
        filtros_mock = [
            {"id": 501, "cd_tipo": "S1", "ds_valor_item": "RS0028408"},
            {"id": 502, "cd_tipo": "S3", "ds_valor_item": "DF28787A"},
            {"id": 503, "cd_tipo": "S2", "ds_valor_item": "0726304-55.2026.8.07.0020"},
            {"id": 504, "cd_tipo": "S4", "ds_valor_item": "REDE D'OR SÃO LUIZ"},
            {
                "id": 505,
                "cd_tipo": "S5",
                "ds_valor_item": '"LUIZ HENRIQUE CAETANO BARCELOS" + "TJDFT" - "STF"',
            },
        ]
        filtros_diretos, particao_aho_compilada = compilar_todos_os_filtros(filtros_mock)
    else:
        if not postgres_dsn:
            raise ValueError("Informe --postgres-dsn para execução real.")

        # Fase 1: Prepara staging e valida idempotência por arquivo
        resumo_fase1 = preparar_execucao_staging_e_cache(
            conn_dsn=postgres_dsn,
            bucket_name=bucket_controle,
            data_ref=data_ref_str,
            gcs_uri=gcs_uri,
            tribunal=trib_norm,
            force_reprocess=force_reprocess,
            publicar_cache_gcs=False,
        )
        if resumo_fase1.get("skip_run"):
            resumo_skip = {
                "modo": "local-multiprocess",
                "status": "SKIPPED_IDEMPOTENT",
                "data_ref": data_ref_str,
                "tribunal": trib_norm or "TODOS",
                "fase1": resumo_fase1,
                "tempo_total_s": round(time.perf_counter() - t0, 3),
            }
            print("\n=== Resumo da Orquestração Paralela ===")
            print(json.dumps(resumo_skip, indent=2, ensure_ascii=False))
            return resumo_skip

        filtros_diretos, filtros_texto = carregar_filtros_postgres(postgres_dsn)
        particao_aho_compilada = construir_indice_filtros_aho_corasick(filtros_texto)
        controle_por_blob = obter_arquivos_controlados_postgres(
            conn_dsn=postgres_dsn,
            data_ref_date=data_ref_date,
            bucket_name=bucket_controle,
            tribunal=trib_norm,
        )

    print(
        f"[Orquestrador] Iniciando Fase 2 com {num_shards_cpu} workers em paralelo "
        f"(data={data_ref_str} | tribunal={trib_norm or 'TODOS'} | origem={gcs_uri or local_path} | "
        f"limite escrita simultânea COPY = {max_concurrent_db_writers})..."
    )

    tarefas_shard = [
        {
            "task_index": idx,
            "task_count": num_shards_cpu,
            "gcs_uri": gcs_uri,
            "local_path": str(local_path),
            "filtros_diretos": filtros_diretos,
            "particao_aho_precompilada": particao_aho_compilada,
            "dt_disponibilizacao_iso": dt_iso,
            "controle_por_blob": controle_por_blob,
            "max_download_threads": 4,
        }
        for idx in range(num_shards_cpu)
    ]

    total_itens_lidos = 0
    total_expedientes_filtrados = 0
    total_arquivos_processados = 0
    metricas_banco_acumuladas: dict[str, int] = {}

    with (
        ProcessPoolExecutor(max_workers=num_shards_cpu) as cpu_pool,
        ThreadPoolExecutor(max_workers=max_concurrent_db_writers) as db_writer_pool,
    ):
        futuros_filtro = [
            cpu_pool.submit(_executar_shard_filtro_em_processo, t) for t in tarefas_shard
        ]
        futuros_escrita = []

        for fut in as_completed(futuros_filtro):
            res_shard = fut.result()
            idx = res_shard["task_index"]
            lidos = res_shard["total_lidos"]
            filtrados = res_shard["registros_filtrados"]
            stats_arqs = res_shard["stats_arquivos"]
            total_itens_lidos += lidos
            total_expedientes_filtrados += len(filtrados)
            total_arquivos_processados += len(stats_arqs)

            print(
                f"  -> [Worker CPU {idx + 1}/{num_shards_cpu}] Concluído em {res_shard['duracao_filtro_s']}s: "
                f"{len(stats_arqs)} arquivo(s), {lidos} lidos, {len(filtrados)} selecionados."
            )

            if (filtrados or stats_arqs) and not simulate_local and postgres_dsn:
                fut_db = db_writer_pool.submit(
                    gravar_shard_staging_copy_postgres,
                    postgres_dsn,
                    data_ref_str,
                    bucket_controle,
                    filtrados,
                    stats_arqs,
                    idx,
                    5,
                    resumo_fase1.get("edicoes_por_orgao"),
                )
                futuros_escrita.append((idx, fut_db))

        for idx, fut_db in futuros_escrita:
            m = fut_db.result()
            for k, v in m.items():
                metricas_banco_acumuladas[k] = metricas_banco_acumuladas.get(k, 0) + v
            print(f"  -> [Writer COPY Shard {idx + 1}] Staging persistida com sucesso no PostgreSQL.")

    resumo_fase3: dict[str, Any] = {}
    if not simulate_local and postgres_dsn:
        resumo_fase3 = finalizar_particao_dia_postgres(
            conn_dsn=postgres_dsn,
            data_ref=data_ref_str,
            bucket_name=bucket_controle,
            gcs_uri=gcs_uri,
            tribunal=trib_norm,
            force_reprocess=force_reprocess,
            maintenance_work_mem=maintenance_work_mem,
            validar_completude_gcs=bool(gcs_uri),
        )

    resumo = {
        "modo": "local-multiprocess",
        "origem": gcs_uri or str(local_path),
        "data_ref": data_ref_str,
        "tribunal": trib_norm or "TODOS",
        "shards_cpu_paralelos": num_shards_cpu,
        "max_concurrent_db_writers": max_concurrent_db_writers,
        "total_arquivos_processados": total_arquivos_processados,
        "total_publicacoes_varridas": total_itens_lidos,
        "total_expedientes_selecionados": total_expedientes_filtrados,
        "fase1": resumo_fase1,
        "metricas_copy_staging": metricas_banco_acumuladas,
        "fase3_finalize": resumo_fase3,
        "tempo_total_s": round(time.perf_counter() - t0, 3),
    }
    print("\n=== Resumo da Orquestração Paralela ===")
    print(json.dumps(resumo, indent=2, ensure_ascii=False))
    return resumo


def orquestrar_cloud_run_jobs_no_gcp(
    project_id: str,
    region: str,
    job_name: str,
    gcs_uri: str,
    data_ref_param: str,
    tribunal_param: str | None = None,
    max_filtros_por_particao: int = 250000,
    arquivos_por_shard: int = 30,
    max_parallel_db_writers: int = 16,
    max_total_tasks: int = 60,
    force_reprocess: bool = False,
    maintenance_work_mem: str = "128MB",
    dry_run: bool = False,
) -> dict[str, Any]:
    data_ref_str, _, _ = normalizar_data_ref_yyyymmdd(data_ref_param)
    trib_norm = normalizar_tribunal(tribunal_param) or ""
    force_flag = "true" if force_reprocess else "false"

    bucket_name, blobs = listar_blobs_gcs(gcs_uri)
    qtd_arquivos = len(blobs)
    tribunais_detectados = sorted(
        {extrair_metadados_caminho_blob(b.name)[1] or "OUTROS" for b in blobs}
    )

    if qtd_arquivos == 0:
        print(f"[Orquestrador GCP] Nenhum arquivo .json encontrado em {gcs_uri}. Nada a executar.")
        return {"arquivos_encontrados": 0, "tasks_disparadas": 0}

    tasks_calculadas = max(
        1, min(max_total_tasks, math.ceil(qtd_arquivos / max(1, arquivos_por_shard)))
    )
    paralelismo_seguro = min(tasks_calculadas, max(1, max_parallel_db_writers))
    cache_gcs_prefix = f"gs://{bucket_name}/_cache/{data_ref_str}"

    env = os.environ.copy()
    existing_attr = env.get("CLOUDSDK_METRICS_ENVIRONMENT", "")
    env["CLOUDSDK_METRICS_ENVIRONMENT"] = f"{existing_attr} datacloud.antigravity".strip()

    # Fase 1: 1 task (`prepare_run`) prepara staging, checa controle de arquivos e compila cache GCS
    cmd_fase1 = [
        "gcloud",
        "run",
        "jobs",
        "execute",
        job_name,
        f"--project={project_id}",
        f"--region={region}",
        "--tasks=1",
        (
            "--update-env-vars="
            f"WORKER_MODE=prepare_run,"
            f"GCS_BUCKET_NAME={bucket_name},"
            f"DJEN_DATA_REF={data_ref_str},"
            f"DJEN_TRIBUNAL={trib_norm},"
            f"GCS_DJEN_URI={gcs_uri},"
            f"MAX_FILTROS_POR_PARTICAO={max_filtros_por_particao},"
            f"FORCE_REPROCESS={force_flag}"
        ),
        "--wait",
    ]

    def _montar_cmds_fase2(tasks_efetivas: int) -> tuple[list[str], list[str]]:
        par = min(tasks_efetivas, max(1, max_parallel_db_writers))
        cmd_upd = [
            "gcloud",
            "run",
            "jobs",
            "update",
            job_name,
            f"--project={project_id}",
            f"--region={region}",
            f"--tasks={tasks_efetivas}",
            f"--parallelism={par}",
            (
                "--update-env-vars="
                f"WORKER_MODE=process_shard,"
                f"GCS_BUCKET_NAME={bucket_name},"
                f"DJEN_DATA_REF={data_ref_str},"
                f"DJEN_TRIBUNAL={trib_norm},"
                f"GCS_DJEN_URI={gcs_uri},"
                f"INDEX_CACHE_GCS_PREFIX={cache_gcs_prefix},"
                f"FORCE_REPROCESS={force_flag}"
            ),
        ]
        cmd_exec = [
            "gcloud",
            "run",
            "jobs",
            "execute",
            job_name,
            f"--project={project_id}",
            f"--region={region}",
            "--wait",
        ]
        return cmd_upd, cmd_exec

    # Fase 3: 1 task (`finalize_partition`) valida completude, cria índices e faz ATTACH/Merge
    cmd_fase3 = [
        "gcloud",
        "run",
        "jobs",
        "execute",
        job_name,
        f"--project={project_id}",
        f"--region={region}",
        "--tasks=1",
        (
            "--update-env-vars="
            f"WORKER_MODE=finalize_partition,"
            f"GCS_BUCKET_NAME={bucket_name},"
            f"DJEN_DATA_REF={data_ref_str},"
            f"DJEN_TRIBUNAL={trib_norm},"
            f"GCS_DJEN_URI={gcs_uri},"
            f"INDEX_CACHE_GCS_PREFIX={cache_gcs_prefix},"
            f"FORCE_REPROCESS={force_flag},"
            f"PG_MAINTENANCE_WORK_MEM={maintenance_work_mem}"
        ),
        "--wait",
    ]

    cmd_upd_prev, cmd_exec_prev = _montar_cmds_fase2(tasks_calculadas)

    plano: dict[str, Any] = {
        "bucket": bucket_name,
        "data_ref": data_ref_str,
        "tribunal": trib_norm or "TODOS",
        "force_reprocess": force_reprocess,
        "gcs_uri": gcs_uri,
        "cache_indices_gcs": cache_gcs_prefix,
        "max_filtros_por_particao": max_filtros_por_particao,
        "tribunais_detectados": tribunais_detectados,
        "arquivos_json_encontrados": qtd_arquivos,
        "arquivos_por_shard": arquivos_por_shard,
        "tasks_calculadas_estimadas": tasks_calculadas,
        "max_instancias_simultaneas_protecao_db": paralelismo_seguro,
        "comandos_gcloud": [
            " ".join(cmd_fase1),
            " ".join(cmd_upd_prev),
            " ".join(cmd_exec_prev),
            " ".join(cmd_fase3),
        ],
    }
    print("=== Plano de Orquestração em 3 Fases (Prepare -> Shards COPY -> Finalize Partition) ===")
    print(json.dumps(plano, indent=2, ensure_ascii=False))

    if not dry_run:
        # Fase 1
        subprocess.run(cmd_fase1, env=env, check=True)

        # Lê manifest.json para short-circuit ou dimensionamento exato pelos arquivos pendentes
        manifest = carregar_manifest_do_cache_gcs(cache_gcs_prefix)
        plano["manifest_fase1"] = manifest
        if manifest.get("skip_run"):
            print(
                f"[Orquestrador GCP] SKIPPED: {manifest.get('motivo', 'arquivos já publicados')}."
            )
            plano["status"] = "SKIPPED_IDEMPOTENT"
            return plano

        pendentes = int(manifest.get("arquivos_pendentes", qtd_arquivos))
        if pendentes > 0:
            tasks_efetivas = max(
                1, min(max_total_tasks, math.ceil(pendentes / max(1, arquivos_por_shard)))
            )
            cmd_upd, cmd_exec = _montar_cmds_fase2(tasks_efetivas)
            plano["tasks_efetivas_fase2"] = tasks_efetivas
            subprocess.run(cmd_upd, env=env, check=True)
            subprocess.run(cmd_exec, env=env, check=True)
        else:
            print("[Orquestrador GCP] 0 arquivos pendentes para Fase 2 (já em staging). Seguindo para Fase 3...")
            plano["tasks_efetivas_fase2"] = 0

        # Fase 3
        subprocess.run(cmd_fase3, env=env, check=True)
        plano["status"] = "SUCCESS"

    return plano


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Orquestrador Paralelo DJEN (Opção B — 3 Fases): gs://<bucket>/<yyyymmdd>/<tribunal>/*.json"
    )
    parser.add_argument(
        "--mode",
        choices=["local-multiprocess", "cloud-run"],
        default="local-multiprocess",
        help="Modo de orquestração: 'local-multiprocess' ou 'cloud-run' (GCP Shards)",
    )
    parser.add_argument(
        "--simulate-local",
        action="store_true",
        help="Simula a orquestração paralela localmente usando djen-exemplo.json (sem Postgres)",
    )
    parser.add_argument(
        "--local-path",
        type=Path,
        default=Path(__file__).resolve().parent / "djen-exemplo.json",
        help="Pasta ou arquivo .json local",
    )
    parser.add_argument(
        "--gcs-bucket",
        default=os.environ.get("GCS_BUCKET_NAME", "diarios-dev"),
        help="Nome do bucket no Cloud Storage (default: diarios-dev)",
    )
    parser.add_argument(
        "--data-ref",
        default=os.environ.get("DJEN_DATA_REF"),
        help="Data de referência estritamente no formato yyyymmdd (ex.: 20261113).",
    )
    parser.add_argument(
        "--tribunal",
        default=os.environ.get("DJEN_TRIBUNAL"),
        help="Sigla do tribunal opcional (ex.: TJDFT). Se omitido, varre todos os tribunais de yyyymmdd/*/*.json.",
    )
    parser.add_argument(
        "--gcs-uri",
        default=os.environ.get("GCS_DJEN_URI"),
        help="URI completa opcional (ex.: gs://diarios-dev/20261113/TJDFT/*.json).",
    )
    parser.add_argument(
        "--usar-local",
        action="store_true",
        help="No modo local-multiprocess, lê do disco local (--local-path) em vez do bucket GCS",
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("POSTGRES_DSN"),
        help="String de conexão do Cloud SQL PostgreSQL",
    )
    parser.add_argument(
        "--num-shards",
        type=int,
        default=4,
        help="Quantidade de shards/processos de CPU no modo local-multiprocess (default: 4)",
    )
    parser.add_argument(
        "--max-concurrent-db-writers",
        type=int,
        default=4,
        help="Máximo de instâncias escrevendo simultaneamente no PostgreSQL (default: 4)",
    )
    parser.add_argument(
        "--arquivos-por-shard",
        type=int,
        default=30,
        help="[Modo cloud-run] Quantidade média de arquivos JSON por task (default: 30)",
    )
    parser.add_argument(
        "--max-filtros-por-particao",
        type=int,
        default=250000,
        help="[Modo cloud-run] Máximo de filtros por partição Aho-Corasick (default: 250000)",
    )
    parser.add_argument(
        "--force-reprocess",
        action="store_true",
        help="Força reprocessamento completo do escopo ignorando arquivos já publicados",
    )
    parser.add_argument(
        "--maintenance-work-mem",
        default=os.environ.get("PG_MAINTENANCE_WORK_MEM", "128MB"),
        help="[Fase 3] Valor de maintenance_work_mem na criação de índices (default: 128MB)",
    )
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", "techub-spanner-demo"),
        help="[Modo cloud-run] ID do projeto GCP",
    )
    parser.add_argument(
        "--region",
        default=os.environ.get("GCP_REGION", "southamerica-east1"),
        help="[Modo cloud-run] Região do Cloud Run Job",
    )
    parser.add_argument(
        "--job-name",
        default="job-radar-djen-pipeline",
        help="[Modo cloud-run] Nome do Cloud Run Job",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="[Modo cloud-run] Apenas exibe o plano de execução sem disparar o job",
    )
    args = parser.parse_args()

    data_ref_str, _, _ = normalizar_data_ref_yyyymmdd(args.data_ref)
    trib_norm = normalizar_tribunal(args.tribunal)

    gcs_uri_efetiva = None
    if not args.simulate_local and not args.usar_local:
        gcs_uri_efetiva = args.gcs_uri or construir_gcs_uri_estruturada(
            bucket_name=args.gcs_bucket,
            data_ref=data_ref_str,
            tribunal=trib_norm,
        )

    if args.mode == "local-multiprocess":
        orquestrar_multiprocess_controlado(
            gcs_uri=gcs_uri_efetiva,
            local_path=args.local_path,
            postgres_dsn=args.postgres_dsn,
            bucket_name=args.gcs_bucket,
            data_ref=data_ref_str,
            tribunal=trib_norm,
            num_shards_cpu=args.num_shards,
            max_concurrent_db_writers=args.max_concurrent_db_writers,
            force_reprocess=args.force_reprocess,
            maintenance_work_mem=args.maintenance_work_mem,
            simulate_local=args.simulate_local,
        )
    else:
        orquestrar_cloud_run_jobs_no_gcp(
            project_id=args.project_id,
            region=args.region,
            job_name=args.job_name,
            gcs_uri=gcs_uri_efetiva or construir_gcs_uri_estruturada(
                bucket_name=args.gcs_bucket,
                data_ref=data_ref_str,
                tribunal=trib_norm,
            ),
            data_ref_param=data_ref_str,
            tribunal_param=trib_norm,
            max_filtros_por_particao=args.max_filtros_por_particao,
            arquivos_por_shard=args.arquivos_por_shard,
            max_parallel_db_writers=args.max_concurrent_db_writers,
            force_reprocess=args.force_reprocess,
            maintenance_work_mem=args.maintenance_work_mem,
            dry_run=args.dry_run,
        )


if __name__ == "__main__":
    main()
