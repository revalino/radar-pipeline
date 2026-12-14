#!/usr/bin/env python3
"""
Pipeline DJEN — Opção B (Particionamento Diário + COPY em Staging + ATTACH PARTITION)
com Controle de Idempotência por Arquivo JSON (`public.controle_arquivo_djen`) e
Motor de Busca Unificado por `advogado_filtro.cd_tipo` (`S1`..`S5`).

Arquitetura em 3 Fases (`--worker-mode` / `WORKER_MODE`):
1. `prepare_run` (alias `build_index` — Fase 1, 1 task antes dos shards):
   - Valida a data `yyyymmdd` (`dt_disponibilizacao`).
   - Consulta `public.controle_arquivo_djen` e compara com os blobs no GCS (`gcs_generation`):
     * Se 100% dos arquivos do escopo já estiverem `PUBLICADO` com o mesmo `gcs_generation`
       (e não for `--force-reprocess`), publica `manifest.json` com `skip_run=true` e encerra.
     * Se houver retomada após falha parcial, preserva `staging.*_<yyyymmdd>` e pula os
       arquivos já marcados como `CARREGADO_STAGING`.
     * Se for `--force-reprocess` ou houver arquivo alterado em staging, recria `staging.*_<yyyymmdd>`
       limpa para o escopo.
   - Cria em 1 único statement as edições do dia em `public.edicao_diario` (`WHERE NOT EXISTS`)
     e inclui o mapa `{id_orgao -> id_edicao_diario}` no `manifest.json` do GCS.
   - Lê `public.advogado_filtro_item INNER JOIN public.advogado_filtro` (vigentes em ambas contra
     `now()`) em streaming 1 única vez no Postgres (zero leitura de `public.advogado`), compila:
     * `filtros_diretos.bin`: índices O(1) para `S1`/`S3` (OAB em `destinatarioadvogados`) e
       `S2` (`numero_processo`) — fora do Aho-Corasick;
     * `aho_part_<p>.bin`: K autômatos Aho-Corasick (com Âncora + Pós-verificação) exclusivos
       para `S4` (busca exata) e `S5` (busca inteligente Google-like com `+`, `-`, `""`, `*` e espaço=`OR`);
     e publica tudo em `gs://<bucket>/_cache/<yyyymmdd>/`.

2. `process_shard` (Fase 2 — F shards paralelos em Round-Robin):
   - Consulta `public.controle_arquivo_djen` e pula imediatamente arquivos já carregados
     com o mesmo `gcs_generation` (0 download do GCS, 0 HTML clean, 0 Aho-Corasick).
   - Baixa os arquivos pendentes em paralelo e executa a filtragem `S1`..`S5`:
     * Busca direta O(1) no JSON para `S1`/`S3` (OAB) e `S2` (`numero_processo`);
     * Busca Aho-Corasick (+ pós-verificação) no corpus normalizado para `S4` e `S5`.
   - Para cada expediente selecionado (match em >= 1 filtro `S1`..`S5`), extrai todas as
     partes (dedup por `nm_parte`) e todos os advogados de `destinatarioadvogados` (dedup
     por `nm_advogado`, sem `id_advogado`).
   - Usa o mapa `edicoes_por_orgao` pré-carregado do `manifest.json` (0 queries/inserts em
     `public.diario` e `public.edicao_diario` nos shards; fallback sob demanda apenas p/ órgão inesperado).
   - Em 1 transação atômica por shard:
     * Reserva `N` IDs da `public.seq_expediente` em 1 única query (`generate_series`);
     * Executa 4 `COPY ... FROM STDIN` puros nas tabelas `staging.*_<yyyymmdd>` (sem índices/FKs);
     * Registra os arquivos processados em `public.controle_arquivo_djen` (`CARREGADO_STAGING`).
     Se ocorrer qualquer erro antes do `COMMIT`, tudo sofre `ROLLBACK` (zero duplicatas).

3. `finalize_partition` (Fase 3 — 1 task após os shards):
   - Verifica completude de 100% dos arquivos esperados do escopo em `public.controle_arquivo_djen`.
   - Consolida eventual duplicata de `(id_edicao_diario, nr_processo, cd_expediente)` entre arquivos
     distintos na staging.
   - Se a partição `public.expediente_<yyyymmdd>` ainda não existe (ou é dia completo com `--force-reprocess`):
     * Cria PK, UK, índices secundários e `CHECK` em lote nas 4 tabelas `staging.*_<yyyymmdd>`;
     * Faz swap atômico (`DETACH`/`DROP` se reprocessamento + `SET SCHEMA public` + `ATTACH PARTITION`)
       e marca os arquivos como `PUBLICADO`.
   - Se a partição do dia já existe (ex.: execução de `--tribunal` isolado ou arquivos tardios):
     * Executa merge set-based da `staging.*_<yyyymmdd>` na partição já anexada sem afetar
       os demais tribunais do dia, descarta a staging e marca os arquivos como `PUBLICADO`.
"""

from __future__ import annotations

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import fnmatch
from functools import lru_cache
import gc
import html
import json
import os
import pickle
import random
import re
import time
import unicodedata
from pathlib import Path
from typing import Any, Iterable
from zoneinfo import ZoneInfo


# =============================================================================
# 1. Utilitários de Data, Normalização e Higienização (OAB, HTML e Acentos)
# =============================================================================

_RE_DATA_YYYYMMDD = re.compile(r"^\d{8}$")
_RE_MAINT_WORK_MEM = re.compile(r"^\d+(kB|MB|GB)$", re.IGNORECASE)
_RE_SCRIPT_STYLE = re.compile(r"<(script|style)\b[^>]*>.*?</\1>", re.IGNORECASE | re.DOTALL)
_RE_HTML_TAG = re.compile(r"<[^>]+>")
_RE_ESPACOS = re.compile(r"\s+")
_RE_ESPACO_ANTES_PONTUACAO = re.compile(r"\s+([,.;:!?])")
_RE_OAB_PREFIXO = re.compile(r"^OAB[\s/.\-]*")
_RE_OAB_UF_NUM = re.compile(r"^([A-Z]{2})[\s/.\-]*([0-9][0-9.\s]*)[\s\-]*[A-Z]*$")
_RE_OAB_NUM_UF = re.compile(r"^([0-9][0-9.\s]*)[A-Z]*[\s/.\-]+([A-Z]{2})$")
_RE_WILD_COLAPSO = re.compile(r"\*(?:\s*\*)+")

TABELAS_PARTICIONADAS = (
    "expediente",
    "parte_expediente",
    "advogado_expediente",
    "advogado_filtro_item_expediente",
)

# Tipos de pesquisa em `public.advogado_filtro.cd_tipo`
TIPOS_FILTRO_OAB = frozenset({"S1", "S3"})
TIPO_FILTRO_PROCESSO = "S2"
TIPO_FILTRO_EXATO = "S4"
TIPO_FILTRO_GOOGLE = "S5"
TIPOS_FILTRO_TEXTO = frozenset({TIPO_FILTRO_EXATO, TIPO_FILTRO_GOOGLE})
TIPOS_FILTRO_VALIDOS = TIPOS_FILTRO_OAB | {TIPO_FILTRO_PROCESSO} | TIPOS_FILTRO_TEXTO

# Máscara de fronteira de palavra no autômato Aho-Corasick e na pós-verificação
FRONT_NENHUMA = 0  # *termo* (contém)
FRONT_ESQ = 1      # termo*  (começa com)
FRONT_DIR = 2      # *termo  (termina com)
FRONT_AMBAS = 3    # termo   (palavra/expressão exata)

IndiceOabDireto = dict[str, dict[int, tuple[int, ...]]]
IndiceProcessoDireto = dict[str, tuple[int, ...]]
FiltrosDiretos = dict[str, Any]
# ClausulaTexto:
#   ("LIT", padrao_norm: str, mascara_fronteira: int)
#   ("WILD", partes: tuple[tuple[str, int], ...])
ClausulaTexto = tuple[Any, ...]
# MapaPosVerificacaoS5:
#   chave_negativa (< 0) -> (item_id: int, extras_and: tuple[ClausulaTexto, ...], exclusoes_not: tuple[ClausulaTexto, ...])
MapaPosVerificacaoS5 = dict[int, tuple[int, tuple[ClausulaTexto, ...], tuple[ClausulaTexto, ...]]]

# Termos jurídicos ultra-frequentes no DJEN: evitados como âncora na Trie quando há
# outro termo mais seletivo combinado via '+' ou operador 'E'.
_TERMOS_ULTRA_FREQUENTES_DJEN: frozenset[str] = frozenset(
    {
        "INTIMACAO",
        "DECISAO",
        "DESPACHO",
        "SENTENCA",
        "PROCESSO",
        "TRIBUNAL",
        "AUTOS",
        "JUIZ",
        "JUIZO",
        "ADVOGADO",
        "PARTE",
        "AUTOR",
        "REU",
        "ACAO",
        "PRAZO",
        "DIAS",
        "PUBLIQUE-SE",
        "INTIME-SE",
        "CUMPRA-SE",
        "VISTOS",
        "JUSTICA",
        "PODER JUDICIARIO",
        "CITACAO",
        "RECURSO",
        "AUDIENCIA",
        "EXECUCAO",
        "VARA",
        "COMARCA",
    }
)


def obter_data_ref_padrao() -> str:
    """Retorna a data atual no fuso de Brasília no formato `yyyymmdd` (ex.: '20261114')."""
    agora_brt = dt.datetime.now(ZoneInfo("America/Sao_Paulo"))
    return agora_brt.strftime("%Y%m%d")


def normalizar_data_ref_yyyymmdd(data_ref: str | None) -> tuple[str, dt.date, dt.date]:
    """
    Valida estritamente a data de referência no formato `yyyymmdd` e retorna:
      (data_ref_str, data_inicio, data_fim_exclusiva)
    """
    bruta = (data_ref or obter_data_ref_padrao()).strip()
    if not _RE_DATA_YYYYMMDD.fullmatch(bruta):
        raise ValueError(
            f"data_ref inválida: '{bruta}'. Utilize exatamente o formato yyyymmdd (ex.: 20261113)."
        )
    data_inicio = dt.datetime.strptime(bruta, "%Y%m%d").date()
    data_fim = data_inicio + dt.timedelta(days=1)
    return bruta, data_inicio, data_fim


def normalizar_tribunal(tribunal: str | None) -> str | None:
    limpo = (tribunal or "").strip().upper()
    if not limpo or limpo == "*":
        return None
    return limpo


def normalizar_sigla_orgao(sigla_bruta: str | None) -> str:
    limpa = (sigla_bruta or "").strip().upper()
    return ("OAB" if limpa == "CFOAB" else limpa)[:6] or "OUTROS"


def limpar_html_texto(texto: str | None) -> str:
    """
    Remove tags HTML (<p>, <br>, <div>, <style>, etc.), NUL bytes e decodifica
    entidades HTML (&nbsp;, &ccedil;, &atilde;, &#160;, inclusive duplamente escapadas)
    antes da pesquisa Aho-Corasick e do COPY no PostgreSQL.
    Possui fast-path para textos que não contêm '<' nem '&'.
    """
    if not texto:
        return ""
    limpo = str(texto).replace("\x00", "")
    if "<" in limpo or "&" in limpo:
        limpo = _RE_SCRIPT_STYLE.sub(" ", limpo)
        limpo = _RE_HTML_TAG.sub(" ", limpo)
        limpo = html.unescape(html.unescape(limpo))
        if "<" in limpo:
            limpo = _RE_HTML_TAG.sub(" ", limpo)
    limpo = limpo.replace("\xa0", " ").replace("\u200b", "")
    limpo = _RE_ESPACOS.sub(" ", limpo).strip()
    return _RE_ESPACO_ANTES_PONTUACAO.sub(r"\1", limpo)


def limpar_nr_oab(numero_oab: str | int | None) -> int | None:
    """Remove caracteres não-numéricos (ex.: '28787A' -> 28787) e converte para int."""
    if numero_oab is None:
        return None
    apenas_digitos_oab = re.sub(r"[^0-9]", "", str(numero_oab))
    return int(apenas_digitos_oab) if apenas_digitos_oab else None


def normalizar_texto(texto: str | None) -> str:
    """Remove acentos, converte para maiúsculas e colapsa espaços múltiplos."""
    if not texto:
        return ""
    sem_acentos = "".join(
        ch
        for ch in unicodedata.normalize("NFKD", texto)
        if not unicodedata.combining(ch)
    )
    return _RE_ESPACOS.sub(" ", sem_acentos.upper()).strip()


def apenas_digitos(valor: str | None) -> str:
    """Retorna apenas os dígitos numéricos de uma string (para CPF, CNPJ, Processo)."""
    if not valor:
        return ""
    return re.sub(r"[^0-9]", "", valor)


def extrair_uf_e_nr_oab_filtro(valor_bruto: str | None) -> tuple[str, int] | None:
    """
    Extrai `(uf, nr_oab_int)` de filtros `S1`/`S3` no formato `UF + numero` (ex.: `DF002345` ->
    `('DF', 2345)`, `SP4348A` -> `('SP', 4348)`), descartando letras finais e zeros à esquerda
    do número (via conversão `int`).
    """
    texto = normalizar_texto(valor_bruto)
    if not texto:
        return None
    sem_oab = _RE_OAB_PREFIXO.sub("", texto).strip()
    if not sem_oab:
        return None

    m = _RE_OAB_UF_NUM.match(sem_oab)
    if m:
        uf = m.group(1)
        digitos = apenas_digitos(m.group(2))
    else:
        m2 = _RE_OAB_NUM_UF.match(sem_oab)
        if not m2:
            return None
        digitos = apenas_digitos(m2.group(1))
        uf = m2.group(2)

    if not digitos:
        return None
    nr = int(digitos)
    return (uf, nr) if nr > 0 else None


def _parse_bool_env(valor: str | None) -> bool:
    return (valor or "").strip().lower() in ("1", "true", "yes", "sim", "on")


# =============================================================================
# 2. Motor Aho-Corasick Serializável (`pyahocorasick` em C ou Fallback Python)
# =============================================================================

class AhoCorasickMatcher:
    """
    Encapsula o Autômato de Aho-Corasick para busca multi-padrão em passada única O(N),
    com validação de fronteira por padrão (`FRONT_AMBAS`, `FRONT_ESQ`, `FRONT_DIR`, `FRONT_NENHUMA`).
    Chaves lógicas são inteiros:
      - `chave > 0`: `advogado_filtro_item.id` direto (match imediato, sem pós-verificação);
      - `chave < 0`: identificador de ramo S5 no `mapa_pos_verificacao`.
    """

    def __init__(self) -> None:
        self._padroes_por_mascara: dict[str, dict[int, set[int]]] = {}
        self._num_padroes = 0
        self._c_automaton: Any = None
        self._trie: list[dict[str, int]] = [{}]
        self._output: list[list[tuple[int, tuple[tuple[int, tuple[int, ...]], ...]]]] = [[]]
        self._fail: list[int] = [0]
        self._compilado = False

    def adicionar_padrao(
        self,
        padrao_normalizado: str,
        chave_logica: int,
        mascara_fronteira: int = FRONT_AMBAS,
    ) -> None:
        if not padrao_normalizado:
            return
        por_mask = self._padroes_por_mascara.setdefault(padrao_normalizado, {})
        por_mask.setdefault(mascara_fronteira, set()).add(int(chave_logica))
        self._num_padroes = len(self._padroes_por_mascara)
        self._compilado = False

    def compilar(self, liberar_dicionario_fonte: bool = False) -> None:
        if not self._padroes_por_mascara:
            self._num_padroes = 0
            self._compilado = True
            return

        self._num_padroes = len(self._padroes_por_mascara)
        try:
            import ahocorasick  # type: ignore[import-not-found]

            automaton = ahocorasick.Automaton()
            for padrao, por_mask in self._padroes_por_mascara.items():
                grupos = tuple(
                    (mask, tuple(sorted(chaves)))
                    for mask, chaves in sorted(por_mask.items())
                )
                automaton.add_word(padrao, (len(padrao), grupos))
            automaton.make_automaton()
            self._c_automaton = automaton
            self._compilado = True
            if liberar_dicionario_fonte:
                self._padroes_por_mascara.clear()
            return
        except ImportError:
            self._c_automaton = None

        self._trie = [{}]
        self._output = [[]]
        self._fail = [0]

        for padrao, por_mask in self._padroes_por_mascara.items():
            grupos = tuple(
                (mask, tuple(sorted(chaves)))
                for mask, chaves in sorted(por_mask.items())
            )
            no = 0
            for ch in padrao:
                if ch not in self._trie[no]:
                    novo_no = len(self._trie)
                    self._trie.append({})
                    self._output.append([])
                    self._fail.append(0)
                    self._trie[no][ch] = novo_no
                no = self._trie[no][ch]
            self._output[no].append((len(padrao), grupos))

        fila: deque[int] = deque()
        for ch, proximo_no in self._trie[0].items():
            self._fail[proximo_no] = 0
            fila.append(proximo_no)

        while fila:
            atual = fila.popleft()
            for ch, proximo_no in self._trie[atual].items():
                fila.append(proximo_no)
                f = self._fail[atual]
                while f > 0 and ch not in self._trie[f]:
                    f = self._fail[f]
                self._fail[proximo_no] = self._trie[f].get(ch, 0)
                if self._output[self._fail[proximo_no]]:
                    self._output[proximo_no].extend(self._output[self._fail[proximo_no]])

        self._compilado = True
        if liberar_dicionario_fonte:
            self._padroes_por_mascara.clear()

    def buscar_chaves_no_texto(self, texto_normalizado: str) -> set[int]:
        if not self._compilado:
            self.compilar()
        if not texto_normalizado or self._num_padroes == 0:
            return set()

        encontradas: set[int] = set()
        n_texto = len(texto_normalizado)

        if self._c_automaton is not None:
            for idx_fim, (tam, grupos) in self._c_automaton.iter(texto_normalizado):
                inicio = idx_fim - tam + 1
                fim = idx_fim + 1
                esq_ok = inicio == 0 or not texto_normalizado[inicio - 1].isalnum()
                dir_ok = fim == n_texto or not texto_normalizado[fim].isalnum()
                mask_match = (FRONT_ESQ if esq_ok else 0) | (FRONT_DIR if dir_ok else 0)
                for req_mask, chaves in grupos:
                    if (mask_match & req_mask) == req_mask:
                        encontradas.update(chaves)
            return encontradas

        no = 0
        for idx, ch in enumerate(texto_normalizado):
            while no > 0 and ch not in self._trie[no]:
                no = self._fail[no]
            no = self._trie[no].get(ch, 0)
            if self._output[no]:
                fim = idx + 1
                dir_ok = fim == n_texto or not texto_normalizado[fim].isalnum()
                for tam, grupos in self._output[no]:
                    inicio = idx - tam + 1
                    esq_ok = inicio == 0 or not texto_normalizado[inicio - 1].isalnum()
                    mask_match = (FRONT_ESQ if esq_ok else 0) | (FRONT_DIR if dir_ok else 0)
                    for req_mask, chaves in grupos:
                        if (mask_match & req_mask) == req_mask:
                            encontradas.update(chaves)

        return encontradas


# =============================================================================
# 3. Compilação e Avaliação dos 5 Tipos de Pesquisa (`S1`..`S5`)
# =============================================================================

def _extrair_tupla_filtro(
    reg: dict[str, Any] | tuple[Any, ...],
) -> tuple[int, str, str]:
    if isinstance(reg, dict):
        return (
            int(reg["id"]),
            str(reg.get("cd_tipo") or "").strip().upper(),
            str(reg.get("ds_valor_item") or ""),
        )
    item_id, cd_tipo, valor_item = reg
    return (
        int(item_id),
        str(cd_tipo or "").strip().upper(),
        str(valor_item or ""),
    )


def criar_filtros_diretos_vazios() -> FiltrosDiretos:
    return {
        "formato_v": 4,
        "oab_por_uf": {},
        "processos": {},
        "total_s1": 0,
        "total_s2": 0,
        "total_s3": 0,
    }


def _registrar_filtro_direto_mutavel(
    oab_por_uf_mut: dict[str, dict[int, list[int]]],
    processos_mut: dict[str, list[int]],
    item_id: int,
    cd_tipo: str,
    valor_item: str,
    contadores: dict[str, int],
) -> bool:
    """Registra um item `S1`, `S2` ou `S3` nos dicionários O(1) de busca direta no JSON."""
    if cd_tipo in TIPOS_FILTRO_OAB:
        par_oab = extrair_uf_e_nr_oab_filtro(valor_item)
        if par_oab is None:
            contadores["invalidos"] += 1
            return False
        uf, nr_oab = par_oab
        oab_por_uf_mut.setdefault(uf, {}).setdefault(nr_oab, []).append(item_id)
        if cd_tipo == "S1":
            contadores["total_s1"] += 1
        else:
            contadores["total_s3"] += 1
        return True

    if cd_tipo == TIPO_FILTRO_PROCESSO:
        digitos_proc = apenas_digitos(valor_item)
        if not digitos_proc:
            contadores["invalidos"] += 1
            return False
        processos_mut.setdefault(digitos_proc, []).append(item_id)
        contadores["total_s2"] += 1
        return True

    return False


def _finalizar_filtros_diretos(
    oab_por_uf_mut: dict[str, dict[int, list[int]]],
    processos_mut: dict[str, list[int]],
    contadores: dict[str, int],
) -> FiltrosDiretos:
    oab_por_uf: IndiceOabDireto = {
        uf: {nr: tuple(sorted(set(ids))) for nr, ids in mapa_nr.items()}
        for uf, mapa_nr in oab_por_uf_mut.items()
    }
    processos: IndiceProcessoDireto = {
        nr_proc: tuple(sorted(set(ids)))
        for nr_proc, ids in processos_mut.items()
    }
    return {
        "formato_v": 4,
        "oab_por_uf": oab_por_uf,
        "processos": processos,
        "total_s1": contadores.get("total_s1", 0),
        "total_s2": contadores.get("total_s2", 0),
        "total_s3": contadores.get("total_s3", 0),
    }


def normalizar_filtros_diretos(filtros_diretos: FiltrosDiretos | None) -> FiltrosDiretos:
    if not filtros_diretos:
        return criar_filtros_diretos_vazios()
    return {
        "formato_v": int(filtros_diretos.get("formato_v", 4)),
        "oab_por_uf": filtros_diretos.get("oab_por_uf") or {},
        "processos": filtros_diretos.get("processos") or {},
        "total_s1": int(filtros_diretos.get("total_s1", 0)),
        "total_s2": int(filtros_diretos.get("total_s2", 0)),
        "total_s3": int(filtros_diretos.get("total_s3", 0)),
    }


def contar_filtros_diretos(filtros_diretos: FiltrosDiretos | None) -> tuple[int, int]:
    """Retorna `(qtd_chaves_oab, qtd_chaves_processo)` no índice direto."""
    fd = normalizar_filtros_diretos(filtros_diretos)
    qtd_oab = sum(len(mapa_nr) for mapa_nr in fd["oab_por_uf"].values())
    qtd_proc = len(fd["processos"])
    return qtd_oab, qtd_proc


def buscar_matches_diretos_json(
    item: dict[str, Any],
    oab_por_uf: IndiceOabDireto,
    processos: IndiceProcessoDireto,
) -> list[int]:
    """
    Executa as buscas diretas O(1) diretamente sobre os campos estruturados do JSON (sem Aho-Corasick):
      - `S1` e `S3`: `destinatarioadvogados[].advogado.{uf_oab, numero_oab}` (descartando zeros à esquerda e letras finais);
      - `S2`: `numero_processo` (com fallback em `numeroprocessocommascara`, comparando apenas dígitos).
    """
    ids_encontrados: set[int] = set()

    if oab_por_uf:
        for da in item.get("destinatarioadvogados") or []:
            adv_raw = da.get("advogado") or {}
            uf = (adv_raw.get("uf_oab") or "").strip().upper()
            oabs_uf = oab_por_uf.get(uf) if uf else None
            if oabs_uf is not None:
                nr = limpar_nr_oab(adv_raw.get("numero_oab"))
                if nr is not None:
                    ids_oab = oabs_uf.get(nr)
                    if ids_oab:
                        ids_encontrados.update(ids_oab)

    if processos:
        nr_proc_raw = item.get("numero_processo") or item.get("numeroprocessocommascara")
        digitos_proc = apenas_digitos(str(nr_proc_raw)) if nr_proc_raw else ""
        if digitos_proc:
            ids_proc = processos.get(digitos_proc)
            if ids_proc:
                ids_encontrados.update(ids_proc)

    return sorted(ids_encontrados) if ids_encontrados else []


def normalizar_padrao_exato_s4(valor_bruto: str | None) -> str:
    """
    Normaliza um filtro `S4` (busca exata):
      - Remove eventual par externo de aspas duplas (`"..."` ou `“...”`), comum quando
        frases exatas são cadastradas entre aspas (ex.: `"NU FINANCEIRA S.A."`);
      - NÃO interpreta `+`, `-`, `*` ou espaço como operadores booleanos;
      - Remove acentos, converte para maiúsculas e colapsa espaços.
    """
    if not valor_bruto:
        return ""
    texto = str(valor_bruto).replace("\u201c", '"').replace("\u201d", '"').strip()
    if len(texto) >= 2 and texto[0] == '"' and texto[-1] == '"' and '"' not in texto[1:-1]:
        texto = texto[1:-1].strip()
    return normalizar_texto(texto)


def _tokenizar_expressao_s5(expressao: str | None) -> list[tuple[str, str]]:
    """
    Tokeniza uma expressão `S5` (Google-like):
      - `"..."` (incluindo aspas tipográficas `“”`): agrupa frase com espaços e preserva `+`/`-` literais;
        suporta asteriscos adjacentes às aspas (`"frase"*`, `*"frase"`, `*"frase"*`);
      - `+`: operador `AND` (com ou sem espaços ao redor);
      - `-`: operador `NOT` quando no início, após espaço, após `+`/`-` ou imediatamente após `"`;
        hífen colado entre caracteres sem aspas (ex.: `INTIME-SE`, `0726304-55...`) permanece literal;
      - Espaço fora de aspas separa ramos `OR`.
    """
    if not expressao:
        return []
    texto = str(expressao).replace("\u201c", '"').replace("\u201d", '"').strip()
    if not texto:
        return []

    tokens: list[tuple[str, str]] = []
    i = 0
    n = len(texto)

    while i < n:
        ch = texto[i]
        if ch.isspace():
            i += 1
            continue
        if ch == '"':
            i += 1
            inicio = i
            while i < n and texto[i] != '"':
                i += 1
            conteudo = texto[inicio:i].strip()
            if i < n and texto[i] == '"':
                i += 1
            sufixo_wild = ""
            while i < n and texto[i] == "*":
                sufixo_wild = "*"
                i += 1
            if conteudo:
                tokens.append(("TERM", f"{conteudo}{sufixo_wild}"))
            continue
        if ch == "*" and i + 1 < n:
            j = i
            while j < n and texto[j] == "*":
                j += 1
            if j < n and texto[j] == '"':
                i = j + 1
                inicio = i
                while i < n and texto[i] != '"':
                    i += 1
                conteudo = texto[inicio:i].strip()
                if i < n and texto[i] == '"':
                    i += 1
                sufixo_wild = ""
                while i < n and texto[i] == "*":
                    sufixo_wild = "*"
                    i += 1
                if conteudo:
                    tokens.append(("TERM", f"*{conteudo}{sufixo_wild}"))
                continue
        if ch == "+":
            tokens.append(("PLUS", "+"))
            i += 1
            continue
        if ch == "-":
            tokens.append(("MINUS", "-"))
            i += 1
            continue

        inicio = i
        while i < n and not texto[i].isspace() and texto[i] not in ('+', '"'):
            if texto[i] == "-" and i + 1 < n and texto[i + 1] == '"':
                break
            i += 1
        termo = texto[inicio:i].strip()
        if termo:
            tokens.append(("TERM", termo))

    return tokens


def compilar_clausula_s5(termo_bruto: str | None) -> ClausulaTexto | None:
    """
    Normaliza um termo de `S5` e interpreta asteriscos `*` posicionais:
      - `termo`   -> `("LIT", "TERMO", FRONT_AMBAS)`
      - `termo*`  -> `("LIT", "TERMO", FRONT_ESQ)`   (começa com)
      - `*termo`  -> `("LIT", "TERMO", FRONT_DIR)`   (termina com)
      - `*termo*` -> `("LIT", "TERMO", FRONT_NENHUMA)` (contém)
      - `A * B`   -> `("WILD", (("A", mask_a), ("B", mask_b)))` (trecho intermediário no corpus)
    """
    norm = normalizar_texto(termo_bruto)
    if not norm:
        return None
    if "*" not in norm:
        return ("LIT", norm, FRONT_AMBAS)

    # Colapsa sequências como `**` ou `* *` preservando eventual espaço adjacente externo
    colapsado = _RE_WILD_COLAPSO.sub("*", norm).strip()
    if not colapsado or colapsado == "*":
        return None

    lead_wild = colapsado.startswith("*")
    trail_wild = colapsado.endswith("*")
    miolo = colapsado.strip("*").strip()
    if not miolo:
        return None

    if "*" not in miolo:
        mask = (0 if lead_wild else FRONT_ESQ) | (0 if trail_wild else FRONT_DIR)
        return ("LIT", miolo, mask)

    # Um ou mais `*` internos: preserva informação de espaço adjacente a cada `*`
    miolo_interno = colapsado.lstrip("*") if lead_wild else colapsado
    miolo_interno = miolo_interno.rstrip("*") if trail_wild else miolo_interno
    pedacos_raw = miolo_interno.split("*")

    partes: list[tuple[str, int]] = []
    ultimo_idx = len(pedacos_raw) - 1
    for idx, pedaco in enumerate(pedacos_raw):
        limpo = pedaco.strip()
        if not limpo:
            continue
        if idx == 0:
            exige_esq = not lead_wild
        else:
            exige_esq = pedaco.startswith(" ")
        if idx == ultimo_idx:
            exige_dir = not trail_wild
        else:
            exige_dir = pedaco.endswith(" ")
        mask_p = (FRONT_ESQ if exige_esq else 0) | (FRONT_DIR if exige_dir else 0)
        partes.append((limpo, mask_p))

    if not partes:
        return None
    if len(partes) == 1:
        return ("LIT", partes[0][0], partes[0][1])
    return ("WILD", tuple(partes))


def parsear_expressao_s5(
    expressao: str | None,
) -> tuple[list[list[ClausulaTexto]], list[ClausulaTexto]]:
    """
    Converte uma expressão `S5` em Forma Normal Disjuntiva + Exclusões Globais:
      `((ramo_1_c1 AND ramo_1_c2 ...) OR (ramo_2_c1 ...)) AND NOT (exc_1 OR exc_2 ...)`
    Regras de precedência:
      - `+` (`AND`) liga mais forte que espaço (`OR`);
      - `- termo` aplica globalmente (`NOT`) sobre toda a expressão.
    """
    tokens = _tokenizar_expressao_s5(expressao)
    if not tokens:
        return [], []

    ramos_or: list[list[ClausulaTexto]] = []
    exclusoes_not: list[ClausulaTexto] = []
    ramo_atual: list[ClausulaTexto] = []
    proximo_eh_and = False
    proximo_eh_not = False

    for tipo_tok, val_tok in tokens:
        if tipo_tok == "PLUS":
            proximo_eh_and = True
            proximo_eh_not = False
        elif tipo_tok == "MINUS":
            proximo_eh_not = True
            proximo_eh_and = False
        else:
            clausula = compilar_clausula_s5(val_tok)
            if clausula is None:
                proximo_eh_and = False
                proximo_eh_not = False
                continue

            if proximo_eh_not:
                if clausula not in exclusoes_not:
                    exclusoes_not.append(clausula)
                proximo_eh_not = False
            elif proximo_eh_and and ramo_atual:
                if clausula not in ramo_atual:
                    ramo_atual.append(clausula)
                proximo_eh_and = False
            else:
                if ramo_atual:
                    ramos_or.append(ramo_atual)
                ramo_atual = [clausula]
                proximo_eh_and = False

    if ramo_atual:
        ramos_or.append(ramo_atual)

    return ramos_or, exclusoes_not


def _pontuar_padrao_ancora(padrao: str, mascara_fronteira: int) -> tuple[int, int, int, int]:
    """
    Pontua um padrão candidato à âncora na Trie Aho-Corasick (maior = mais seletivo):
      1. Evita termos ultra-frequentes do DJEN (`INTIMACAO`, `DECISAO`, etc.) e <= 3 chars;
      2. Prioriza identificadores numéricos longos (`>= 8` dígitos);
      3. Prioriza maior especificidade de fronteira (`FRONT_AMBAS` > `ESQ`/`DIR` > `NENHUMA`);
      4. Prioriza expressões mais longas.
    """
    eh_generico = (padrao in _TERMOS_ULTRA_FREQUENTES_DJEN) or (len(padrao) <= 3)
    tem_id_numerico = len(apenas_digitos(padrao)) >= 8
    peso_fronteira = (1 if (mascara_fronteira & FRONT_ESQ) else 0) + (
        1 if (mascara_fronteira & FRONT_DIR) else 0
    )
    return (0 if eh_generico else 1, 1 if tem_id_numerico else 0, peso_fronteira, len(padrao))


def _extrair_melhor_ancora_de_clausula(
    clausula: ClausulaTexto,
) -> tuple[str, int, bool]:
    """
    Retorna `(padrao_ancora, mascara_fronteira, precisa_pos_verificacao_propria)` para uma
    cláusula `LIT` ou `WILD`. Cláusulas `WILD` usam sua sub-parte mais seletiva como âncora
    na Trie e mantêm a cláusula completa na pós-verificação.
    """
    if clausula[0] == "LIT":
        return clausula[1], clausula[2], False

    partes: tuple[tuple[str, int], ...] = clausula[1]
    melhor_p, melhor_m = partes[0]
    melhor_score = _pontuar_padrao_ancora(melhor_p, melhor_m)
    for texto_p, mask_p in partes[1:]:
        score = _pontuar_padrao_ancora(texto_p, mask_p)
        if score > melhor_score:
            melhor_score = score
            melhor_p, melhor_m = texto_p, mask_p
    return melhor_p, melhor_m, True


def _escolher_indice_ancora_s5(clausulas: list[ClausulaTexto]) -> int:
    melhor_idx = 0
    padrao_0, mask_0, eh_wild_0 = _extrair_melhor_ancora_de_clausula(clausulas[0])
    melhor_score = (0 if eh_wild_0 else 1, *_pontuar_padrao_ancora(padrao_0, mask_0))

    for idx in range(1, len(clausulas)):
        padrao_i, mask_i, eh_wild_i = _extrair_melhor_ancora_de_clausula(clausulas[idx])
        score_i = (0 if eh_wild_i else 1, *_pontuar_padrao_ancora(padrao_i, mask_i))
        if score_i > melhor_score:
            melhor_score = score_i
            melhor_idx = idx
    return melhor_idx


@lru_cache(maxsize=65536)
def _compilar_regex_wild(partes: tuple[tuple[str, int], ...]) -> re.Pattern[str]:
    pedacos_re: list[str] = []
    for texto_p, mask_p in partes:
        esq = r"(?<![^\W_])" if (mask_p & FRONT_ESQ) else ""
        dir_ = r"(?![^\W_])" if (mask_p & FRONT_DIR) else ""
        pedacos_re.append(f"{esq}{re.escape(texto_p)}{dir_}")
    return re.compile(".*?".join(pedacos_re))


def _padrao_presente_com_mascara(
    texto_normalizado: str,
    padrao_normalizado: str,
    mascara_fronteira: int = FRONT_AMBAS,
) -> bool:
    """Verifica em C (`in` / `str.find`) se `padrao_normalizado` ocorre respeitando `mascara_fronteira`."""
    tam = len(padrao_normalizado)
    if tam == 0 or not texto_normalizado:
        return False
    if mascara_fronteira == FRONT_NENHUMA:
        return padrao_normalizado in texto_normalizado

    n_texto = len(texto_normalizado)
    exige_esq = bool(mascara_fronteira & FRONT_ESQ)
    exige_dir = bool(mascara_fronteira & FRONT_DIR)
    pos = texto_normalizado.find(padrao_normalizado, 0)
    while pos != -1:
        esq_ok = (not exige_esq) or pos == 0 or not texto_normalizado[pos - 1].isalnum()
        if esq_ok:
            fim = pos + tam
            dir_ok = (not exige_dir) or fim == n_texto or not texto_normalizado[fim].isalnum()
            if dir_ok:
                return True
        pos = texto_normalizado.find(padrao_normalizado, pos + 1)
    return False


def _clausula_presente_no_texto(texto_normalizado: str, clausula: ClausulaTexto) -> bool:
    if clausula[0] == "LIT":
        return _padrao_presente_com_mascara(texto_normalizado, clausula[1], clausula[2])
    return _compilar_regex_wild(clausula[1]).search(texto_normalizado) is not None


def _ramo_s5_valido(
    texto_normalizado: str,
    extras_and: tuple[ClausulaTexto, ...],
    exclusoes_not: tuple[ClausulaTexto, ...],
) -> bool:
    for clausula_and in extras_and:
        if not _clausula_presente_no_texto(texto_normalizado, clausula_and):
            return False
    for clausula_not in exclusoes_not:
        if _clausula_presente_no_texto(texto_normalizado, clausula_not):
            return False
    return True


def construir_indice_filtros_aho_corasick(
    itens_filtro_texto: Iterable[dict[str, Any] | tuple[Any, ...]],
) -> tuple[AhoCorasickMatcher, MapaPosVerificacaoS5]:
    """
    Compila o autômato Aho-Corasick exclusivo para os filtros `S4` (busca exata) e
    `S5` (busca inteligente Google-like com `+`, `-`, `""`, `*` e espaço=`OR`):
      - `S4`: padrão literal normalizado com `FRONT_AMBAS`, chave direta `item_id > 0`
        (zero pós-verificação);
      - `S5` simples (1 ramo, 1 cláusula `LIT`, 0 exclusões): chave direta `item_id > 0`
        (zero pós-verificação);
      - `S5` composto (`+`, `-`, `*` no meio ou múltiplos ramos `OR`): cada ramo `OR`
        registra apenas sua cláusula âncora mais seletiva na Trie sob uma chave negativa
        `-seq` e grava em `mapa_pos_verificacao[-seq] = (item_id, extras_and, exclusoes_not)`.
    """
    matcher = AhoCorasickMatcher()
    mapa_pos_verificacao: MapaPosVerificacaoS5 = {}
    prox_chave_negativa = -1

    for reg in itens_filtro_texto:
        item_id, cd_tipo, valor_item = _extrair_tupla_filtro(reg)
        if not valor_item:
            continue

        if cd_tipo == TIPO_FILTRO_EXATO:
            padrao_exato = normalizar_padrao_exato_s4(valor_item)
            if padrao_exato:
                matcher.adicionar_padrao(padrao_exato, item_id, FRONT_AMBAS)
            continue

        if cd_tipo != TIPO_FILTRO_GOOGLE:
            continue

        ramos_or, exclusoes_not = parsear_expressao_s5(valor_item)
        if not ramos_or:
            continue

        exclusoes_tuple = tuple(exclusoes_not)
        for ramo in ramos_or:
            idx_ancora = _escolher_indice_ancora_s5(ramo)
            ancora = ramo[idx_ancora]
            padrao_ancora, mask_ancora, precisa_pos_propria = _extrair_melhor_ancora_de_clausula(ancora)

            extras_list: list[ClausulaTexto] = []
            if precisa_pos_propria:
                extras_list.append(ancora)
            for idx, clausula in enumerate(ramo):
                if idx != idx_ancora:
                    extras_list.append(clausula)

            if not extras_list and not exclusoes_tuple:
                # Ramo simples sem pós-verificação: hit direto em O(1)
                matcher.adicionar_padrao(padrao_ancora, item_id, mask_ancora)
            else:
                chave_ramo = prox_chave_negativa
                prox_chave_negativa -= 1
                matcher.adicionar_padrao(padrao_ancora, chave_ramo, mask_ancora)
                mapa_pos_verificacao[chave_ramo] = (
                    item_id,
                    tuple(extras_list),
                    exclusoes_tuple,
                )

    matcher.compilar(liberar_dicionario_fonte=True)
    return matcher, mapa_pos_verificacao


def compilar_todos_os_filtros(
    itens_filtro: Iterable[dict[str, Any] | tuple[Any, ...]],
) -> tuple[FiltrosDiretos, tuple[AhoCorasickMatcher, MapaPosVerificacaoS5]]:
    """
    Separa uma coleção unificada de filtros `S1`..`S5` em:
      1. `filtros_diretos`: mapas O(1) para `S1`/`S3` (OAB) e `S2` (`numero_processo`);
      2. `(matcher, mapa_pos_verificacao)`: autômato Aho-Corasick exclusivo para `S4` e `S5`.
    """
    oab_por_uf_mut: dict[str, dict[int, list[int]]] = {}
    processos_mut: dict[str, list[int]] = {}
    filtros_texto: list[tuple[int, str, str]] = []
    contadores = {"total_s1": 0, "total_s2": 0, "total_s3": 0, "invalidos": 0, "desconhecidos": 0}

    for reg in itens_filtro:
        item_id, cd_tipo, valor_item = _extrair_tupla_filtro(reg)
        if cd_tipo in TIPOS_FILTRO_OAB or cd_tipo == TIPO_FILTRO_PROCESSO:
            _registrar_filtro_direto_mutavel(
                oab_por_uf_mut, processos_mut, item_id, cd_tipo, valor_item, contadores
            )
        elif cd_tipo in TIPOS_FILTRO_TEXTO:
            filtros_texto.append((item_id, cd_tipo, valor_item))
        else:
            contadores["desconhecidos"] += 1

    if contadores["desconhecidos"] > 0 or contadores["invalidos"] > 0:
        print(
            f"  [Aviso Filtros] Ignorados durante compilação: "
            f"cd_tipo desconhecido={contadores['desconhecidos']}, valor inválido={contadores['invalidos']}."
        )

    filtros_diretos = _finalizar_filtros_diretos(oab_por_uf_mut, processos_mut, contadores)
    particao_aho = construir_indice_filtros_aho_corasick(filtros_texto)
    return filtros_diretos, particao_aho


def montar_corpus_normalizado_do_expediente(
    item: dict[str, Any],
    texto_limpo: str | None = None,
) -> str:
    """
    Monta o corpus normalizado pesquisado exclusivamente pelos filtros `S4` e `S5`:
      `texto` + `siglaTribunal` + `tipoComunicacao` + `nomeOrgao` +
      `numero_processo` + `numeroprocessocommascara` +
      `destinatarios[].nome` + `destinatarioadvogados[].advogado.{nome, UF+numero_limpo}`.
    """
    texto_base = texto_limpo if texto_limpo is not None else limpar_html_texto(item.get("texto"))
    pedacos = [
        texto_base,
        str(item.get("siglaTribunal") or ""),
        str(item.get("tipoComunicacao") or ""),
        str(item.get("nomeOrgao") or ""),
        str(item.get("numero_processo") or ""),
        str(item.get("numeroprocessocommascara") or ""),
    ]
    for d in item.get("destinatarios") or []:
        nome_parte = str(d.get("nome") or "")
        if nome_parte:
            pedacos.append(nome_parte)

    for da in item.get("destinatarioadvogados") or []:
        adv = da.get("advogado") or {}
        nome_adv = str(adv.get("nome") or "")
        if nome_adv:
            pedacos.append(nome_adv)
        uf_oab = str(adv.get("uf_oab") or "").strip().upper()
        nr_oab_limpo = limpar_nr_oab(adv.get("numero_oab"))
        if uf_oab and nr_oab_limpo is not None:
            pedacos.append(f"{uf_oab}{nr_oab_limpo}")

    return normalizar_texto(" | ".join(p for p in pedacos if p))


def avaliar_filtros_no_expediente(
    chaves_encontradas: set[int],
    texto_normalizado: str | None = None,
    mapa_pos_verificacao: MapaPosVerificacaoS5 | None = None,
) -> list[int]:
    """
    Avalia em O(matches) apenas os filtros `S4`/`S5` cujas âncoras dispararam na Trie:
      - `chave > 0` (`S4` e `S5` simples): match imediato (`item_id = chave`);
      - `chave < 0` (`S5` composto): executa pós-verificação (`extras_and` + `exclusoes_not`)
        com short-circuit caso outro ramo `OR` do mesmo `item_id` já tenha dado match.
    """
    if not chaves_encontradas:
        return []

    pos_map = mapa_pos_verificacao or {}
    ids_matched: set[int] = set()

    # 1º passo: coleta todos os hits diretos (chave > 0) antes de avaliar pós-verificação
    chaves_pos: list[int] = []
    for chave in chaves_encontradas:
        if chave > 0:
            ids_matched.add(chave)
        else:
            chaves_pos.append(chave)

    if chaves_pos and texto_normalizado is not None:
        for chave in chaves_pos:
            entrada = pos_map.get(chave)
            if entrada is None:
                continue
            item_id, extras_and, exclusoes_not = entrada
            if item_id in ids_matched:
                continue
            if _ramo_s5_valido(texto_normalizado, extras_and, exclusoes_not):
                ids_matched.add(item_id)

    return sorted(ids_matched)


# =============================================================================
# 4. Cache Pré-Compilado no GCS (Index Builder + Manifest — Formato v4 S1..S5)
# =============================================================================

def _prefixo_cache_gcs(data_ref: str) -> str:
    return f"_cache/{data_ref.strip('/')}"


def publicar_manifest_gcs(
    bucket_name: str,
    data_ref: str,
    manifest: dict[str, Any],
) -> None:
    from google.cloud import storage

    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    manifest_blob_path = f"{_prefixo_cache_gcs(data_ref)}/manifest.json"
    client = storage.Client()
    bucket = client.bucket(bucket_limpo)
    bucket.blob(manifest_blob_path).upload_from_string(
        json.dumps(manifest, indent=2, ensure_ascii=False),
        content_type="application/json",
    )


def construir_e_publicar_cache_indices_gcs(
    conn_dsn: str,
    bucket_name: str,
    data_ref: str,
    max_filtros_por_particao: int = 250000,
    metadata_extra: dict[str, Any] | None = None,
    stream_chunk_size: int = 50000,
) -> dict[str, Any]:
    """
    Compila em 1 única varredura em streaming (zero leitura em `public.advogado`):
      1. `filtros_diretos.bin`: mapas O(1) para `S1`/`S3` (OAB) e `S2` (`numero_processo`);
      2. `aho_part_<p>.bin`: autômato Aho-Corasick em C + `mapa_pos_verificacao` esparso
         exclusivamente para `S4` e `S5` (compilado e liberado 1 partição por vez);
      3. `manifest.json` em `gs://<bucket>/_cache/<data_ref>/`.
    """
    from google.cloud import storage
    import psycopg

    t0 = time.perf_counter()
    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    prefixo_base = _prefixo_cache_gcs(data_ref)

    client = storage.Client()
    bucket = client.bucket(bucket_limpo)

    tam_part = max(1, max_filtros_por_particao)
    fetch_size = max(1000, min(stream_chunk_size, tam_part))

    oab_por_uf_mut: dict[str, dict[int, list[int]]] = {}
    processos_mut: dict[str, list[int]] = {}
    contadores_diretos = {
        "total_s1": 0,
        "total_s2": 0,
        "total_s3": 0,
        "invalidos": 0,
        "desconhecidos": 0,
    }
    total_s4 = 0
    total_s5 = 0
    total_filtros_ativos = 0
    particoes_blobs: list[str] = []

    def _publicar_particao(p_idx: int, fatia_tuplas: list[tuple[int, str, str]]) -> str:
        matcher, mapa_pos = construir_indice_filtros_aho_corasick(fatia_tuplas)
        pacote_particao = {
            "formato_cache_v": 4,
            "partition_index": p_idx,
            "qtd_filtros": len(fatia_tuplas),
            "matcher": matcher,
            "mapa_pos_verificacao": mapa_pos,
        }
        part_blob_path = f"{prefixo_base}/aho_part_{p_idx}.bin"
        bucket.blob(part_blob_path).upload_from_string(
            pickle.dumps(pacote_particao, protocol=pickle.HIGHEST_PROTOCOL),
            content_type="application/octet-stream",
        )
        del matcher
        del mapa_pos
        del pacote_particao
        gc.collect()
        return part_blob_path

    buffer_particao: list[tuple[int, str, str]] = []
    p_idx = 0

    with psycopg.connect(conn_dsn) as conn:
        with conn.cursor(name="cur_filtros_s1_s5_stream") as cur_flt:
            cur_flt.itersize = fetch_size
            cur_flt.execute(
                """
                SELECT
                    afi.id,
                    UPPER(TRIM(af.cd_tipo)),
                    afi.ds_valor_item
                FROM public.advogado_filtro_item AS afi
                INNER JOIN public.advogado_filtro AS af
                    ON af.id = afi.id_advogado_filtro
                WHERE af.ts_inicio_vigencia <= now()
                  AND (af.ts_fim_vigencia IS NULL OR af.ts_fim_vigencia >= now())
                  AND afi.ts_inicio_vigencia <= now()
                  AND (afi.ts_fim_vigencia IS NULL OR afi.ts_fim_vigencia >= now())
                ORDER BY afi.id;
                """
            )
            while True:
                lote = cur_flt.fetchmany(fetch_size)
                if not lote:
                    break
                for item_id_raw, cd_tipo_raw, valor_raw in lote:
                    item_id = int(item_id_raw)
                    cd_tipo = str(cd_tipo_raw or "").strip().upper()
                    valor_item = str(valor_raw or "")

                    if cd_tipo in TIPOS_FILTRO_OAB or cd_tipo == TIPO_FILTRO_PROCESSO:
                        if _registrar_filtro_direto_mutavel(
                            oab_por_uf_mut,
                            processos_mut,
                            item_id,
                            cd_tipo,
                            valor_item,
                            contadores_diretos,
                        ):
                            total_filtros_ativos += 1
                    elif cd_tipo in TIPOS_FILTRO_TEXTO:
                        buffer_particao.append((item_id, cd_tipo, valor_item))
                        total_filtros_ativos += 1
                        if cd_tipo == TIPO_FILTRO_EXATO:
                            total_s4 += 1
                        else:
                            total_s5 += 1
                        if len(buffer_particao) >= tam_part:
                            particoes_blobs.append(_publicar_particao(p_idx, buffer_particao))
                            buffer_particao.clear()
                            p_idx += 1
                    else:
                        contadores_diretos["desconhecidos"] += 1

        if buffer_particao:
            particoes_blobs.append(_publicar_particao(p_idx, buffer_particao))
            buffer_particao.clear()

        conn.commit()

    if contadores_diretos["desconhecidos"] > 0 or contadores_diretos["invalidos"] > 0:
        print(
            f"  [Index Builder - Aviso] Ignorados: cd_tipo desconhecido="
            f"{contadores_diretos['desconhecidos']}, valor inválido={contadores_diretos['invalidos']}."
        )

    filtros_diretos = _finalizar_filtros_diretos(oab_por_uf_mut, processos_mut, contadores_diretos)
    del oab_por_uf_mut
    del processos_mut
    gc.collect()

    qtd_chaves_oab, qtd_chaves_proc = contar_filtros_diretos(filtros_diretos)
    diretos_blob_path = f"{prefixo_base}/filtros_diretos.bin"
    bucket.blob(diretos_blob_path).upload_from_string(
        pickle.dumps(filtros_diretos, protocol=pickle.HIGHEST_PROTOCOL),
        content_type="application/octet-stream",
    )
    del filtros_diretos
    gc.collect()

    manifest: dict[str, Any] = {
        "bucket": bucket_limpo,
        "data_ref": data_ref,
        "skip_run": False,
        "cache_gcs_prefix": f"gs://{bucket_limpo}/{prefixo_base}",
        "formato_cache_v": 4,
        "total_filtros_ativos": total_filtros_ativos,
        "total_filtros_s1": contadores_diretos["total_s1"],
        "total_filtros_s2": contadores_diretos["total_s2"],
        "total_filtros_s3": contadores_diretos["total_s3"],
        "total_filtros_s4": total_s4,
        "total_filtros_s5": total_s5,
        "total_chaves_oab_diretas": qtd_chaves_oab,
        "total_chaves_processo_diretas": qtd_chaves_proc,
        "max_filtros_por_particao": tam_part,
        "num_particoes_aho": len(particoes_blobs),
        "filtros_diretos_blob": diretos_blob_path,
        "particoes_aho_blobs": particoes_blobs,
        "tempo_build_s": round(time.perf_counter() - t0, 3),
    }
    if metadata_extra:
        manifest.update(metadata_extra)

    publicar_manifest_gcs(bucket_limpo, data_ref, manifest)
    print(f"[Index Builder] Cache de índices publicado com sucesso: {json.dumps(manifest, ensure_ascii=False)}")
    return manifest


def carregar_manifest_do_cache_gcs(cache_gcs_prefix: str) -> dict[str, Any]:
    from google.cloud import storage

    sem_esquema = cache_gcs_prefix.strip().removeprefix("gs://").rstrip("/")
    bucket_name, prefixo = sem_esquema.split("/", 1)

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    manifest_bytes = bucket.blob(f"{prefixo}/manifest.json").download_as_bytes()
    return json.loads(manifest_bytes.decode("utf-8"))


def carregar_manifest_e_filtros_diretos_do_cache_gcs(
    cache_gcs_prefix: str,
) -> tuple[dict[str, Any], FiltrosDiretos]:
    """Baixa `manifest.json` e `filtros_diretos.bin` (`S1`/`S2`/`S3`) direto do GCS sem consultar o Postgres."""
    from google.cloud import storage

    sem_esquema = cache_gcs_prefix.strip().removeprefix("gs://").rstrip("/")
    bucket_name, prefixo = sem_esquema.split("/", 1)

    client = storage.Client()
    bucket = client.bucket(bucket_name)

    manifest_bytes = bucket.blob(f"{prefixo}/manifest.json").download_as_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8"))

    if manifest.get("skip_run") or not manifest.get("filtros_diretos_blob"):
        return manifest, criar_filtros_diretos_vazios()

    diretos_bytes = bucket.blob(manifest["filtros_diretos_blob"]).download_as_bytes()
    filtros_diretos = normalizar_filtros_diretos(pickle.loads(diretos_bytes))
    return manifest, filtros_diretos


def carregar_particao_aho_do_cache_gcs(
    bucket_name: str,
    part_blob_path: str,
) -> tuple[AhoCorasickMatcher, MapaPosVerificacaoS5]:
    """Baixa uma partição pré-compilada `aho_part_<p>.bin` (`S4` e `S5`) do GCS."""
    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    pacote = pickle.loads(bucket.blob(part_blob_path).download_as_bytes())
    mapa_pos = pacote.get("mapa_pos_verificacao") or {}
    return pacote["matcher"], mapa_pos


# =============================================================================
# 5. Pipeline de Filtragem em 2 Estágios (Com Rastreio por Arquivo JSON)
# =============================================================================

def extrair_itens_do_payload_djen(payload: dict[str, Any] | list[Any]) -> list[dict[str, Any]]:
    if isinstance(payload, dict):
        items = payload.get("items", [])
        return items if isinstance(items, list) else []
    if isinstance(payload, list):
        return payload
    return []


def _extrair_metadados_payload(payload: dict[str, Any] | list[Any]) -> tuple[str | None, int, str]:
    if not isinstance(payload, dict):
        return None, 0, ""
    blob_path = payload.get("_blob_path")
    gcs_generation = int(payload.get("_gcs_generation") or 0)
    tribunal_pasta = str(payload.get("_tribunal_pasta") or "").strip().upper()
    return blob_path, gcs_generation, tribunal_pasta


def _extrair_advogados_do_expediente(item: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Extrai TODOS os advogados listados em `destinatarioadvogados` do JSON do expediente,
    sem `id_advogado`, garantindo `nm_advogado` não-nulo e deduplicado por `nm_advogado`
    (alinhado à `uk_advogado_expediente (id_expediente, nm_advogado, dt_disponibilizacao)`).
    """
    advogados_dedup: dict[str, dict[str, Any]] = {}
    for da in item.get("destinatarioadvogados") or []:
        adv_raw = da.get("advogado") or {}
        uf = (adv_raw.get("uf_oab") or "").strip().upper()[:2] or None
        nr = limpar_nr_oab(adv_raw.get("numero_oab"))
        nm_adv = limpar_html_texto(adv_raw.get("nome"))[:100]
        if not nm_adv:
            if uf and nr is not None:
                nm_adv = f"OAB/{uf} {nr}"[:100]
            else:
                continue
        existente = advogados_dedup.get(nm_adv)
        if existente is None or (existente["nr_oab"] is None and nr is not None):
            advogados_dedup[nm_adv] = {
                "nm_advogado": nm_adv,
                "nr_oab": nr,
                "uf_oab": uf,
            }
    return list(advogados_dedup.values())


def _montar_registro_expediente(
    item: dict[str, Any],
    tribunal_fallback_pasta: str,
    dt_disponibilizacao_iso: str,
    texto_sem_html: str,
    ids_filtro_item_matched: list[int],
) -> dict[str, Any]:
    sigla = normalizar_sigla_orgao(item.get("siglaTribunal") or tribunal_fallback_pasta)
    meio_completo = (
        (item.get("meiocompleto") or "").strip()
        or "Diário de Justiça Eletrônico Nacional"
    )[:100]
    cod_classe_str = str(item.get("codigoClasse") or "").strip()

    # Deduplicação por `nm_parte` (alinhada à nova `uk_parte_expediente (id_expediente, nm_parte)`)
    partes_dedup: dict[str, dict[str, str]] = {}
    for d in item.get("destinatarios") or []:
        nm_parte = limpar_html_texto(d.get("nome"))[:300]
        cd_polo = (d.get("polo") or "").strip().upper()[:1]
        if nm_parte and cd_polo and nm_parte not in partes_dedup:
            partes_dedup[nm_parte] = {
                "nm_parte": nm_parte,
                "cd_polo": cd_polo,
            }

    cd_exp = int(item["id"])
    # String vazia "" quando `nr_processo` vier ausente (protege `uk_expediente` padrão sem NULL)
    nr_processo = (
        (item.get("numeroprocessocommascara") or "").strip()
        or (item.get("numero_processo") or "").strip()
    )[:26]

    return {
        "id_orgao": sigla,
        "dt_disponibilizacao_diario": dt_disponibilizacao_iso,
        "dt_publicacao_diario": dt_disponibilizacao_iso,
        "ds_meio_comunicacao": meio_completo,
        "cd_expediente": cd_exp,
        "ds_tipo_comunicacao": ((item.get("tipoComunicacao") or "").strip() or "Intimação")[:50],
        "nm_unidade": ((item.get("nomeOrgao") or "").strip() or "Não informado")[:200],
        "nr_processo": nr_processo,
        "cd_classe": int(cod_classe_str) if cod_classe_str.isdigit() else None,
        "ds_classe": (item.get("nomeClasse") or "").strip()[:150] or None,
        "ds_link_expediente": (item.get("link") or "").strip()[:500] or None,
        "ds_conteudo_texto": texto_sem_html,
        "partes": list(partes_dedup.values()),
        "advogados": _extrair_advogados_do_expediente(item),
        "ids_advogado_filtro_item": sorted(set(ids_filtro_item_matched)),
    }


def _deduplicar_e_mesclar_registro_expediente(
    atual: dict[str, Any],
    novo: dict[str, Any],
) -> dict[str, Any]:
    """
    Mescla partes, advogados e filtros caso o mesmo `(id_orgao, nr_processo, cd_expediente)`
    apareça mais de uma vez no mesmo shard.
    """
    partes_map = {p["nm_parte"]: p for p in atual["partes"]}
    for p in novo["partes"]:
        if p["nm_parte"] not in partes_map:
            partes_map[p["nm_parte"]] = p
    atual["partes"] = list(partes_map.values())

    advs_map = {a["nm_advogado"]: a for a in atual["advogados"]}
    for a in novo["advogados"]:
        existente = advs_map.get(a["nm_advogado"])
        if existente is None or (existente["nr_oab"] is None and a["nr_oab"] is not None):
            advs_map[a["nm_advogado"]] = a
    atual["advogados"] = list(advs_map.values())

    atual["ids_advogado_filtro_item"] = sorted(
        set(atual["ids_advogado_filtro_item"]) | set(novo["ids_advogado_filtro_item"])
    )
    return atual


def filtrar_itens_em_memoria(
    iterador_payloads: Iterable[dict[str, Any] | list[Any]],
    filtros_diretos: FiltrosDiretos | None = None,
    itens_filtro_ativos: Iterable[dict[str, Any] | tuple[Any, ...]] | None = None,
    particao_aho_precompilada: tuple[AhoCorasickMatcher, MapaPosVerificacaoS5] | None = None,
    dt_disponibilizacao_iso: str | None = None,
) -> tuple[list[dict[str, Any]], int, list[dict[str, Any]]]:
    """
    Executa a filtragem unificada `S1`..`S5` em memória RAM em passada única (para K<=1 partição Aho)
    e retorna `(registros_filtrados, total_itens_lidos, stats_por_arquivo)`:
      - `S1`/`S3`: busca O(1) em `destinatarioadvogados[].advogado.{uf_oab, numero_oab}`;
      - `S2`: busca O(1) em `numero_processo` (apenas dígitos);
      - `S4`/`S5`: busca em passada única Aho-Corasick (+ pós-verificação S5) no corpus normalizado.
    """
    if particao_aho_precompilada is not None:
        fd = normalizar_filtros_diretos(filtros_diretos)
        matcher_aho, mapa_pos_verificacao = particao_aho_precompilada
    elif itens_filtro_ativos is not None:
        fd_comp, (matcher_aho, mapa_pos_verificacao) = compilar_todos_os_filtros(itens_filtro_ativos)
        if filtros_diretos is not None:
            fd = normalizar_filtros_diretos(filtros_diretos)
        else:
            fd = fd_comp
    else:
        fd = normalizar_filtros_diretos(filtros_diretos)
        matcher_aho = AhoCorasickMatcher()
        mapa_pos_verificacao = {}

    oab_por_uf: IndiceOabDireto = fd["oab_por_uf"]
    processos: IndiceProcessoDireto = fd["processos"]
    tem_filtros_diretos = bool(oab_por_uf or processos)
    tem_filtros_aho = matcher_aho._num_padroes > 0

    dt_iso_efetiva = dt_disponibilizacao_iso or normalizar_data_ref_yyyymmdd(None)[1].isoformat()
    resultados_por_chave: dict[tuple[str, str, int], dict[str, Any]] = {}
    stats_por_blob: dict[str, dict[str, Any]] = {}
    total_itens_lidos = 0

    for payload in iterador_payloads:
        blob_path, gcs_generation, tribunal_pasta = _extrair_metadados_payload(payload)
        stat_arq: dict[str, Any] | None = None
        if blob_path:
            stat_arq = stats_por_blob.setdefault(
                blob_path,
                {
                    "blob_path": blob_path,
                    "gcs_generation": gcs_generation,
                    "tribunal": tribunal_pasta or "OUTROS",
                    "qtd_lidos": 0,
                    "qtd_selecionados": 0,
                },
            )

        for item in extrair_itens_do_payload_djen(payload):
            total_itens_lidos += 1
            if stat_arq is not None:
                stat_arq["qtd_lidos"] += 1

            if not tem_filtros_diretos and not tem_filtros_aho:
                continue

            if not item.get("ativo", True):
                continue

            # Busca direta O(1) no JSON: S1/S3 (OAB) e S2 (numero_processo)
            ids_diretos = (
                buscar_matches_diretos_json(item, oab_por_uf, processos)
                if tem_filtros_diretos
                else []
            )

            # Busca em texto via Aho-Corasick: S4 (exata) e S5 (Google-like)
            texto_sem_html: str | None = None
            ids_aho: list[int] = []
            if tem_filtros_aho:
                texto_sem_html = limpar_html_texto(item.get("texto"))
                corpus_norm = montar_corpus_normalizado_do_expediente(item, texto_limpo=texto_sem_html)
                chaves_encontradas = matcher_aho.buscar_chaves_no_texto(corpus_norm)
                if chaves_encontradas:
                    ids_aho = avaliar_filtros_no_expediente(
                        chaves_encontradas,
                        texto_normalizado=corpus_norm,
                        mapa_pos_verificacao=mapa_pos_verificacao,
                    )

            if not ids_diretos and not ids_aho:
                continue

            if stat_arq is not None:
                stat_arq["qtd_selecionados"] += 1

            if texto_sem_html is None:
                texto_sem_html = limpar_html_texto(item.get("texto"))

            ids_combinados = (
                ids_diretos
                if not ids_aho
                else (ids_aho if not ids_diretos else sorted(set(ids_diretos) | set(ids_aho)))
            )
            novo_reg = _montar_registro_expediente(
                item=item,
                tribunal_fallback_pasta=tribunal_pasta,
                dt_disponibilizacao_iso=dt_iso_efetiva,
                texto_sem_html=texto_sem_html,
                ids_filtro_item_matched=ids_combinados,
            )
            chave_exp = (novo_reg["id_orgao"], novo_reg["nr_processo"], novo_reg["cd_expediente"])
            if chave_exp in resultados_por_chave:
                _deduplicar_e_mesclar_registro_expediente(resultados_por_chave[chave_exp], novo_reg)
            else:
                resultados_por_chave[chave_exp] = novo_reg

    registros_ordenados = sorted(
        resultados_por_chave.values(),
        key=lambda r: (
            r["id_orgao"] or "",
            r["dt_disponibilizacao_diario"] or "",
            r["nr_processo"] or "",
            r["cd_expediente"],
        ),
    )
    return registros_ordenados, total_itens_lidos, list(stats_por_blob.values())


def filtrar_itens_com_multiplas_particoes_gcs(
    iterador_payloads: Iterable[dict[str, Any] | list[Any]],
    filtros_diretos: FiltrosDiretos,
    bucket_name: str,
    particoes_aho_blobs: list[str],
    dt_disponibilizacao_iso: str | None = None,
) -> tuple[list[dict[str, Any]], int, list[dict[str, Any]]]:
    """
    Streaming de múltiplas partições Aho-Corasick (`S4`/`S5`) do GCS mantendo no máximo
    1 partição em RAM por vez, combinado com buscas diretas O(1) (`S1`/`S2`/`S3`).
    """
    fd = normalizar_filtros_diretos(filtros_diretos)
    oab_por_uf: IndiceOabDireto = fd["oab_por_uf"]
    processos: IndiceProcessoDireto = fd["processos"]
    tem_filtros_diretos = bool(oab_por_uf or processos)

    dt_iso_efetiva = dt_disponibilizacao_iso or normalizar_data_ref_yyyymmdd(None)[1].isoformat()
    itens_preparados: list[
        tuple[dict[str, Any], str, str | None, str, str, list[int]]
    ] = []
    stats_por_blob: dict[str, dict[str, Any]] = {}
    total_itens_lidos = 0

    for payload in iterador_payloads:
        blob_path, gcs_generation, tribunal_pasta = _extrair_metadados_payload(payload)
        stat_arq: dict[str, Any] | None = None
        if blob_path:
            stat_arq = stats_por_blob.setdefault(
                blob_path,
                {
                    "blob_path": blob_path,
                    "gcs_generation": gcs_generation,
                    "tribunal": tribunal_pasta or "OUTROS",
                    "qtd_lidos": 0,
                    "qtd_selecionados": 0,
                },
            )

        for item in extrair_itens_do_payload_djen(payload):
            total_itens_lidos += 1
            if stat_arq is not None:
                stat_arq["qtd_lidos"] += 1
            if not item.get("ativo", True):
                continue

            ids_acumulados = (
                buscar_matches_diretos_json(item, oab_por_uf, processos)
                if tem_filtros_diretos
                else []
            )
            texto_sem_html = limpar_html_texto(item.get("texto"))
            corpus_norm = montar_corpus_normalizado_do_expediente(item, texto_limpo=texto_sem_html)
            itens_preparados.append(
                (item, tribunal_pasta, blob_path, texto_sem_html, corpus_norm, ids_acumulados)
            )

    for p_idx, part_blob in enumerate(particoes_aho_blobs):
        print(f"  -> [Aho-Corasick Partição {p_idx + 1}/{len(particoes_aho_blobs)}] Carregando {part_blob}...")
        matcher_p, mapa_pos_p = carregar_particao_aho_do_cache_gcs(bucket_name, part_blob)
        for item_prep in itens_preparados:
            corpus_norm = item_prep[4]
            ids_acumulados = item_prep[5]
            chaves = matcher_p.buscar_chaves_no_texto(corpus_norm)
            if chaves:
                ids_acumulados.extend(
                    avaliar_filtros_no_expediente(
                        chaves,
                        texto_normalizado=corpus_norm,
                        mapa_pos_verificacao=mapa_pos_p,
                    )
                )
        del matcher_p
        del mapa_pos_p
        gc.collect()

    resultados_por_chave: dict[tuple[str, str, int], dict[str, Any]] = {}
    for item, trib_pasta, blob_path, texto_sem_html, _corpus, ids_filtro in itens_preparados:
        if not ids_filtro:
            continue
        if blob_path and blob_path in stats_por_blob:
            stats_por_blob[blob_path]["qtd_selecionados"] += 1
        novo_reg = _montar_registro_expediente(
            item=item,
            tribunal_fallback_pasta=trib_pasta,
            dt_disponibilizacao_iso=dt_iso_efetiva,
            texto_sem_html=texto_sem_html,
            ids_filtro_item_matched=ids_filtro,
        )
        chave_exp = (novo_reg["id_orgao"], novo_reg["nr_processo"], novo_reg["cd_expediente"])
        if chave_exp in resultados_por_chave:
            _deduplicar_e_mesclar_registro_expediente(resultados_por_chave[chave_exp], novo_reg)
        else:
            resultados_por_chave[chave_exp] = novo_reg

    registros_ordenados = sorted(
        resultados_por_chave.values(),
        key=lambda r: (
            r["id_orgao"] or "",
            r["dt_disponibilizacao_diario"] or "",
            r["nr_processo"] or "",
            r["cd_expediente"],
        ),
    )
    return registros_ordenados, total_itens_lidos, list(stats_por_blob.values())


# =============================================================================
# 6. Fetch da Estrutura `gs://<bucket>/yyyymmdd/tribunal/<arquivos.json>`
# =============================================================================

def construir_gcs_uri_estruturada(
    bucket_name: str = "diarios-dev",
    data_ref: str | None = None,
    tribunal: str | None = None,
) -> str:
    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    data_limpa, _, _ = normalizar_data_ref_yyyymmdd(data_ref)
    tribunal_limpo = normalizar_tribunal(tribunal)

    if tribunal_limpo:
        return f"gs://{bucket_limpo}/{data_limpa}/{tribunal_limpo}/*.json"
    return f"gs://{bucket_limpo}/{data_limpa}/*/*.json"


def extrair_metadados_caminho_blob(blob_name: str) -> tuple[str | None, str | None]:
    partes = [p for p in blob_name.strip("/").split("/") if p]
    if len(partes) >= 3:
        return partes[0], partes[1].upper()
    return None, None


def selecionar_fatia_do_shard(
    lista_arquivos_ordenada: list[Any],
    task_index: int,
    task_count: int,
) -> list[Any]:
    if task_count <= 1:
        return lista_arquivos_ordenada
    return [
        arq
        for idx, arq in enumerate(lista_arquivos_ordenada)
        if idx % task_count == task_index
    ]


def listar_blobs_gcs(gcs_uri: str) -> tuple[str, list[Any]]:
    from google.cloud import storage

    if not gcs_uri.startswith("gs://"):
        raise ValueError(f"URI GCS inválida (deve começar com gs://): {gcs_uri}")

    sem_esquema = gcs_uri[len("gs://") :]
    partes = sem_esquema.split("/", 1)
    bucket_name = partes[0]
    caminho = partes[1] if len(partes) > 1 else ""

    if "*" in caminho or "?" in caminho:
        prefixo = caminho.split("*")[0].split("?")[0]
        padrao_glob = caminho
    else:
        prefixo = caminho.rstrip("/") + "/" if caminho and not caminho.endswith(".json") else caminho
        padrao_glob = f"{caminho.rstrip('/')}/*.json" if not caminho.endswith(".json") else caminho

    client = storage.Client()
    todos_blobs = []
    for blob in client.list_blobs(bucket_name, prefix=prefixo):
        if blob.name.endswith("/") or not blob.name.lower().endswith(".json"):
            continue
        if "*" in caminho or "?" in caminho:
            if not fnmatch.fnmatch(blob.name, padrao_glob):
                continue
        todos_blobs.append(blob)

    todos_blobs.sort(key=lambda b: b.name)
    return bucket_name, todos_blobs


def filtrar_blobs_pendentes(
    blobs: list[Any],
    controle_por_blob: dict[str, dict[str, Any]] | None,
) -> tuple[list[Any], int]:
    """
    Aplica idempotência por arquivo: ignora blobs cujo (blob_path, gcs_generation)
    já foi registrado como `CARREGADO_STAGING` ou `PUBLICADO`.
    """
    if not controle_por_blob:
        return blobs, 0

    pendentes: list[Any] = []
    ignorados = 0
    for blob in blobs:
        reg = controle_por_blob.get(blob.name)
        gen_atual = int(getattr(blob, "generation", 0) or 0)
        if (
            reg is not None
            and reg.get("status") in ("CARREGADO_STAGING", "PUBLICADO")
            and int(reg.get("gcs_generation") or 0) == gen_atual
        ):
            ignorados += 1
        else:
            pendentes.append(blob)
    return pendentes, ignorados


def ler_payloads_json_do_gcs_paralelo(
    gcs_uri: str,
    task_index: int = 0,
    task_count: int = 1,
    max_download_threads: int = 8,
    controle_por_blob: dict[str, dict[str, Any]] | None = None,
) -> Iterable[dict[str, Any]]:
    bucket_name, todos_blobs = listar_blobs_gcs(gcs_uri)
    meus_blobs = selecionar_fatia_do_shard(todos_blobs, task_index, task_count)
    blobs_pendentes, ignorados = filtrar_blobs_pendentes(meus_blobs, controle_por_blob)

    tribunais_no_shard = sorted(
        {
            extrair_metadados_caminho_blob(b.name)[1] or "DESCONHECIDO"
            for b in blobs_pendentes
        }
    )
    print(
        f"  -> [Shard {task_index + 1}/{task_count}] Fatia={len(meus_blobs)} de {len(todos_blobs)} arquivo(s) "
        f"em gs://{bucket_name}/ | Pulados (idempotência)={ignorados} | Pendentes={len(blobs_pendentes)} "
        f"(Tribunais pendentes: {', '.join(tribunais_no_shard) if tribunais_no_shard else 'nenhum'})"
    )
    if not blobs_pendentes:
        return

    def _baixar_e_parsear(blob: Any) -> dict[str, Any]:
        conteudo = blob.download_as_bytes()
        dados = json.loads(conteudo.decode("utf-8"))
        _data_pasta, tribunal_pasta = extrair_metadados_caminho_blob(blob.name)
        envelope: dict[str, Any] = dados if isinstance(dados, dict) else {"items": dados}
        envelope["_blob_path"] = blob.name
        envelope["_gcs_generation"] = int(getattr(blob, "generation", 0) or 0)
        if tribunal_pasta:
            envelope["_tribunal_pasta"] = tribunal_pasta
        return envelope

    with ThreadPoolExecutor(max_workers=max(1, max_download_threads)) as pool:
        for payload in pool.map(_baixar_e_parsear, blobs_pendentes):
            yield payload


def ler_payloads_json_locais(
    caminho: Path,
    task_index: int = 0,
    task_count: int = 1,
    controle_por_blob: dict[str, dict[str, Any]] | None = None,
) -> Iterable[dict[str, Any]]:
    todos_arquivos = [caminho] if caminho.is_file() else sorted(caminho.rglob("*.json"))
    meus_arquivos = selecionar_fatia_do_shard(todos_arquivos, task_index, task_count)

    for arq in meus_arquivos:
        blob_path = str(arq.relative_to(caminho.parent) if caminho.is_file() else arq.relative_to(caminho))
        gen_local = int(arq.stat().st_mtime_ns)
        if controle_por_blob:
            reg = controle_por_blob.get(blob_path)
            if (
                reg is not None
                and reg.get("status") in ("CARREGADO_STAGING", "PUBLICADO")
                and int(reg.get("gcs_generation") or 0) == gen_local
            ):
                continue

        with arq.open("r", encoding="utf-8") as f:
            dados = json.load(f)
        envelope: dict[str, Any] = dados if isinstance(dados, dict) else {"items": dados}
        _data_pasta, tribunal_pasta = extrair_metadados_caminho_blob(blob_path)
        envelope["_blob_path"] = blob_path
        envelope["_gcs_generation"] = gen_local
        if tribunal_pasta:
            envelope["_tribunal_pasta"] = tribunal_pasta
        yield envelope


# =============================================================================
# 7. PostgreSQL: Controle de Arquivos, Staging COPY e Finalização de Partição
# =============================================================================

def _nomes_tabelas_dia(data_ref_str: str) -> dict[str, str]:
    return {t: f"{t}_{data_ref_str}" for t in TABELAS_PARTICIONADAS}


def carregar_filtros_postgres(
    conn_dsn: str,
    chunk_size: int = 50000,
) -> tuple[FiltrosDiretos, list[tuple[int, str, str]]]:
    """
    Carrega filtros ativos (`S1`..`S5`) em streaming por tuplas (zero leitura de `public.advogado`),
    validando vigência em `public.advogado_filtro` E `public.advogado_filtro_item` contra `now()`:
      - `filtros_diretos`: índices O(1) para `S1`/`S3` (OAB) e `S2` (`numero_processo`);
      - `filtros_texto`: lista de tuplas `(id, cd_tipo, ds_valor_item)` apenas de `S4` e `S5`.
    Usado apenas no modo local/fallback unitário (`--usar-local` ou `--allow-db-fallback`).
    """
    import psycopg

    oab_por_uf_mut: dict[str, dict[int, list[int]]] = {}
    processos_mut: dict[str, list[int]] = {}
    filtros_texto: list[tuple[int, str, str]] = []
    contadores = {"total_s1": 0, "total_s2": 0, "total_s3": 0, "invalidos": 0, "desconhecidos": 0}
    fetch_size = max(1000, chunk_size)

    with psycopg.connect(conn_dsn) as conn:
        with conn.cursor(name="cur_filtros_local_stream") as cur_flt:
            cur_flt.itersize = fetch_size
            cur_flt.execute(
                """
                SELECT
                    afi.id,
                    UPPER(TRIM(af.cd_tipo)),
                    afi.ds_valor_item
                FROM public.advogado_filtro_item AS afi
                INNER JOIN public.advogado_filtro AS af
                    ON af.id = afi.id_advogado_filtro
                WHERE af.ts_inicio_vigencia <= now()
                  AND (af.ts_fim_vigencia IS NULL OR af.ts_fim_vigencia >= now())
                  AND afi.ts_inicio_vigencia <= now()
                  AND (afi.ts_fim_vigencia IS NULL OR afi.ts_fim_vigencia >= now())
                ORDER BY afi.id;
                """
            )
            while True:
                lote = cur_flt.fetchmany(fetch_size)
                if not lote:
                    break
                for item_id_raw, cd_tipo_raw, valor_raw in lote:
                    item_id = int(item_id_raw)
                    cd_tipo = str(cd_tipo_raw or "").strip().upper()
                    valor_item = str(valor_raw or "")
                    if cd_tipo in TIPOS_FILTRO_OAB or cd_tipo == TIPO_FILTRO_PROCESSO:
                        _registrar_filtro_direto_mutavel(
                            oab_por_uf_mut,
                            processos_mut,
                            item_id,
                            cd_tipo,
                            valor_item,
                            contadores,
                        )
                    elif cd_tipo in TIPOS_FILTRO_TEXTO:
                        filtros_texto.append((item_id, cd_tipo, valor_item))
                    else:
                        contadores["desconhecidos"] += 1

        conn.commit()

    if contadores["desconhecidos"] > 0 or contadores["invalidos"] > 0:
        print(
            f"  [Aviso Filtros Local] Ignorados: cd_tipo desconhecido="
            f"{contadores['desconhecidos']}, valor inválido={contadores['invalidos']}."
        )

    filtros_diretos = _finalizar_filtros_diretos(oab_por_uf_mut, processos_mut, contadores)
    return filtros_diretos, filtros_texto


def obter_arquivos_controlados_postgres(
    conn_dsn: str,
    data_ref_date: dt.date,
    bucket_name: str,
    tribunal: str | None = None,
) -> dict[str, dict[str, Any]]:
    import psycopg
    from psycopg.rows import dict_row

    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    trib_norm = normalizar_tribunal(tribunal)

    with psycopg.connect(conn_dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            if trib_norm:
                cur.execute(
                    """
                    SELECT blob_path, gcs_generation, status, tribunal
                    FROM public.controle_arquivo_djen
                    WHERE data_ref = %s
                      AND bucket = %s
                      AND tribunal = %s;
                    """,
                    (data_ref_date, bucket_limpo, trib_norm),
                )
            else:
                cur.execute(
                    """
                    SELECT blob_path, gcs_generation, status, tribunal
                    FROM public.controle_arquivo_djen
                    WHERE data_ref = %s
                      AND bucket = %s;
                    """,
                    (data_ref_date, bucket_limpo),
                )
            return {row["blob_path"]: dict(row) for row in cur.fetchall()}


def _criar_ou_recriar_staging_dia(
    cur: Any,
    data_ref_str: str,
    recriar: bool = False,
) -> None:
    from psycopg import sql

    nomes = _nomes_tabelas_dia(data_ref_str)
    cur.execute("CREATE SCHEMA IF NOT EXISTS staging;")

    if recriar:
        for t in reversed(TABELAS_PARTICIONADAS):
            cur.execute(
                sql.SQL("DROP TABLE IF EXISTS staging.{};").format(sql.Identifier(nomes[t]))
            )

    for t in TABELAS_PARTICIONADAS:
        cur.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS staging.{} "
                "(LIKE public.{} INCLUDING DEFAULTS EXCLUDING CONSTRAINTS EXCLUDING INDEXES);"
            ).format(sql.Identifier(nomes[t]), sql.Identifier(t))
        )


def _preparar_edicoes_diario_fase1(
    cur: Any,
    data_ref_date: dt.date,
    orgaos_escopo: list[str],
) -> dict[str, int]:
    """
    Executa 1 única vez na Fase 1 (zero concorrência):
      - Insere apenas as edições faltantes do dia em `public.edicao_diario` usando
        `WHERE NOT EXISTS` (sem desperdiçar `seq_edicao_diario` em reprocessamentos);
      - Retorna o mapa `{id_orgao: id_edicao_diario}` para publicação no `manifest.json`,
        eliminando 100% dos INSERTs/SELECTs em `edicao_diario` nos shards da Fase 2.
    """
    if not orgaos_escopo:
        return {}

    orgaos_unicos = sorted({normalizar_sigla_orgao(o) for o in orgaos_escopo if o})
    if not orgaos_unicos:
        return {}

    cur.execute(
        """
        INSERT INTO public.edicao_diario (
            id_diario,
            dt_disponibilizacao_diario,
            dt_publicacao_diario,
            ds_meio_comunicacao
        )
        SELECT
            d.id,
            %s,
            %s,
            'Diário de Justiça Eletrônico Nacional'
        FROM public.diario d
        WHERE d.id_orgao = ANY(%s)
          AND NOT EXISTS (
              SELECT 1
              FROM public.edicao_diario ed
              WHERE ed.id_diario = d.id
                AND ed.dt_disponibilizacao_diario = %s
          )
        ON CONFLICT (id_diario, dt_disponibilizacao_diario) DO NOTHING;
        """,
        (data_ref_date, data_ref_date, orgaos_unicos, data_ref_date),
    )

    cur.execute(
        """
        SELECT d.id_orgao, ed.id
        FROM public.edicao_diario ed
        INNER JOIN public.diario d ON d.id = ed.id_diario
        WHERE d.id_orgao = ANY(%s)
          AND ed.dt_disponibilizacao_diario = %s;
        """,
        (orgaos_unicos, data_ref_date),
    )
    edicoes_por_orgao = {row[0]: int(row[1]) for row in cur.fetchall()}

    faltantes = [org for org in orgaos_unicos if org not in edicoes_por_orgao]
    if faltantes:
        raise ValueError(
            f"Órgão(s) sem diário pré-cadastrado em public.diario: {', '.join(faltantes)}"
        )

    return edicoes_por_orgao


def preparar_execucao_staging_e_cache(
    conn_dsn: str,
    bucket_name: str,
    data_ref: str,
    gcs_uri: str | None = None,
    tribunal: str | None = None,
    max_filtros_por_particao: int = 250000,
    force_reprocess: bool = False,
    publicar_cache_gcs: bool = True,
) -> dict[str, Any]:
    """
    Fase 1 (`prepare_run` / `build_index`):
      1. Verifica controle de idempotência por arquivo (`public.controle_arquivo_djen`)
         contra os blobs do GCS no escopo (`data_ref` e opcionalmente `tribunal`).
      2. Se tudo já estiver `PUBLICADO` com o mesmo `gcs_generation` e não for
         `force_reprocess`, marca `skip_run=True` no manifest e encerra imediatamente.
      3. Prepara (cria ou recria) as 4 tabelas `staging.*_<yyyymmdd>` sem índices/FKs.
      4. Compila e publica o cache OAB + Aho-Corasick no GCS (quando `publicar_cache_gcs=True`).
    """
    import psycopg

    data_ref_str, data_ref_date, _ = normalizar_data_ref_yyyymmdd(data_ref)
    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    trib_norm = normalizar_tribunal(tribunal)
    nomes = _nomes_tabelas_dia(data_ref_str)

    blobs_escopo: list[Any] = []
    if gcs_uri:
        bucket_uri, blobs_escopo = listar_blobs_gcs(gcs_uri)
        bucket_limpo = bucket_uri

    controle_atual = obter_arquivos_controlados_postgres(
        conn_dsn=conn_dsn,
        data_ref_date=data_ref_date,
        bucket_name=bucket_limpo,
        tribunal=trib_norm,
    )

    with psycopg.connect(conn_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s);", (f"public.{nomes['expediente']}",))
            particao_public_existe = cur.fetchone()[0] is not None

            cur.execute("SELECT to_regclass(%s);", (f"staging.{nomes['expediente']}",))
            staging_existe = cur.fetchone()[0] is not None

            ja_publicados_iguais = 0
            ja_staging_iguais = 0
            staging_alterados = 0
            pendentes = 0

            for blob in blobs_escopo:
                gen = int(getattr(blob, "generation", 0) or 0)
                reg = controle_atual.get(blob.name)
                if reg is None:
                    pendentes += 1
                elif reg["status"] == "PUBLICADO" and int(reg["gcs_generation"]) == gen:
                    ja_publicados_iguais += 1
                elif reg["status"] == "CARREGADO_STAGING" and int(reg["gcs_generation"]) == gen:
                    ja_staging_iguais += 1
                else:
                    pendentes += 1
                    if reg["status"] == "CARREGADO_STAGING":
                        staging_alterados += 1

            # Short-circuit: 100% dos arquivos já publicados e inalterados
            if (
                not force_reprocess
                and len(blobs_escopo) > 0
                and ja_publicados_iguais == len(blobs_escopo)
                and particao_public_existe
            ):
                resumo_skip: dict[str, Any] = {
                    "bucket": bucket_limpo,
                    "data_ref": data_ref_str,
                    "tribunal": trib_norm or "TODOS",
                    "skip_run": True,
                    "motivo": "Todos os arquivos do escopo já estão PUBLICADO com o mesmo gcs_generation.",
                    "total_arquivos_escopo": len(blobs_escopo),
                    "arquivos_ja_publicados": ja_publicados_iguais,
                    "arquivos_pendentes": 0,
                    "force_reprocess": False,
                }
                if publicar_cache_gcs:
                    publicar_manifest_gcs(bucket_limpo, data_ref_str, resumo_skip)
                print(f"[Fase 1 - Prepare Run] SKIPPED: {json.dumps(resumo_skip, ensure_ascii=False)}")
                return resumo_skip

            acao_staging = "preservar_ou_criar"
            if force_reprocess:
                # Reseta controle do escopo e recria staging limpa
                if trib_norm:
                    cur.execute(
                        """
                        DELETE FROM public.controle_arquivo_djen
                        WHERE data_ref = %s AND bucket = %s AND tribunal = %s;
                        """,
                        (data_ref_date, bucket_limpo, trib_norm),
                    )
                    # Também remove eventual staging anterior inconsistente
                    cur.execute(
                        """
                        DELETE FROM public.controle_arquivo_djen
                        WHERE data_ref = %s AND bucket = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo),
                    )
                else:
                    cur.execute(
                        """
                        DELETE FROM public.controle_arquivo_djen
                        WHERE data_ref = %s AND bucket = %s;
                        """,
                        (data_ref_date, bucket_limpo),
                    )
                _criar_ou_recriar_staging_dia(cur, data_ref_str, recriar=True)
                acao_staging = "recriada_force_reprocess"
                pendentes = len(blobs_escopo)
                ja_staging_iguais = 0
                ja_publicados_iguais = 0
            else:
                staging_inconsistente = (
                    staging_alterados > 0
                    or (ja_staging_iguais > 0 and not staging_existe)
                )
                if staging_inconsistente:
                    cur.execute(
                        """
                        DELETE FROM public.controle_arquivo_djen
                        WHERE data_ref = %s AND bucket = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo),
                    )
                    _criar_ou_recriar_staging_dia(cur, data_ref_str, recriar=True)
                    acao_staging = "recriada_staging_inconsistente"
                    pendentes = len(blobs_escopo) - ja_publicados_iguais
                    ja_staging_iguais = 0
                else:
                    _criar_ou_recriar_staging_dia(cur, data_ref_str, recriar=False)
                    acao_staging = (
                        "retomada_parcial_staging_preservada"
                        if ja_staging_iguais > 0
                        else "criada_nova_staging"
                    )

            orgaos_escopo = sorted(
                {
                    normalizar_sigla_orgao(extrair_metadados_caminho_blob(b.name)[1])
                    for b in blobs_escopo
                    if extrair_metadados_caminho_blob(b.name)[1]
                }
            )
            if not orgaos_escopo and trib_norm:
                orgaos_escopo = [normalizar_sigla_orgao(trib_norm)]

            edicoes_por_orgao = _preparar_edicoes_diario_fase1(
                cur=cur,
                data_ref_date=data_ref_date,
                orgaos_escopo=orgaos_escopo,
            )

        conn.commit()

    meta_execucao = {
        "tribunal": trib_norm or "TODOS",
        "force_reprocess": force_reprocess,
        "particao_public_existe": particao_public_existe,
        "acao_staging": acao_staging,
        "total_arquivos_escopo": len(blobs_escopo),
        "arquivos_ja_publicados": ja_publicados_iguais,
        "arquivos_ja_staging": ja_staging_iguais,
        "arquivos_pendentes": pendentes,
        "edicoes_por_orgao": edicoes_por_orgao,
    }

    if publicar_cache_gcs:
        manifest = construir_e_publicar_cache_indices_gcs(
            conn_dsn=conn_dsn,
            bucket_name=bucket_limpo,
            data_ref=data_ref_str,
            max_filtros_por_particao=max_filtros_por_particao,
            metadata_extra=meta_execucao,
        )
        return manifest

    resumo_local = {"bucket": bucket_limpo, "data_ref": data_ref_str, "skip_run": False, **meta_execucao}
    print(f"[Fase 1 - Prepare Run] Pronto: {json.dumps(resumo_local, ensure_ascii=False)}")
    return resumo_local


def _garantir_edicoes_diario_postgres(
    conn: Any,
    registros_filtrados: list[dict[str, Any]],
) -> tuple[dict[tuple[str, str], int], dict[str, int]]:
    """
    Resolve os IDs de `public.diario` (pré-populada junto com `public.orgao`) em 1 consulta
    e garante apenas `public.edicao_diario` via `ON CONFLICT DO NOTHING`.
    """
    metricas = {
        "edicoes_unicas_garantidas": 0,
    }
    cache_edicao: dict[tuple[str, str], int] = {}

    if not registros_filtrados:
        return cache_edicao, metricas

    edicoes_por_chave: dict[tuple[str, str], tuple[str, str]] = {}
    for r in registros_filtrados:
        chave = (r["id_orgao"], r["dt_disponibilizacao_diario"])
        if chave not in edicoes_por_chave:
            edicoes_por_chave[chave] = (
                r["dt_publicacao_diario"],
                r["ds_meio_comunicacao"],
            )

    orgaos_unicos = sorted({id_orgao for id_orgao, _dt in edicoes_por_chave})
    datas_unicas = sorted({dt_disp for _org, dt_disp in edicoes_por_chave})

    with conn.cursor() as cur:
        cur.execute(
            "SELECT id_orgao, id FROM public.diario WHERE id_orgao = ANY(%s);",
            (orgaos_unicos,),
        )
        cache_diario = {row[0]: row[1] for row in cur.fetchall()}

        faltantes = [org for org in orgaos_unicos if org not in cache_diario]
        if faltantes:
            raise ValueError(
                f"Órgão(s) sem diário pré-cadastrado em public.diario: {', '.join(faltantes)}"
            )

        diario_para_orgao = {id_diario: id_orgao for id_orgao, id_diario in cache_diario.items()}
        linhas_edicao = [
            (cache_diario[id_orgao], dt_disp, dt_pub, ds_meio)
            for (id_orgao, dt_disp), (dt_pub, ds_meio) in sorted(edicoes_por_chave.items())
        ]

        cur.executemany(
            """
            INSERT INTO public.edicao_diario (
                id_diario,
                dt_disponibilizacao_diario,
                dt_publicacao_diario,
                ds_meio_comunicacao
            )
            SELECT %s, %s::date, %s::date, %s
            WHERE NOT EXISTS (
                SELECT 1
                FROM public.edicao_diario ed
                WHERE ed.id_diario = %s
                  AND ed.dt_disponibilizacao_diario = %s::date
            )
            ON CONFLICT (id_diario, dt_disponibilizacao_diario) DO NOTHING;
            """,
            [
                (id_d, dt_disp, dt_pub, ds_meio, id_d, dt_disp)
                for id_d, dt_disp, dt_pub, ds_meio in linhas_edicao
            ],
        )

        ids_diario_unicos = sorted(cache_diario.values())
        cur.execute(
            """
            SELECT id_diario, dt_disponibilizacao_diario, id
            FROM public.edicao_diario
            WHERE id_diario = ANY(%s)
              AND dt_disponibilizacao_diario = ANY(%s::date[]);
            """,
            (ids_diario_unicos, datas_unicas),
        )
        for id_diario_real, dt_val, id_edicao in cur.fetchall():
            dt_iso_val = dt_val.isoformat() if isinstance(dt_val, dt.date) else str(dt_val)
            id_orgao = diario_para_orgao[id_diario_real]
            cache_edicao[(id_orgao, dt_iso_val)] = int(id_edicao)

        metricas["edicoes_unicas_garantidas"] = len(linhas_edicao)

    conn.commit()
    return cache_edicao, metricas


def gravar_shard_staging_copy_postgres(
    conn_dsn: str,
    data_ref: str,
    bucket_name: str,
    registros_filtrados: list[dict[str, Any]],
    stats_arquivos: list[dict[str, Any]],
    task_index: int = 0,
    max_retries: int = 5,
    edicoes_por_orgao: dict[str, int] | None = None,
) -> dict[str, int]:
    """
    Fase 2 (Escrita em Alta Velocidade via COPY + Controle de Arquivos Atômico):
      1. Usa o mapa `edicoes_por_orgao` pré-calculado na Fase 1 (`manifest.json`),
         evitando qualquer INSERT/SELECT em `public.diario` e `public.edicao_diario`
         nos shards (aciona fallback apenas se surgir órgão não previsto no manifest).
      2. Em 1 transação atômica:
         - Reserva `N` IDs em `public.seq_expediente` via `generate_series(1, N)`;
         - Executa 4 `COPY ... FROM STDIN` diretos nas tabelas `staging.*_<yyyymmdd>`
           (sem índices e sem FKs);
         - Registra os arquivos concluídos em `public.controle_arquivo_djen`
           (`status = 'CARREGADO_STAGING'`).
      Se ocorrer falha antes do `COMMIT`, todos os 4 COPYs e checkpoints sofrem `ROLLBACK`.
    """
    import psycopg
    from psycopg import sql

    data_ref_str, data_ref_date, _ = normalizar_data_ref_yyyymmdd(data_ref)
    dt_iso = data_ref_date.isoformat()
    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    nomes = _nomes_tabelas_dia(data_ref_str)

    metricas: dict[str, int] = {
        "edicoes_fallback_garantidas": 0,
        "expedientes_copy_staging": 0,
        "partes_copy_staging": 0,
        "advogados_expediente_copy_staging": 0,
        "filtros_item_expediente_copy_staging": 0,
        "arquivos_registrados_controle": 0,
    }

    if not registros_filtrados and not stats_arquivos:
        return metricas

    cache_edicao_base: dict[tuple[str, str], int] = {
        (normalizar_sigla_orgao(org), dt_iso): int(id_ed)
        for org, id_ed in (edicoes_por_orgao or {}).items()
    }

    for tentativa in range(1, max_retries + 1):
        try:
            with psycopg.connect(conn_dsn) as conn:
                cache_edicao = dict(cache_edicao_base)

                # Fallback sob demanda apenas se algum registro trouxer órgão ausente no manifest da Fase 1
                registros_sem_edicao = [
                    r
                    for r in registros_filtrados
                    if (r["id_orgao"], r["dt_disponibilizacao_diario"]) not in cache_edicao
                ]
                if registros_sem_edicao:
                    cache_extra, m_ed = _garantir_edicoes_diario_postgres(conn, registros_sem_edicao)
                    cache_edicao.update(cache_extra)
                    metricas["edicoes_fallback_garantidas"] = m_ed["edicoes_unicas_garantidas"]

                # 2. Transação única: reserva de sequência + 4x COPY + controle_arquivo_djen
                total_partes = 0
                total_advs = 0
                total_filtros = 0

                with conn.cursor() as cur:
                    if registros_filtrados:
                        cur.execute(
                            "SELECT nextval('public.seq_expediente') FROM generate_series(1, %s);",
                            (len(registros_filtrados),),
                        )
                        ids_reservados = [row[0] for row in cur.fetchall()]

                        # COPY 1: staging.expediente_<yyyymmdd>
                        stmt_copy_exp = sql.SQL(
                            "COPY staging.{} ("
                            "id, dt_disponibilizacao, id_edicao_diario, ds_tipo_comunicacao, "
                            "nm_unidade, nr_processo, cd_classe, ds_classe, ds_link_expediente, "
                            "cd_expediente, ds_conteudo_texto"
                            ") FROM STDIN"
                        ).format(sql.Identifier(nomes["expediente"]))

                        with cur.copy(stmt_copy_exp) as copy_exp:
                            for id_exp, reg in zip(ids_reservados, registros_filtrados):
                                id_edicao = cache_edicao[(reg["id_orgao"], reg["dt_disponibilizacao_diario"])]
                                copy_exp.write_row(
                                    (
                                        id_exp,
                                        dt_iso,
                                        id_edicao,
                                        reg["ds_tipo_comunicacao"],
                                        reg["nm_unidade"],
                                        reg["nr_processo"],
                                        reg["cd_classe"],
                                        reg["ds_classe"],
                                        reg["ds_link_expediente"],
                                        reg["cd_expediente"],
                                        reg["ds_conteudo_texto"],
                                    )
                                )

                        # COPY 2: staging.parte_expediente_<yyyymmdd>
                        stmt_copy_partes = sql.SQL(
                            "COPY staging.{} (dt_disponibilizacao, nm_parte, cd_polo, id_expediente) FROM STDIN"
                        ).format(sql.Identifier(nomes["parte_expediente"]))

                        with cur.copy(stmt_copy_partes) as copy_partes:
                            for id_exp, reg in zip(ids_reservados, registros_filtrados):
                                for parte in reg.get("partes", []):
                                    copy_partes.write_row(
                                        (dt_iso, parte["nm_parte"], parte["cd_polo"], id_exp)
                                    )
                                    total_partes += 1

                        # COPY 3: staging.advogado_expediente_<yyyymmdd> (sem id_advogado; nm_advogado NOT NULL)
                        stmt_copy_advs = sql.SQL(
                            "COPY staging.{} ("
                            "dt_disponibilizacao, id_expediente, nm_advogado, nr_oab, uf_oab"
                            ") FROM STDIN"
                        ).format(sql.Identifier(nomes["advogado_expediente"]))

                        with cur.copy(stmt_copy_advs) as copy_advs:
                            for id_exp, reg in zip(ids_reservados, registros_filtrados):
                                for adv in reg.get("advogados", []):
                                    copy_advs.write_row(
                                        (
                                            dt_iso,
                                            id_exp,
                                            adv["nm_advogado"],
                                            adv["nr_oab"],
                                            adv["uf_oab"],
                                        )
                                    )
                                    total_advs += 1

                        # COPY 4: staging.advogado_filtro_item_expediente_<yyyymmdd>
                        stmt_copy_filtros = sql.SQL(
                            "COPY staging.{} (dt_disponibilizacao, id_advogado_filtro_item, id_expediente) FROM STDIN"
                        ).format(sql.Identifier(nomes["advogado_filtro_item_expediente"]))

                        with cur.copy(stmt_copy_filtros) as copy_filtros:
                            for id_exp, reg in zip(ids_reservados, registros_filtrados):
                                for id_filtro_item in reg.get("ids_advogado_filtro_item", []):
                                    copy_filtros.write_row((dt_iso, id_filtro_item, id_exp))
                                    total_filtros += 1

                    # Checkpoint atômico dos arquivos processados pelo shard
                    if stats_arquivos:
                        linhas_controle = [
                            (
                                data_ref_date,
                                (st.get("tribunal") or "OUTROS")[:20],
                                bucket_limpo,
                                st["blob_path"],
                                int(st.get("gcs_generation") or 0),
                                task_index,
                                int(st.get("qtd_lidos") or 0),
                                int(st.get("qtd_selecionados") or 0),
                            )
                            for st in stats_arquivos
                        ]
                        cur.executemany(
                            """
                            INSERT INTO public.controle_arquivo_djen (
                                data_ref, tribunal, bucket, blob_path, gcs_generation,
                                status, nr_shard, qtd_lidos, qtd_selecionados, ts_processamento
                            )
                            VALUES (%s, %s, %s, %s, %s, 'CARREGADO_STAGING', %s, %s, %s, now())
                            ON CONFLICT (data_ref, bucket, blob_path) DO UPDATE SET
                                tribunal = EXCLUDED.tribunal,
                                gcs_generation = EXCLUDED.gcs_generation,
                                status = 'CARREGADO_STAGING',
                                nr_shard = EXCLUDED.nr_shard,
                                qtd_lidos = EXCLUDED.qtd_lidos,
                                qtd_selecionados = EXCLUDED.qtd_selecionados,
                                ts_processamento = now();
                            """,
                            linhas_controle,
                        )

                conn.commit()
                metricas["expedientes_copy_staging"] = len(registros_filtrados)
                metricas["partes_copy_staging"] = total_partes
                metricas["advogados_expediente_copy_staging"] = total_advs
                metricas["filtros_item_expediente_copy_staging"] = total_filtros
                metricas["arquivos_registrados_controle"] = len(stats_arquivos)
                return metricas
        except Exception as exc:
            if tentativa >= max_retries:
                raise
            atraso = (0.3 * (2 ** (tentativa - 1))) + random.uniform(0.05, 0.30)
            print(
                f"  [Aviso Shard {task_index}] Erro transitório no COPY/commit "
                f"(tentativa {tentativa}/{max_retries}): {exc}. Aguardando {atraso:.2f}s..."
            )
            time.sleep(atraso)

    return metricas


def _deduplicar_staging_se_necessario(cur: Any, data_ref_str: str) -> int:
    """
    Verifica em ~20ms se alguma chave `(id_edicao_diario, nr_processo, cd_expediente)`
    apareceu em mais de um arquivo JSON do mesmo dia na staging. Só executa consolidação
    se encontrar duplicatas.
    """
    from psycopg import sql

    nomes = _nomes_tabelas_dia(data_ref_str)
    t_exp = sql.Identifier(nomes["expediente"])
    t_parte = sql.Identifier(nomes["parte_expediente"])
    t_adv = sql.Identifier(nomes["advogado_expediente"])
    t_flt = sql.Identifier(nomes["advogado_filtro_item_expediente"])

    cur.execute(
        sql.SQL(
            "SELECT 1 FROM staging.{} "
            "WHERE cd_expediente IS NOT NULL "
            "GROUP BY id_edicao_diario, nr_processo, cd_expediente "
            "HAVING COUNT(*) > 1 LIMIT 1;"
        ).format(t_exp)
    )
    if cur.fetchone() is None:
        return 0

    cur.execute(
        sql.SQL(
            """
            CREATE TEMP TABLE tmp_dup_exp ON COMMIT DROP AS
            WITH ranked AS (
                SELECT
                    id,
                    MIN(id) OVER (
                        PARTITION BY id_edicao_diario, nr_processo, cd_expediente
                    ) AS keep_id
                FROM staging.{}
                WHERE cd_expediente IS NOT NULL
            )
            SELECT id AS old_id, keep_id
            FROM ranked
            WHERE id <> keep_id;
            """
        ).format(t_exp)
    )
    cur.execute("SELECT COUNT(*) FROM tmp_dup_exp;")
    qtd_duplicados = int(cur.fetchone()[0])
    if qtd_duplicados == 0:
        return 0

    # Remapeia FKs das 3 tabelas filhas para keep_id
    for t_filha in (t_parte, t_adv, t_flt):
        cur.execute(
            sql.SQL(
                "UPDATE staging.{} f SET id_expediente = d.keep_id "
                "FROM tmp_dup_exp d WHERE f.id_expediente = d.old_id;"
            ).format(t_filha)
        )

    # Remove expedientes duplicados
    cur.execute(
        sql.SQL("DELETE FROM staging.{} e USING tmp_dup_exp d WHERE e.id = d.old_id;").format(t_exp)
    )

    # Deduplica linhas filhas após o remapeamento conforme novas UKs do DDL
    cur.execute(
        sql.SQL(
            """
            DELETE FROM staging.{t}
            WHERE ctid IN (
                SELECT ctid FROM (
                    SELECT ctid,
                           ROW_NUMBER() OVER (
                               PARTITION BY id_expediente, nm_parte, dt_disponibilizacao
                               ORDER BY id
                           ) AS rn
                    FROM staging.{t}
                ) s WHERE s.rn > 1
            );
            """
        ).format(t=t_parte)
    )
    cur.execute(
        sql.SQL(
            """
            DELETE FROM staging.{t}
            WHERE ctid IN (
                SELECT ctid FROM (
                    SELECT ctid,
                           ROW_NUMBER() OVER (
                               PARTITION BY id_expediente, nm_advogado, dt_disponibilizacao
                               ORDER BY (CASE WHEN nr_oab IS NOT NULL THEN 0 ELSE 1 END), id
                           ) AS rn
                    FROM staging.{t}
                ) s WHERE s.rn > 1
            );
            """
        ).format(t=t_adv)
    )
    cur.execute(
        sql.SQL(
            """
            DELETE FROM staging.{t}
            WHERE ctid IN (
                SELECT ctid FROM (
                    SELECT ctid,
                           ROW_NUMBER() OVER (
                               PARTITION BY id_expediente, id_advogado_filtro_item, dt_disponibilizacao
                               ORDER BY id
                           ) AS rn
                    FROM staging.{t}
                ) s WHERE s.rn > 1
            );
            """
        ).format(t=t_flt)
    )
    return qtd_duplicados


def _constraint_existe_na_tabela(cur: Any, schema: str, tabela: str, nome_constraint: str) -> bool:
    cur.execute(
        """
        SELECT 1
        FROM pg_constraint c
        INNER JOIN pg_class r ON r.oid = c.conrelid
        INNER JOIN pg_namespace n ON n.oid = r.relnamespace
        WHERE n.nspname = %s
          AND r.relname = %s
          AND c.conname = %s;
        """,
        (schema, tabela, nome_constraint),
    )
    return cur.fetchone() is not None


def _construir_indices_e_checks_staging(
    cur: Any,
    data_ref_str: str,
    dt_inicio_iso: str,
    dt_fim_iso: str,
    maintenance_work_mem: str = "128MB",
) -> None:
    from psycopg import sql

    if not _RE_MAINT_WORK_MEM.fullmatch(maintenance_work_mem.strip()):
        raise ValueError(
            f"maintenance_work_mem inválido: '{maintenance_work_mem}' (ex.: '128MB', '256MB')."
        )

    cur.execute(
        sql.SQL("SET LOCAL maintenance_work_mem = {};").format(
            sql.Literal(maintenance_work_mem.strip())
        )
    )

    nomes = _nomes_tabelas_dia(data_ref_str)

    constraints_por_tabela: dict[str, list[tuple[str, sql.Composed]]] = {
        "expediente": [
            (
                f"pk_expediente_{data_ref_str}",
                sql.SQL("PRIMARY KEY (id, dt_disponibilizacao)"),
            ),
            (
                f"uk_expediente_{data_ref_str}",
                sql.SQL("UNIQUE (id_edicao_diario, nr_processo, cd_expediente, dt_disponibilizacao)"),
            ),
        ],
        "parte_expediente": [
            (
                f"pk_parte_expediente_{data_ref_str}",
                sql.SQL("PRIMARY KEY (id, dt_disponibilizacao)"),
            ),
            (
                f"uk_parte_expediente_{data_ref_str}",
                sql.SQL("UNIQUE (id_expediente, nm_parte, dt_disponibilizacao)"),
            ),
        ],
        "advogado_expediente": [
            (
                f"pk_advogado_expediente_{data_ref_str}",
                sql.SQL("PRIMARY KEY (id, dt_disponibilizacao)"),
            ),
            (
                f"uk_advogado_expediente_{data_ref_str}",
                sql.SQL("UNIQUE (id_expediente, nm_advogado, dt_disponibilizacao)"),
            ),
        ],
        "advogado_filtro_item_expediente": [
            (
                f"pk_advogado_filtro_item_expediente_{data_ref_str}",
                sql.SQL("PRIMARY KEY (id, dt_disponibilizacao)"),
            ),
            (
                f"uk_advogado_filtro_item_expediente_{data_ref_str}",
                sql.SQL("UNIQUE (id_expediente, id_advogado_filtro_item, dt_disponibilizacao)"),
            ),
        ],
    }

    for t in TABELAS_PARTICIONADAS:
        nome_tab = nomes[t]
        for nome_con, def_con in constraints_por_tabela[t]:
            if not _constraint_existe_na_tabela(cur, "staging", nome_tab, nome_con):
                cur.execute(
                    sql.SQL("ALTER TABLE staging.{} ADD CONSTRAINT {} {};").format(
                        sql.Identifier(nome_tab),
                        sql.Identifier(nome_con),
                        def_con,
                    )
                )

        nome_ck = f"ck_{t}_{data_ref_str}_dt"
        if not _constraint_existe_na_tabela(cur, "staging", nome_tab, nome_ck):
            cur.execute(
                sql.SQL(
                    "ALTER TABLE staging.{} ADD CONSTRAINT {} "
                    "CHECK (dt_disponibilizacao IS NOT NULL "
                    "AND dt_disponibilizacao >= DATE {} AND dt_disponibilizacao < DATE {});"
                ).format(
                    sql.Identifier(nome_tab),
                    sql.Identifier(nome_ck),
                    sql.Literal(dt_inicio_iso),
                    sql.Literal(dt_fim_iso),
                )
            )

    # Índices secundários (1:1 com sql/03; reaproveitados instantaneamente no ATTACH PARTITION)
    indices_secundarios = [
        (
            f"idx_parte_expediente_nm_parte_{data_ref_str}",
            nomes["parte_expediente"],
            "nm_parte",
        ),
        (
            f"idx_advogado_expediente_nm_advogado_{data_ref_str}",
            nomes["advogado_expediente"],
            "nm_advogado",
        ),
        (
            f"ix_advogado_filtro_item_expediente_id_advogado_filtro_item_{data_ref_str}",
            nomes["advogado_filtro_item_expediente"],
            "id_advogado_filtro_item",
        ),
    ]
    for nome_idx, nome_tab, col in indices_secundarios:
        cur.execute(
            sql.SQL("CREATE INDEX IF NOT EXISTS {} ON staging.{} USING btree ({});").format(
                sql.Identifier(nome_idx),
                sql.Identifier(nome_tab),
                sql.Identifier(col),
            )
        )


def finalizar_particao_dia_postgres(
    conn_dsn: str,
    data_ref: str,
    bucket_name: str,
    gcs_uri: str | None = None,
    tribunal: str | None = None,
    force_reprocess: bool = False,
    maintenance_work_mem: str = "128MB",
    validar_completude_gcs: bool = True,
) -> dict[str, Any]:
    """
    Fase 3 (`finalize_partition` — executada por 1 única task após os shards):
      1. Valida completude dos arquivos do escopo em `public.controle_arquivo_djen`.
      2. Consolida eventual `cd_expediente` duplicado entre arquivos na staging.
      3. Publica os dados:
         - Path 1 (`ATTACH_PARTITION` atômico): se a partição `public.*_<yyyymmdd>`
           não existe ainda, OU se `force_reprocess=True` para o dia completo (sem `--tribunal`).
         - Path 2 (`INCREMENTAL_MERGE` set-based): se a partição do dia já existe
           e a execução é de um `--tribunal` isolado ou arquivos tardios, preservando
           os demais tribunais já publicados naquele dia.
      4. Atualiza `controle_arquivo_djen.status = 'PUBLICADO'` e executa `ANALYZE`.
    """
    import psycopg
    from psycopg import sql

    t0 = time.perf_counter()
    data_ref_str, data_ref_date, data_fim_date = normalizar_data_ref_yyyymmdd(data_ref)
    dt_inicio_iso = data_ref_date.isoformat()
    dt_fim_iso = data_fim_date.isoformat()
    bucket_limpo = bucket_name.strip().removeprefix("gs://").strip("/")
    trib_norm = normalizar_tribunal(tribunal)
    nomes = _nomes_tabelas_dia(data_ref_str)

    # 1. Validação de completude contra o bucket GCS (impede publicar partição incompleta)
    total_esperados_gcs = 0
    if gcs_uri and validar_completude_gcs:
        bucket_uri, blobs_esperados = listar_blobs_gcs(gcs_uri)
        bucket_limpo = bucket_uri
        total_esperados_gcs = len(blobs_esperados)
        controle = obter_arquivos_controlados_postgres(
            conn_dsn=conn_dsn,
            data_ref_date=data_ref_date,
            bucket_name=bucket_limpo,
            tribunal=trib_norm,
        )
        faltantes: list[str] = []
        for blob in blobs_esperados:
            reg = controle.get(blob.name)
            gen = int(getattr(blob, "generation", 0) or 0)
            if (
                reg is None
                or reg["status"] not in ("CARREGADO_STAGING", "PUBLICADO")
                or int(reg["gcs_generation"]) != gen
            ):
                faltantes.append(blob.name)
        if faltantes:
            amostra = ", ".join(faltantes[:5])
            raise RuntimeError(
                f"Abortando finalização da partição {data_ref_str}: {len(faltantes)} de "
                f"{total_esperados_gcs} arquivo(s) ainda não concluíram a Fase 2 "
                f"(ex.: {amostra}). Reexecute o job para processar os faltantes."
            )

    with psycopg.connect(conn_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s);", (f"public.{nomes['expediente']}",))
            particao_public_existe = cur.fetchone()[0] is not None

            cur.execute("SELECT to_regclass(%s);", (f"staging.{nomes['expediente']}",))
            staging_existe = cur.fetchone()[0] is not None

            if not staging_existe:
                if particao_public_existe:
                    resumo_ja_pub = {
                        "data_ref": data_ref_str,
                        "tribunal": trib_norm or "TODOS",
                        "modo_publicacao": "ALREADY_PUBLISHED",
                        "total_arquivos_esperados_gcs": total_esperados_gcs,
                        "tempo_finalizacao_s": round(time.perf_counter() - t0, 3),
                    }
                    print(f"[Fase 3 - Finalize] {json.dumps(resumo_ja_pub, ensure_ascii=False)}")
                    return resumo_ja_pub
                raise RuntimeError(
                    f"Tabela staging.{nomes['expediente']} não encontrada para finalizar {data_ref_str}."
                )

            # 2. Deduplicação defensiva na staging (fast-path ~20ms se 0 duplicatas)
            duplicatas_consolidadas = _deduplicar_staging_se_necessario(cur, data_ref_str)

            cur.execute(sql.SQL("SELECT COUNT(*) FROM staging.{};").format(sql.Identifier(nomes["expediente"])))
            qtd_exp_staging = int(cur.fetchone()[0])
            cur.execute(sql.SQL("SELECT COUNT(*) FROM staging.{};").format(sql.Identifier(nomes["parte_expediente"])))
            qtd_partes_staging = int(cur.fetchone()[0])
            cur.execute(sql.SQL("SELECT COUNT(*) FROM staging.{};").format(sql.Identifier(nomes["advogado_expediente"])))
            qtd_advs_staging = int(cur.fetchone()[0])
            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM staging.{};").format(
                    sql.Identifier(nomes["advogado_filtro_item_expediente"])
                )
            )
            qtd_filtros_staging = int(cur.fetchone()[0])

        conn.commit()

        usar_swap_particao = (not particao_public_existe) or (force_reprocess and trib_norm is None)

        if usar_swap_particao:
            # 3A. Path 1: Cria índices + CHECK na staging (sem lock em public.*) e faz ATTACH atômico
            with conn.cursor() as cur:
                _construir_indices_e_checks_staging(
                    cur=cur,
                    data_ref_str=data_ref_str,
                    dt_inicio_iso=dt_inicio_iso,
                    dt_fim_iso=dt_fim_iso,
                    maintenance_work_mem=maintenance_work_mem,
                )
            conn.commit()

            with conn.cursor() as cur:
                # Se for reprocessamento do dia completo, desanexa e descarta partições antigas (filhas -> pai)
                if particao_public_existe:
                    for t in reversed(TABELAS_PARTICIONADAS):
                        cur.execute(
                            sql.SQL("ALTER TABLE public.{} DETACH PARTITION public.{};").format(
                                sql.Identifier(t),
                                sql.Identifier(nomes[t]),
                            )
                        )
                    for t in reversed(TABELAS_PARTICIONADAS):
                        cur.execute(
                            sql.SQL("DROP TABLE public.{};").format(sql.Identifier(nomes[t]))
                        )

                # Move staging -> public e anexa partições (pai -> filhas)
                for t in TABELAS_PARTICIONADAS:
                    cur.execute(
                        sql.SQL("ALTER TABLE staging.{} SET SCHEMA public;").format(
                            sql.Identifier(nomes[t])
                        )
                    )

                for t in TABELAS_PARTICIONADAS:
                    cur.execute(
                        sql.SQL(
                            "ALTER TABLE public.{} ATTACH PARTITION public.{} "
                            "FOR VALUES FROM ({}) TO ({});"
                        ).format(
                            sql.Identifier(t),
                            sql.Identifier(nomes[t]),
                            sql.Literal(dt_inicio_iso),
                            sql.Literal(dt_fim_iso),
                        )
                    )
                    # Remove o CHECK temporário (já redundante com o partition bound)
                    cur.execute(
                        sql.SQL("ALTER TABLE public.{} DROP CONSTRAINT IF EXISTS {};").format(
                            sql.Identifier(nomes[t]),
                            sql.Identifier(f"ck_{t}_{data_ref_str}_dt"),
                        )
                    )

                if trib_norm:
                    cur.execute(
                        """
                        UPDATE public.controle_arquivo_djen
                        SET status = 'PUBLICADO', ts_processamento = now()
                        WHERE data_ref = %s AND bucket = %s AND tribunal = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo, trib_norm),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE public.controle_arquivo_djen
                        SET status = 'PUBLICADO', ts_processamento = now()
                        WHERE data_ref = %s AND bucket = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo),
                    )

            conn.commit()
            modo_publicacao = "REPLACE_PARTITION_ATOMIC" if particao_public_existe else "ATTACH_PARTITION_ATOMIC"
        else:
            # 3B. Path 2: Merge set-based da staging na partição já anexada (tribunal isolado / incremental)
            with conn.cursor() as cur:
                t_exp = sql.Identifier(nomes["expediente"])
                t_parte = sql.Identifier(nomes["parte_expediente"])
                t_adv = sql.Identifier(nomes["advogado_expediente"])
                t_flt = sql.Identifier(nomes["advogado_filtro_item_expediente"])

                cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO public.expediente (
                            id, dt_disponibilizacao, id_edicao_diario, ds_tipo_comunicacao,
                            nm_unidade, nr_processo, cd_classe, ds_classe,
                            ds_link_expediente, cd_expediente, ds_conteudo_texto
                        )
                        SELECT
                            s.id, s.dt_disponibilizacao, s.id_edicao_diario, s.ds_tipo_comunicacao,
                            s.nm_unidade, s.nr_processo, s.cd_classe, s.ds_classe,
                            s.ds_link_expediente, s.cd_expediente, s.ds_conteudo_texto
                        FROM staging.{} s
                        WHERE NOT EXISTS (
                            SELECT 1
                            FROM public.expediente e
                            WHERE e.dt_disponibilizacao = %s
                              AND e.id_edicao_diario = s.id_edicao_diario
                              AND e.nr_processo = s.nr_processo
                              AND e.cd_expediente = s.cd_expediente
                        )
                        ON CONFLICT (id_edicao_diario, nr_processo, cd_expediente, dt_disponibilizacao) DO NOTHING;
                        """
                    ).format(t_exp),
                    (data_ref_date,),
                )

                cur.execute(
                    sql.SQL(
                        """
                        CREATE TEMP TABLE tmp_stg_to_pub_id ON COMMIT DROP AS
                        SELECT s.id AS stg_id, e.id AS pub_id
                        FROM staging.{} s
                        INNER JOIN public.expediente e
                            ON e.dt_disponibilizacao = %s
                           AND e.id_edicao_diario = s.id_edicao_diario
                           AND e.nr_processo = s.nr_processo
                           AND e.cd_expediente = s.cd_expediente;
                        """
                    ).format(t_exp),
                    (data_ref_date,),
                )

                cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO public.parte_expediente (
                            dt_disponibilizacao, nm_parte, cd_polo, id_expediente
                        )
                        SELECT p.dt_disponibilizacao, p.nm_parte, p.cd_polo, m.pub_id
                        FROM staging.{} p
                        INNER JOIN tmp_stg_to_pub_id m ON m.stg_id = p.id_expediente
                        ON CONFLICT (id_expediente, nm_parte, dt_disponibilizacao) DO NOTHING;
                        """
                    ).format(t_parte)
                )

                cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO public.advogado_expediente (
                            dt_disponibilizacao, id_expediente, nm_advogado, nr_oab, uf_oab
                        )
                        SELECT a.dt_disponibilizacao, m.pub_id, a.nm_advogado, a.nr_oab, a.uf_oab
                        FROM staging.{} a
                        INNER JOIN tmp_stg_to_pub_id m ON m.stg_id = a.id_expediente
                        ON CONFLICT (id_expediente, nm_advogado, dt_disponibilizacao) DO NOTHING;
                        """
                    ).format(t_adv)
                )

                cur.execute(
                    sql.SQL(
                        """
                        INSERT INTO public.advogado_filtro_item_expediente (
                            dt_disponibilizacao, id_advogado_filtro_item, id_expediente
                        )
                        SELECT f.dt_disponibilizacao, f.id_advogado_filtro_item, m.pub_id
                        FROM staging.{} f
                        INNER JOIN tmp_stg_to_pub_id m ON m.stg_id = f.id_expediente
                        ON CONFLICT (id_expediente, id_advogado_filtro_item, dt_disponibilizacao) DO NOTHING;
                        """
                    ).format(t_flt)
                )

                if trib_norm:
                    cur.execute(
                        """
                        UPDATE public.controle_arquivo_djen
                        SET status = 'PUBLICADO', ts_processamento = now()
                        WHERE data_ref = %s AND bucket = %s AND tribunal = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo, trib_norm),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE public.controle_arquivo_djen
                        SET status = 'PUBLICADO', ts_processamento = now()
                        WHERE data_ref = %s AND bucket = %s AND status = 'CARREGADO_STAGING';
                        """,
                        (data_ref_date, bucket_limpo),
                    )

                for t in reversed(TABELAS_PARTICIONADAS):
                    cur.execute(
                        sql.SQL("DROP TABLE IF EXISTS staging.{};").format(sql.Identifier(nomes[t]))
                    )

            conn.commit()
            modo_publicacao = "INCREMENTAL_MERGE_EXISTING_PARTITION"

        # 4. Atualiza estatísticas do otimizador nas 4 partições do dia
        with conn.cursor() as cur:
            for t in TABELAS_PARTICIONADAS:
                cur.execute(sql.SQL("ANALYZE public.{};").format(sql.Identifier(nomes[t])))
        conn.commit()

    resumo = {
        "data_ref": data_ref_str,
        "dt_disponibilizacao": dt_inicio_iso,
        "tribunal": trib_norm or "TODOS",
        "modo_publicacao": modo_publicacao,
        "total_arquivos_esperados_gcs": total_esperados_gcs,
        "duplicatas_expediente_consolidadas": duplicatas_consolidadas,
        "expedientes_staging": qtd_exp_staging,
        "partes_staging": qtd_partes_staging,
        "advogados_expediente_staging": qtd_advs_staging,
        "filtros_item_expediente_staging": qtd_filtros_staging,
        "tempo_finalizacao_s": round(time.perf_counter() - t0, 3),
    }
    print(f"[Fase 3 - Finalize] Concluído: {json.dumps(resumo, ensure_ascii=False)}")
    return resumo


# =============================================================================
# 8. Ponto de Entrada Unificado (`prepare_run`/`build_index`, `process_shard`, `finalize_partition`)
# =============================================================================

def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Pipeline DJEN (Opção B): Particionamento Diário + COPY em Staging + "
            "ATTACH PARTITION + Controle de Idempotência por Arquivo"
        )
    )
    parser.add_argument(
        "--worker-mode",
        choices=["prepare_run", "build_index", "process_shard", "finalize_partition"],
        default=os.environ.get("WORKER_MODE", "process_shard"),
        help=(
            "Modo do container: 'prepare_run' (ou alias 'build_index') = Fase 1; "
            "'process_shard' = Fase 2 (COPY em staging); "
            "'finalize_partition' = Fase 3 (índices + ATTACH PARTITION)."
        ),
    )
    parser.add_argument(
        "--simulate-local",
        action="store_true",
        help="Simula a filtragem S1..S5 localmente sobre djen-exemplo.json sem conectar ao Postgres",
    )
    parser.add_argument(
        "--local-path",
        type=Path,
        default=Path(__file__).resolve().parent / "djen-exemplo.json",
        help="Arquivo .json ou pasta local com estrutura yyyymmdd/tribunal/*.json",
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
        help="Sigla do tribunal opcional (ex.: TJDFT).",
    )
    parser.add_argument(
        "--gcs-uri",
        default=os.environ.get("GCS_DJEN_URI"),
        help="URI completa opcional (ex.: gs://diarios-dev/20261113/TJDFT/*.json).",
    )
    parser.add_argument(
        "--index-cache-gcs-prefix",
        default=os.environ.get("INDEX_CACHE_GCS_PREFIX"),
        help="Prefixo no GCS onde estão manifest.json, filtros_diretos.bin e aho_part_*.bin",
    )
    parser.add_argument(
        "--max-filtros-por-particao",
        type=int,
        default=int(os.environ.get("MAX_FILTROS_POR_PARTICAO", "250000")),
        help="[Fase 1] Máximo de itens de filtro por partição Aho-Corasick (default: 250000)",
    )
    parser.add_argument(
        "--keyword-partition-index",
        type=int,
        default=int(os.environ.get("KEYWORD_PARTITION_INDEX", "-1")),
        help="[Fase 2] Índice da partição de palavras-chave (-1 = processa todas em streaming)",
    )
    parser.add_argument(
        "--force-reprocess",
        action="store_true",
        default=_parse_bool_env(os.environ.get("FORCE_REPROCESS")),
        help="Ignora o controle de arquivos já publicados e força reconstrução limpa do escopo",
    )
    parser.add_argument(
        "--maintenance-work-mem",
        default=os.environ.get("PG_MAINTENANCE_WORK_MEM", "128MB"),
        help="[Fase 3] Valor de maintenance_work_mem para criação de índices em lote (default: 128MB)",
    )
    parser.add_argument(
        "--usar-local",
        action="store_true",
        help="Força leitura do disco local (--local-path) em vez do bucket GCS",
    )
    parser.add_argument(
        "--allow-db-fallback",
        action="store_true",
        default=_parse_bool_env(os.environ.get("ALLOW_DB_FALLBACK")),
        help=(
            "[Fase 2 — apenas task-count=1] Permite carregar advogados/filtros direto do "
            "PostgreSQL sem usar cache do GCS. Bloqueado quando task-count > 1 para evitar Thundering Herd."
        ),
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get("POSTGRES_DSN"),
        help="String de conexão do Cloud SQL PostgreSQL",
    )
    parser.add_argument(
        "--task-index",
        type=int,
        default=int(os.environ.get("CLOUD_RUN_TASK_INDEX", "0")),
        help="Índice deste worker paralelo (0 a task-count - 1).",
    )
    parser.add_argument(
        "--task-count",
        type=int,
        default=int(os.environ.get("CLOUD_RUN_TASK_COUNT", "1")),
        help="Total de workers paralelos dividindo os arquivos.",
    )
    parser.add_argument(
        "--max-download-threads",
        type=int,
        default=int(os.environ.get("MAX_DOWNLOAD_THREADS", "8")),
        help="Threads de download paralelo do GCS dentro de cada worker (default: 8)",
    )
    args = parser.parse_args()

    data_ref_str, data_ref_date, _ = normalizar_data_ref_yyyymmdd(args.data_ref)
    dt_iso = data_ref_date.isoformat()
    trib_norm = normalizar_tribunal(args.tribunal)

    if args.simulate_local:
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

        filtrados, total_lidos, stats_arqs = filtrar_itens_em_memoria(
            ler_payloads_json_locais(args.local_path, args.task_index, args.task_count),
            itens_filtro_ativos=filtros_mock,
            dt_disponibilizacao_iso=dt_iso,
        )
        print(
            f"[Simulação Worker {args.task_index + 1}/{args.task_count}] "
            f"Data={data_ref_str} ({dt_iso}) | Itens lidos: {total_lidos} | "
            f"Expedientes selecionados: {len(filtrados)} | Arquivos rastreados: {len(stats_arqs)}\n"
        )
        for exp in filtrados:
            exp_resumo = {**exp, "ds_conteudo_texto": exp["ds_conteudo_texto"][:80] + "..."}
            print(json.dumps(exp_resumo, indent=2, ensure_ascii=False))
        return

    if not args.postgres_dsn:
        parser.error("Informe --postgres-dsn (ou defina POSTGRES_DSN) para conectar ao PostgreSQL.")

    gcs_uri_efetiva = None
    if not args.usar_local:
        gcs_uri_efetiva = args.gcs_uri or construir_gcs_uri_estruturada(
            bucket_name=args.gcs_bucket,
            data_ref=data_ref_str,
            tribunal=trib_norm,
        )

    # -------------------------------------------------------------------------
    # FASE 1: Prepare Run / Index Builder (Staging + Controle + Cache GCS)
    # -------------------------------------------------------------------------
    if args.worker_mode in ("prepare_run", "build_index"):
        preparar_execucao_staging_e_cache(
            conn_dsn=args.postgres_dsn,
            bucket_name=args.gcs_bucket,
            data_ref=data_ref_str,
            gcs_uri=gcs_uri_efetiva,
            tribunal=trib_norm,
            max_filtros_por_particao=args.max_filtros_por_particao,
            force_reprocess=args.force_reprocess,
            publicar_cache_gcs=not args.usar_local,
        )
        return

    # -------------------------------------------------------------------------
    # FASE 3: Finalize Partition (Validação + Índices + ATTACH PARTITION / Merge)
    # -------------------------------------------------------------------------
    if args.worker_mode == "finalize_partition":
        if args.index_cache_gcs_prefix and not args.usar_local:
            manifest = carregar_manifest_do_cache_gcs(args.index_cache_gcs_prefix)
            if manifest.get("skip_run"):
                print(
                    f"[Fase 3 - Finalize] SKIPPED conforme manifest ({args.index_cache_gcs_prefix}): "
                    f"{manifest.get('motivo', 'escopo já publicado')}."
                )
                return

        finalizar_particao_dia_postgres(
            conn_dsn=args.postgres_dsn,
            data_ref=data_ref_str,
            bucket_name=args.gcs_bucket,
            gcs_uri=gcs_uri_efetiva,
            tribunal=trib_norm,
            force_reprocess=args.force_reprocess,
            maintenance_work_mem=args.maintenance_work_mem,
            validar_completude_gcs=not args.usar_local,
        )
        return

    # -------------------------------------------------------------------------
    # FASE 2: Process Shard (Controle por Arquivo + Filtros S1..S5 + 4x COPY Staging)
    # -------------------------------------------------------------------------
    bucket_controle = "local" if args.usar_local else args.gcs_bucket
    manifest_cache: dict[str, Any] | None = None
    filtros_diretos_cache: FiltrosDiretos = criar_filtros_diretos_vazios()

    if not args.usar_local:
        bucket_limpo_cli = args.gcs_bucket.strip().removeprefix("gs://").strip("/")
        cache_prefix_efetivo = args.index_cache_gcs_prefix
        if not cache_prefix_efetivo:
            if args.allow_db_fallback:
                if args.task_count > 1:
                    raise RuntimeError(
                        "Fallback direto ao PostgreSQL (--allow-db-fallback) é proibido quando "
                        f"task-count={args.task_count} > 1 para evitar Thundering Herd. "
                        "Execute a Fase 1 (--worker-mode=prepare_run) para publicar o cache no GCS."
                    )
            else:
                # Auto-resolve o cache padrão da Fase 1 no GCS (evita fallback silencioso ao Postgres!)
                cache_prefix_efetivo = f"gs://{bucket_limpo_cli}/{_prefixo_cache_gcs(data_ref_str)}"

        if cache_prefix_efetivo:
            try:
                manifest_cache, filtros_diretos_cache = carregar_manifest_e_filtros_diretos_do_cache_gcs(
                    cache_prefix_efetivo
                )
            except Exception as exc:
                raise RuntimeError(
                    f"Cache de índices da Fase 1 não encontrado/legível em '{cache_prefix_efetivo}'. "
                    "Execute a Fase 1 (--worker-mode=prepare_run) antes de disparar os shards da Fase 2 "
                    "(ou use --allow-db-fallback apenas em debug com --task-count=1)."
                ) from exc

            if manifest_cache.get("skip_run"):
                print(
                    f"[Worker {args.task_index + 1}/{args.task_count}] SKIPPED conforme manifest "
                    f"(todos os arquivos de {data_ref_str} já publicados)."
                )
                return

    # Consulta controle de idempotência por arquivo antes de baixar qualquer JSON
    controle_arquivos = obter_arquivos_controlados_postgres(
        conn_dsn=args.postgres_dsn,
        data_ref_date=data_ref_date,
        bucket_name=bucket_controle,
        tribunal=trib_norm,
    )

    if gcs_uri_efetiva:
        print(f"[Worker {args.task_index + 1}/{args.task_count}] Buscando arquivos em: {gcs_uri_efetiva}")
        fonte_payloads = ler_payloads_json_do_gcs_paralelo(
            gcs_uri_efetiva,
            task_index=args.task_index,
            task_count=args.task_count,
            max_download_threads=args.max_download_threads,
            controle_por_blob=controle_arquivos,
        )
    else:
        fonte_payloads = ler_payloads_json_locais(
            args.local_path,
            task_index=args.task_index,
            task_count=args.task_count,
            controle_por_blob=controle_arquivos,
        )

    if manifest_cache is not None:
        particoes_blobs = manifest_cache.get("particoes_aho_blobs", [])
        bucket_cache = manifest_cache["bucket"]

        if 0 <= args.keyword_partition_index < len(particoes_blobs):
            particoes_blobs = [particoes_blobs[args.keyword_partition_index]]

        qtd_oab_dir, qtd_proc_dir = contar_filtros_diretos(filtros_diretos_cache)
        print(
            f"[Worker {args.task_index + 1}/{args.task_count}] [1/3] Índice S1..S5 carregado do GCS (Zero SELECT em filtros): "
            f"{qtd_oab_dir} OABs (S1/S3), {qtd_proc_dir} processos (S2) e "
            f"{len(particoes_blobs)} partição(ões) Aho-Corasick S4/S5 "
            f"({manifest_cache.get('total_filtros_ativos', 0)} filtros ativos totais)."
        )

        if len(particoes_blobs) == 0:
            registros_filtrados, total_lidos, stats_arquivos = filtrar_itens_em_memoria(
                fonte_payloads,
                filtros_diretos=filtros_diretos_cache,
                dt_disponibilizacao_iso=dt_iso,
            )
        elif len(particoes_blobs) == 1:
            particao_0 = carregar_particao_aho_do_cache_gcs(bucket_cache, particoes_blobs[0])
            registros_filtrados, total_lidos, stats_arquivos = filtrar_itens_em_memoria(
                fonte_payloads,
                filtros_diretos=filtros_diretos_cache,
                particao_aho_precompilada=particao_0,
                dt_disponibilizacao_iso=dt_iso,
            )
        else:
            registros_filtrados, total_lidos, stats_arquivos = filtrar_itens_com_multiplas_particoes_gcs(
                fonte_payloads,
                filtros_diretos_cache,
                bucket_cache,
                particoes_blobs,
                dt_disponibilizacao_iso=dt_iso,
            )
    else:
        # Apenas para --usar-local ou debug unitário explícito (--allow-db-fallback com task-count=1)
        filtros_diretos_local, filtros_texto_local = carregar_filtros_postgres(args.postgres_dsn)
        qtd_oab_dir, qtd_proc_dir = contar_filtros_diretos(filtros_diretos_local)
        particao_aho_local = construir_indice_filtros_aho_corasick(filtros_texto_local)
        print(
            f"[Worker {args.task_index + 1}/{args.task_count}] [1/3] Carregados do Postgres (modo local/debug): "
            f"{qtd_oab_dir} OABs (S1/S3), {qtd_proc_dir} processos (S2) e "
            f"{len(filtros_texto_local)} filtros Aho-Corasick (S4/S5)."
        )
        registros_filtrados, total_lidos, stats_arquivos = filtrar_itens_em_memoria(
            fonte_payloads,
            filtros_diretos=filtros_diretos_local,
            particao_aho_precompilada=particao_aho_local,
            dt_disponibilizacao_iso=dt_iso,
        )

    print(
        f"[Worker {args.task_index + 1}/{args.task_count}] [2/3] {len(stats_arquivos)} arquivo(s) processado(s) | "
        f"{total_lidos} publicações varridas -> {len(registros_filtrados)} expedientes selecionados."
    )

    edicoes_por_orgao_manifest = (
        manifest_cache.get("edicoes_por_orgao") if manifest_cache is not None else None
    )
    metricas = gravar_shard_staging_copy_postgres(
        conn_dsn=args.postgres_dsn,
        data_ref=data_ref_str,
        bucket_name=bucket_controle,
        registros_filtrados=registros_filtrados,
        stats_arquivos=stats_arquivos,
        task_index=args.task_index,
        edicoes_por_orgao=edicoes_por_orgao_manifest,
    )
    print(
        f"[Worker {args.task_index + 1}/{args.task_count}] [3/3] COPY em staging concluído: "
        f"{json.dumps(metricas, ensure_ascii=False)}"
    )


if __name__ == "__main__":
    main()
