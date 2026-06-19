"""
pncp_ingest.py - Coletor resiliente do PNCP (camada BRONZE).
Suporta dois endpoints da API de Consulta:
  - /v1/contratacoes/publicacao  (historico, por janela de datas)
  - /v1/contratacoes/proposta    (propostas em aberto, por dataFinal)
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Iterator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://pncp.gov.br/api/consulta"
ENDPOINT_PUBLICACAO = "/v1/contratacoes/publicacao"
ENDPOINT_PROPOSTA = "/v1/contratacoes/proposta"

MODALIDADES = {
    1: "Leilao - Eletronico", 2: "Dialogo Competitivo", 3: "Concurso",
    4: "Concorrencia - Eletronica", 5: "Concorrencia - Presencial",
    6: "Pregao - Eletronico", 7: "Pregao - Presencial",
    8: "Dispensa de Licitacao", 9: "Inexigibilidade",
    12: "Credenciamento", 13: "Leilao - Presencial",
}

DEFAULT_PAGE_SIZE = 50
REQUEST_DELAY_SECONDS = 0.34
DEFAULT_WINDOW_DAYS = 30
HTTP_TIMEOUT = 120
MAX_ATTEMPTS = 8

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("pncp_ingest")


@dataclass
class IngestionConfig:
    data_final: date
    modalidades: list[int]
    data_inicial: date | None = None
    uf: str | None = None
    output_dir: Path = field(default_factory=lambda: Path("./data/bronze"))
    page_size: int = DEFAULT_PAGE_SIZE
    window_days: int = DEFAULT_WINDOW_DAYS


def build_session() -> requests.Session:
    session = requests.Session()
    # status=0: nao deixa o adapter estourar em 500/502/503/504 - quem trata
    # esses casos (com cooldown paciente) e o fetch_page. Aqui so retry de rede.
    retry = Retry(
        total=3, connect=3, read=3, status=0,
        backoff_factor=1.0,
        allowed_methods=frozenset(["GET"]),
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({
        "accept": "application/json",
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    })
    return session


def to_api_date(d: date) -> str:
    return d.strftime("%Y%m%d")


def date_windows(start: date, end: date, window_days: int) -> Iterator[tuple[date, date]]:
    cursor = start
    step = timedelta(days=window_days - 1)
    while cursor <= end:
        win_end = min(cursor + step, end)
        yield cursor, win_end
        cursor = win_end + timedelta(days=1)


def fetch_page(session, endpoint, params):
    """Busca uma pagina de qualquer endpoint. Resiliente a 204, corpo vazio,
    erro de rede, HTTP 5xx (servidor sobrecarregado) e bloqueio do WAF -
    todos com cooldown crescente. Retorna None se a pagina nao vier."""
    for tentativa in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = session.get(f"{BASE_URL}{endpoint}", params=params, timeout=HTTP_TIMEOUT)
        except requests.exceptions.RequestException as exc:
            espera = 30 * tentativa
            logger.warning("  Erro de rede (%s) - cooldown %ss (tentativa %s/%s)",
                           type(exc).__name__, espera, tentativa, MAX_ATTEMPTS)
            time.sleep(espera)
            continue

        if resp.status_code == 204:
            return None

        if resp.status_code >= 500:
            espera = 30 * tentativa
            logger.warning("  HTTP %s (servidor sobrecarregado) - cooldown %ss (tentativa %s/%s)",
                           resp.status_code, espera, tentativa, MAX_ATTEMPTS)
            time.sleep(espera)
            continue

        if resp.status_code >= 400:
            logger.warning("  HTTP %s - abortando pagina", resp.status_code)
            return None

        texto = resp.text.strip()
        if not texto:
            return None

        if texto.startswith("<") or "Request Rejected" in texto:
            espera = 30 * tentativa
            logger.warning("  WAF bloqueou (rate limit) - cooldown %ss (tentativa %s/%s)",
                           espera, tentativa, MAX_ATTEMPTS)
            time.sleep(espera)
            continue

        try:
            return resp.json()
        except requests.exceptions.JSONDecodeError:
            logger.warning("  JSON invalido (tentativa %s/%s); trecho=%r",
                           tentativa, MAX_ATTEMPTS, texto[:120])
            time.sleep(5)
            continue

    logger.error("  Falha persistente apos %s tentativas - pagina perdida", MAX_ATTEMPTS)
    return None


def iter_records(session, endpoint, base_params, page_size):
    pagina = 1
    total_paginas = 1
    while pagina <= total_paginas:
        params = dict(base_params, pagina=pagina, tamanhoPagina=page_size)
        envelope = fetch_page(session, endpoint, params)
        time.sleep(REQUEST_DELAY_SECONDS)
        if envelope is None:
            return
        registros = envelope.get("data") or []
        total_paginas = int(envelope.get("totalPaginas") or 1)
        if not registros:
            return
        yield pagina, registros
        pagina += 1


def _write_page(records, output_dir, dataset, ingestion_date, modalidade, sufixo, pagina, source_url):
    part_dir = (
        Path(output_dir) / dataset
        / f"ingestion_date={ingestion_date}" / f"modalidade={modalidade}"
    )
    part_dir.mkdir(parents=True, exist_ok=True)
    fpath = part_dir / f"part-{sufixo}-p{pagina:03d}.jsonl"
    ingested_at = datetime.utcnow().isoformat() + "Z"
    with fpath.open("w", encoding="utf-8") as f:
        for rec in records:
            rec["_meta"] = {
                "_ingested_at": ingested_at, "_source_url": source_url,
                "_modalidade": modalidade, "_pagina": pagina,
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return fpath


def run_ingestion(config: IngestionConfig) -> dict:
    """Historico: endpoint /publicacao, por janela de datas."""
    session = build_session()
    ingestion_date = date.today().isoformat()
    dataset = "contratacoes_publicacao"
    total_registros = total_arquivos = 0
    logger.info("Ingestao PUBLICACAO | %s..%s | modalidades=%s | uf=%s",
                config.data_inicial, config.data_final, config.modalidades, config.uf or "TODAS")

    for modalidade in config.modalidades:
        for win_ini, win_fim in date_windows(config.data_inicial, config.data_final, config.window_days):
            logger.info("Modalidade %s | janela %s..%s", modalidade, win_ini, win_fim)
            base_params = {
                "dataInicial": to_api_date(win_ini),
                "dataFinal": to_api_date(win_fim),
                "codigoModalidadeContratacao": modalidade,
            }
            if config.uf:
                base_params["uf"] = config.uf
            sufixo = f"{to_api_date(win_ini)}-{to_api_date(win_fim)}"
            for pagina, registros in iter_records(session, ENDPOINT_PUBLICACAO, base_params, config.page_size):
                src = f"{BASE_URL}{ENDPOINT_PUBLICACAO}?{base_params}&pagina={pagina}"
                fpath = _write_page(registros, config.output_dir, dataset, ingestion_date,
                                    modalidade, sufixo, pagina, src)
                total_registros += len(registros)
                total_arquivos += 1
                logger.info("  pagina %03d -> %d registros -> %s", pagina, len(registros), fpath.name)

    logger.info("Concluido | %d registros em %d arquivos", total_registros, total_arquivos)
    return {"ingestion_date": ingestion_date, "total_registros": total_registros,
            "total_arquivos": total_arquivos}


def run_proposta_ingestion(config: IngestionConfig) -> dict:
    """Oportunidades: endpoint /proposta, por dataFinal (propostas em aberto)."""
    session = build_session()
    ingestion_date = date.today().isoformat()
    dataset = "contratacoes_proposta"
    data_final = config.data_final
    total_registros = total_arquivos = 0
    logger.info("Ingestao PROPOSTA | dataFinal=%s | modalidades=%s | uf=%s",
                data_final, config.modalidades, config.uf or "TODAS")

    for modalidade in config.modalidades:
        logger.info("Modalidade %s | dataFinal %s", modalidade, data_final)
        base_params = {
            "dataFinal": to_api_date(data_final),
            "codigoModalidadeContratacao": modalidade,
        }
        if config.uf:
            base_params["uf"] = config.uf
        sufixo = to_api_date(data_final)
        for pagina, registros in iter_records(session, ENDPOINT_PROPOSTA, base_params, config.page_size):
            src = f"{BASE_URL}{ENDPOINT_PROPOSTA}?{base_params}&pagina={pagina}"
            fpath = _write_page(registros, config.output_dir, dataset, ingestion_date,
                                modalidade, sufixo, pagina, src)
            total_registros += len(registros)
            total_arquivos += 1
            logger.info("  pagina %03d -> %d registros -> %s", pagina, len(registros), fpath.name)

    logger.info("Concluido | %d registros em %d arquivos", total_registros, total_arquivos)
    return {"ingestion_date": ingestion_date, "total_registros": total_registros,
            "total_arquivos": total_arquivos}


def parse_args() -> IngestionConfig:
    p = argparse.ArgumentParser(description="Ingestao Bronze - PNCP publicacao")
    p.add_argument("--data-inicial", required=True)
    p.add_argument("--data-final", required=True)
    p.add_argument("--modalidades", nargs="+", type=int, default=[6, 8])
    p.add_argument("--uf", default=None)
    p.add_argument("--output-dir", default="./data/bronze", type=Path)
    p.add_argument("--page-size", default=DEFAULT_PAGE_SIZE, type=int)
    p.add_argument("--window-days", default=DEFAULT_WINDOW_DAYS, type=int)
    a = p.parse_args()
    return IngestionConfig(
        data_inicial=datetime.strptime(a.data_inicial, "%Y-%m-%d").date(),
        data_final=datetime.strptime(a.data_final, "%Y-%m-%d").date(),
        modalidades=a.modalidades, uf=a.uf, output_dir=a.output_dir,
        page_size=a.page_size, window_days=a.window_days,
    )


if __name__ == "__main__":
    run_ingestion(parse_args())
