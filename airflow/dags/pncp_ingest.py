"""
pncp_ingest.py - Ingestao BRONZE do pncp-analytics-pipeline.
Fonte: API publica de Consulta do PNCP.
Endpoint: GET https://pncp.gov.br/api/consulta/v1/contratacoes/publicacao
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
ENDPOINT = "/v1/contratacoes/publicacao"

MODALIDADES = {
    1: "Leilao - Eletronico",
    2: "Dialogo Competitivo",
    3: "Concurso",
    4: "Concorrencia - Eletronica",
    5: "Concorrencia - Presencial",
    6: "Pregao - Eletronico",
    7: "Pregao - Presencial",
    8: "Dispensa de Licitacao",
    9: "Inexigibilidade",
    12: "Credenciamento",
    13: "Leilao - Presencial",
}

DEFAULT_PAGE_SIZE = 50
REQUEST_DELAY_SECONDS = 0.34
DEFAULT_WINDOW_DAYS = 30
HTTP_TIMEOUT = 120
MAX_BODY_RETRIES = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("pncp_ingest")


@dataclass
class IngestionConfig:
    data_inicial: date
    data_final: date
    modalidades: list[int]
    uf: str | None = None
    output_dir: Path = field(default_factory=lambda: Path("./data/bronze"))
    page_size: int = DEFAULT_PAGE_SIZE
    window_days: int = DEFAULT_WINDOW_DAYS


def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        connect=5,
        read=5,
        status=5,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.headers.update({
        "accept": "application/json",
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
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


def fetch_page(session, data_ini, data_fim, modalidade, pagina, page_size, uf):
    """Busca uma pagina. Retorna o envelope JSON ou None (sem conteudo).

    Trata 204 e o bloqueio por taxa do WAF do PNCP ('Request Rejected'):
    ao detectar, faz um cooldown crescente e tenta de novo, em vez de
    desistir -- assim a coleta sobrevive ao rate limit e fica completa.
    """
    params = {
        "dataInicial": to_api_date(data_ini),
        "dataFinal": to_api_date(data_fim),
        "codigoModalidadeContratacao": modalidade,
        "pagina": pagina,
        "tamanhoPagina": page_size,
    }
    if uf:
        params["uf"] = uf

    max_attempts = 5
    for tentativa in range(1, max_attempts + 1):
        resp = session.get(f"{BASE_URL}{ENDPOINT}", params=params, timeout=HTTP_TIMEOUT)

        if resp.status_code == 204:
            return None
        resp.raise_for_status()

        texto = resp.text.strip()
        if not texto:
            return None

        # Bloqueio do WAF (pagina HTML) -> cooldown crescente e nova tentativa
        if texto.startswith("<") or "Request Rejected" in texto:
            espera = 30 * tentativa  # 30s, 60s, 90s, 120s, 150s
            logger.warning("  WAF bloqueou (rate limit) pagina %s - cooldown %ss (tentativa %s/%s)",
                           pagina, espera, tentativa, max_attempts)
            time.sleep(espera)
            continue

        try:
            return resp.json()
        except requests.exceptions.JSONDecodeError:
            logger.warning("  JSON invalido pagina %s (tentativa %s/%s); trecho=%r",
                           pagina, tentativa, max_attempts, texto[:120])
            time.sleep(5)
            continue

    logger.error("  WAF persistiu na pagina %s apos %s tentativas - pagina PERDIDA",
                 pagina, max_attempts)
    return None


def iter_records(session, data_ini, data_fim, modalidade, page_size, uf):
    pagina = 1
    total_paginas = 1
    while pagina <= total_paginas:
        envelope = fetch_page(session, data_ini, data_fim, modalidade, pagina, page_size, uf)
        time.sleep(REQUEST_DELAY_SECONDS)
        if envelope is None:
            return
        registros = envelope.get("data") or []
        total_paginas = int(envelope.get("totalPaginas") or 1)
        if not registros:
            return
        yield pagina, registros
        pagina += 1


def write_jsonl(records, output_dir, ingestion_date, modalidade, data_ini, data_fim, pagina, source_url):
    part_dir = (
        output_dir
        / "contratacoes_publicacao"
        / f"ingestion_date={ingestion_date}"
        / f"modalidade={modalidade}"
    )
    part_dir.mkdir(parents=True, exist_ok=True)
    fname = f"part-{to_api_date(data_ini)}-{to_api_date(data_fim)}-p{pagina:03d}.jsonl"
    fpath = part_dir / fname
    ingested_at = datetime.utcnow().isoformat() + "Z"
    with fpath.open("w", encoding="utf-8") as f:
        for rec in records:
            rec["_meta"] = {
                "_ingested_at": ingested_at,
                "_source_url": source_url,
                "_modalidade": modalidade,
                "_pagina": pagina,
                "_data_inicial": to_api_date(data_ini),
                "_data_final": to_api_date(data_fim),
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return fpath


def run_ingestion(config: IngestionConfig) -> dict:
    session = build_session()
    ingestion_date = date.today().isoformat()
    total_registros = 0
    total_arquivos = 0
    logger.info(
        "Iniciando ingestao | periodo=%s..%s | modalidades=%s | uf=%s",
        config.data_inicial, config.data_final, config.modalidades, config.uf or "TODAS",
    )
    for modalidade in config.modalidades:
        nome_mod = MODALIDADES.get(modalidade, "?")
        for win_ini, win_fim in date_windows(config.data_inicial, config.data_final, config.window_days):
            logger.info("Modalidade %s (%s) | janela %s..%s", modalidade, nome_mod, win_ini, win_fim)
            try:
                for pagina, registros in iter_records(session, win_ini, win_fim, modalidade, config.page_size, config.uf):
                    source_url = (
                        f"{BASE_URL}{ENDPOINT}?dataInicial={to_api_date(win_ini)}"
                        f"&dataFinal={to_api_date(win_fim)}"
                        f"&codigoModalidadeContratacao={modalidade}&pagina={pagina}"
                    )
                    fpath = write_jsonl(registros, config.output_dir, ingestion_date, modalidade, win_ini, win_fim, pagina, source_url)
                    total_registros += len(registros)
                    total_arquivos += 1
                    logger.info("  pagina %03d -> %d registros -> %s", pagina, len(registros), fpath.name)
            except requests.HTTPError as exc:
                logger.error("  Falha na janela %s..%s (modalidade %s): %s", win_ini, win_fim, modalidade, exc)
    relatorio = {
        "ingestion_date": ingestion_date,
        "total_registros": total_registros,
        "total_arquivos": total_arquivos,
        "modalidades": config.modalidades,
        "periodo": [config.data_inicial.isoformat(), config.data_final.isoformat()],
    }
    logger.info("Concluido | %d registros em %d arquivos", total_registros, total_arquivos)
    return relatorio


def parse_args() -> IngestionConfig:
    p = argparse.ArgumentParser(description="Ingestao Bronze - PNCP contratacoes/publicacao")
    p.add_argument("--data-inicial", required=True, help="AAAA-MM-DD")
    p.add_argument("--data-final", required=True, help="AAAA-MM-DD")
    p.add_argument("--modalidades", nargs="+", type=int, default=[6, 8])
    p.add_argument("--uf", default=None, help="Sigla da UF, ex: GO")
    p.add_argument("--output-dir", default="./data/bronze", type=Path)
    p.add_argument("--page-size", default=DEFAULT_PAGE_SIZE, type=int)
    p.add_argument("--window-days", default=DEFAULT_WINDOW_DAYS, type=int)
    args = p.parse_args()
    return IngestionConfig(
        data_inicial=datetime.strptime(args.data_inicial, "%Y-%m-%d").date(),
        data_final=datetime.strptime(args.data_final, "%Y-%m-%d").date(),
        modalidades=args.modalidades,
        uf=args.uf,
        output_dir=args.output_dir,
        page_size=args.page_size,
        window_days=args.window_days,
    )


if __name__ == "__main__":
    run_ingestion(parse_args())
