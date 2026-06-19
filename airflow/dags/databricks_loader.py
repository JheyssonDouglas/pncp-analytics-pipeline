"""
databricks_loader.py - Carga Bronze no Databricks (parametrizada por dataset).
upload via Files API (REST) + COPY INTO guardando a linha JSON crua como STRING.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from urllib.parse import urlparse

import requests
from databricks import sql as dbsql

logger = logging.getLogger("databricks_loader")

CATALOG = "workspace"
BRONZE_SCHEMA = "bronze"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/landing"


def _env(name):
    val = os.environ.get(name)
    if not val:
        raise RuntimeError(f"Variavel de ambiente ausente: {name}")
    return val


def _server_hostname():
    return urlparse(_env("DATABRICKS_HOST")).netloc


def upload_to_volume(local_base_dir, ingestion_date, dataset="contratacoes_publicacao"):
    host = _env("DATABRICKS_HOST").rstrip("/")
    headers = {
        "Authorization": f"Bearer {_env('DATABRICKS_TOKEN')}",
        "Content-Type": "application/octet-stream",
    }
    local_partition = Path(local_base_dir) / dataset / f"ingestion_date={ingestion_date}"
    if not local_partition.exists():
        logger.warning("Nada para enviar: %s nao existe", local_partition)
        return 0
    files = sorted(local_partition.rglob("*.jsonl"))
    enviados = 0
    for fpath in files:
        rel = fpath.relative_to(Path(local_base_dir) / dataset)
        dest = f"{VOLUME_ROOT}/{dataset}/{rel.as_posix()}"
        url = f"{host}/api/2.0/fs/files{dest}"
        with fpath.open("rb") as fh:
            resp = requests.put(url, headers=headers, params={"overwrite": "true"},
                                data=fh, timeout=120)
        resp.raise_for_status()
        enviados += 1
        logger.info("Upload -> %s", dest)
    logger.info("Upload concluido: %d arquivos (%s)", enviados, dataset)
    return enviados


def copy_into_bronze(dataset="contratacoes_publicacao"):
    table_fqn = f"{CATALOG}.{BRONZE_SCHEMA}.{dataset}"
    volume_path = f"{VOLUME_ROOT}/{dataset}"
    create_stmt = f"""
        CREATE TABLE IF NOT EXISTS {table_fqn} (
            raw STRING,
            _loaded_at TIMESTAMP
        )
    """
    copy_stmt = f"""
        COPY INTO {table_fqn}
        FROM (
            SELECT value AS raw, current_timestamp() AS _loaded_at
            FROM '{volume_path}'
        )
        FILEFORMAT = TEXT
    """
    with dbsql.connect(
        server_hostname=_server_hostname(),
        http_path=_env("DATABRICKS_HTTP_PATH"),
        access_token=_env("DATABRICKS_TOKEN"),
    ) as conn:
        with conn.cursor() as cur:
            logger.info("Garantindo tabela %s", table_fqn)
            cur.execute(create_stmt)
            logger.info("Executando COPY INTO em %s", table_fqn)
            cur.execute(copy_stmt)
            logger.info("COPY INTO resultado: %s", cur.fetchall())
