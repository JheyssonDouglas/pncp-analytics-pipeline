"""
databricks_loader.py
Carga Bronze no Databricks:
  - upload de JSONL para Volume UC via Files API (REST, so com requests)
  - COPY INTO na Delta Table guardando a linha JSON crua como STRING (schema-on-read)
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
BRONZE_TABLE = "contratacoes_publicacao"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/landing"
DATASET_SUBPATH = "contratacoes_publicacao"


def _env(name):
    val = os.environ.get(name)
    if not val:
        raise RuntimeError(f"Variavel de ambiente ausente: {name}")
    return val


def _server_hostname():
    return urlparse(_env("DATABRICKS_HOST")).netloc


def upload_to_volume(local_base_dir, ingestion_date):
    """Sobe os JSONL locais para o Volume UC usando a Files API (REST)."""
    host = _env("DATABRICKS_HOST").rstrip("/")
    headers = {
        "Authorization": f"Bearer {_env('DATABRICKS_TOKEN')}",
        "Content-Type": "application/octet-stream",
    }
    local_partition = Path(local_base_dir) / DATASET_SUBPATH / f"ingestion_date={ingestion_date}"
    if not local_partition.exists():
        logger.warning("Nada para enviar: %s nao existe", local_partition)
        return 0

    files = sorted(local_partition.rglob("*.jsonl"))
    enviados = 0
    for fpath in files:
        rel = fpath.relative_to(Path(local_base_dir) / DATASET_SUBPATH)
        dest = f"{VOLUME_ROOT}/{DATASET_SUBPATH}/{rel.as_posix()}"
        url = f"{host}/api/2.0/fs/files{dest}"
        with fpath.open("rb") as fh:
            resp = requests.put(url, headers=headers, params={"overwrite": "true"},
                                data=fh, timeout=120)
        resp.raise_for_status()
        enviados += 1
        logger.info("Upload -> %s", dest)
    logger.info("Upload concluido: %d arquivos", enviados)
    return enviados


def copy_into_bronze():
    """Garante a tabela Bronze (raw STRING) e roda COPY INTO idempotente.

    Bronze guarda a linha JSON crua como texto -> a Silver faz o parse.
    Isso evita o DELTA_FAILED_TO_MERGE_FIELDS com campos aninhados nulos
    (ex.: orgaoSubRogado), que quebram a inferencia automatica de schema.
    """
    table_fqn = f"{CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLE}"
    volume_path = f"{VOLUME_ROOT}/{DATASET_SUBPATH}"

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
            logger.info("Garantindo tabela %s (raw STRING)", table_fqn)
            cur.execute(create_stmt)
            logger.info("Executando COPY INTO em %s", table_fqn)
            cur.execute(copy_stmt)
            logger.info("COPY INTO resultado: %s", cur.fetchall())
