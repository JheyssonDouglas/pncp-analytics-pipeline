"""
bronze_pncp_contratacoes.py
DAG Bronze do PNCP: extract (API) -> upload (Volume UC) -> load (COPY INTO -> Delta).
"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from airflow.decorators import dag, task

from pncp_ingest import IngestionConfig, run_ingestion
from databricks_loader import copy_into_bronze, upload_to_volume

LOCAL_BRONZE_DIR = "/opt/airflow/data/bronze"
MODALIDADES = [6, 8]
UF = "GO"
# Janela fixa para validacao end-to-end (depois trocamos pelo data_interval do schedule)
DATA_INICIAL = date(2024, 1, 1)
DATA_FINAL = date(2024, 1, 31)

default_args = {"owner": "jheysson", "retries": 1}


@dag(
    dag_id="bronze_pncp_contratacoes",
    description="Ingestao Bronze das contratacoes do PNCP (API -> Volume -> Delta)",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["pncp", "bronze"],
)
def bronze_pncp():

    @task
    def extract() -> str:
        config = IngestionConfig(
            data_inicial=DATA_INICIAL,
            data_final=DATA_FINAL,
            modalidades=MODALIDADES,
            uf=UF,
            output_dir=Path(LOCAL_BRONZE_DIR),
        )
        report = run_ingestion(config)
        return report["ingestion_date"]

    @task
    def upload(ingestion_date: str) -> int:
        return upload_to_volume(LOCAL_BRONZE_DIR, ingestion_date)

    @task
    def load(enviados: int) -> None:
        if enviados == 0:
            return
        copy_into_bronze()

    load(upload(extract()))


bronze_pncp()
