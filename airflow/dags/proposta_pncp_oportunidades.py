
"""

proposta_pncp_oportunidades.py

Snapshot diario (1h BRT, seg-dom) das contratacoes com proposta em aberto.

Endpoint /proposta, nacional, modalidade 6 (Pregao), dataFinal = hoje + 90 dias.

"""

from __future__ import annotations



from datetime import date, timedelta

from pathlib import Path



import pendulum

from airflow.decorators import dag, task



from pncp_ingest import IngestionConfig, run_proposta_ingestion

from databricks_loader import copy_into_bronze, upload_to_volume



LOCAL_BRONZE_DIR = "/opt/airflow/data/bronze"

DATASET = "contratacoes_proposta"

MODALIDADES = [6]          # Pregao Eletronico (competitivo)

HORIZONTE_DIAS = 90        # dataFinal = hoje + 90 dias



default_args = {"owner": "jheysson", "retries": 1}





@dag(

    dag_id="proposta_pncp_oportunidades",

    description="Snapshot diario (1h BRT, seg-sex) das contratacoes com proposta em aberto.",

    schedule="0 1 * * 1-7",                                  # 01:00 BRT, seg a dom

    start_date=pendulum.datetime(2026, 6, 1, tz="America/Sao_Paulo"),

    catchup=False,

    default_args=default_args,

    tags=["pncp", "proposta", "oportunidades"],

)

def proposta_pncp():



    @task

    def extract() -> str:

        config = IngestionConfig(

            data_final=date.today() + timedelta(days=HORIZONTE_DIAS),

            modalidades=MODALIDADES,

            uf=None,                       # nacional

            output_dir=Path(LOCAL_BRONZE_DIR),

        )

        report = run_proposta_ingestion(config)

        return report["ingestion_date"]



    @task

    def upload(ingestion_date: str) -> int:

        return upload_to_volume(LOCAL_BRONZE_DIR, ingestion_date, DATASET)



    @task

    def load(enviados: int) -> None:

        if enviados == 0:

            return

        copy_into_bronze(DATASET)



    load(upload(extract()))





proposta_pncp()

