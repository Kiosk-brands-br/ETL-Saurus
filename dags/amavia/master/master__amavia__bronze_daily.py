from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

with DAG(
    dag_id="master__amavia__bronze_daily",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["master", "amavia", "bronze"],
    is_paused_upon_creation=True,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    bronze_unidades = TriggerDagRunOperator(
        task_id="bronze_unidades",
        trigger_dag_id="_internal__bronze_unidades_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    bronze_cadastro = TriggerDagRunOperator(
        task_id="bronze_cadastro",
        trigger_dag_id="_internal__elt_bronze_cadastro_raw",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    bronze_produtos = TriggerDagRunOperator(
        task_id="bronze_produtos",
        trigger_dag_id="_internal__bronze_produtos_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    bronze_relfatos = TriggerDagRunOperator(
        task_id="bronze_relfatos",
        trigger_dag_id="_internal__bronze_relfatos_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    (
        start
        >> bronze_unidades
        >> bronze_cadastro
        >> bronze_produtos
        >> bronze_relfatos
        >> end
    )
