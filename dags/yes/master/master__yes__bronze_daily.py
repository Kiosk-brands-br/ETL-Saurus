from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# =========================================================
# MASTER (YES) - Bronze
# =========================================================
DAG_UNIDADES = "_internal__bronze_unidades_yes"
DAG_PRODUTOS = "_internal__bronze_produtos_yes"
DAG_RELFATOS = "_internal__bronze_relfatos_yes"

with DAG(
    dag_id="master__bronze_yes",
    description="[MASTER] YES Bronze - orquestra unidades -> produtos -> relfatos",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["master", "bronze", "yes"],
    is_paused_upon_creation=True,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    t_unidades = TriggerDagRunOperator(
        task_id="run_bronze_unidades",
        trigger_dag_id=DAG_UNIDADES,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    t_produtos = TriggerDagRunOperator(
        task_id="run_bronze_produtos",
        trigger_dag_id=DAG_PRODUTOS,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    t_relfatos = TriggerDagRunOperator(
        task_id="run_bronze_relfatos",
        trigger_dag_id=DAG_RELFATOS,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    start >> t_unidades >> t_produtos >> t_relfatos >> end
