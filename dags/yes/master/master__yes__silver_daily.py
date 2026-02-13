from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


with DAG(
    dag_id="master__yes__silver_daily",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["master", "yes", "silver"],
    is_paused_upon_creation=True,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    silver_dim_unidades = TriggerDagRunOperator(
        task_id="silver_dim_unidades",
        trigger_dag_id="_internal__silver_dim_unidades_yes",
        wait_for_completion=True,
        reset_dag_run=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    silver_dim_produtos = TriggerDagRunOperator(
        task_id="silver_dim_produtos",
        trigger_dag_id="_internal__silver_dim_produtos_yes",
        wait_for_completion=True,
        reset_dag_run=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    silver_fato_yes = TriggerDagRunOperator(
        task_id="silver_fato_yes",
        trigger_dag_id="_internal__silver_dbt_yes",
        wait_for_completion=True,
        reset_dag_run=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    start >> silver_dim_unidades >> silver_dim_produtos >> silver_fato_yes >> end
