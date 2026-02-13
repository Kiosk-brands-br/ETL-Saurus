from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

with DAG(
    dag_id="master__amavia__silver_daily",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # roda depois do bronze
    catchup=False,
    max_active_runs=1,
    tags=["master", "amavia", "silver"],
    is_paused_upon_creation=True,
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    silver_dim_unidades = TriggerDagRunOperator(
        task_id="silver_dim_unidades",
        trigger_dag_id="_internal__silver_unidades_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    silver_dim_produtos = TriggerDagRunOperator(
        task_id="silver_dim_produtos",
        trigger_dag_id="_internal__silver_dim_produtos_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    silver_dcadastro = TriggerDagRunOperator(
        task_id="silver_dcadastro",
        trigger_dag_id="_internal__elt_silver_dcadastro",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    silver_dlogins = TriggerDagRunOperator(
        task_id="silver_dlogins",
        trigger_dag_id="_internal__elt_silver_dlogins",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    silver_dbt = TriggerDagRunOperator(
        task_id="silver_dbt",
        trigger_dag_id="_internal__silver_dbt_amavia",
        wait_for_completion=True,
        reset_dag_run=True,
        allowed_states=["success"],
        failed_states=["failed"],
        poke_interval=30,
    )

    (
        start
        >> silver_dim_unidades
        >> silver_dim_produtos
        >> silver_dcadastro
        >> silver_dlogins
        >> silver_dbt
        >> end
    )
