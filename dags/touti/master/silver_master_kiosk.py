from datetime import datetime
from typing import Any

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

DAG_DIM_UNIDADES = "_internal__silver_unidades_conciliacao"
DAG_DIM_PRODUTO  = "_internal__silver_dim_produto"
DAG_DCADASTRO    = "_internal__elt_silver_dcadastro"
DAG_DLOGINS      = "_internal__elt_silver_dlogins"   # <<< NOVO (LOGIN)
DAG_DBT          = "_internal__silver_dbt"

with DAG(
    dag_id="master__silver_kiosk",
    description="Master Silver: dim_unidades + dim_produto + dcadastro + dlogins + dbt relfatos",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["master", "silver", "kiosk"],
    max_active_runs=1,
) as dag:

    start: Any = EmptyOperator(task_id="start")

    run_dcadastro: Any = TriggerDagRunOperator(
        task_id="trigger_silver_dcadastro",
        trigger_dag_id=DAG_DCADASTRO,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        conf={"triggered_by": "silver_master_kiosk"},
    )

    run_dlogins: Any = TriggerDagRunOperator(
        task_id="trigger_silver_dlogins",
        trigger_dag_id=DAG_DLOGINS,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        conf={"triggered_by": "silver_master_kiosk"},
    )

    run_dim_unidades: Any = TriggerDagRunOperator(
        task_id="trigger_silver_dim_unidades",
        trigger_dag_id=DAG_DIM_UNIDADES,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    run_dim_produto: Any = TriggerDagRunOperator(
        task_id="trigger_silver_dim_produto",
        trigger_dag_id=DAG_DIM_PRODUTO,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
    )

    run_silver_dbt: Any = TriggerDagRunOperator(
        task_id="trigger_silver_dbt",
        trigger_dag_id=DAG_DBT,
        wait_for_completion=True,
        poke_interval=30,
        reset_dag_run=True,
        conf={"triggered_by": "silver_master_kiosk"},
    )

    start >> [ run_dcadastro, run_dlogins, run_dim_unidades, run_dim_produto] >> run_silver_dbt
