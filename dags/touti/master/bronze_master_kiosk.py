from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

DAG_UNIDADES  = "_internal__bronze_unidades"
DAG_PRODUTOS  = "_internal__bronze_produtos_dimensoes"
DAG_RELFATOS  = "_internal__bronze_relfatos"
DAG_CADASTRO  = "_internal__elt_bronze_cadastro_raw"  # <<< NOVO

with DAG(
    dag_id="master__bronze_kiosk",
    description="Master Bronze: unidades + produtos + cadastro + relfatos",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["master", "bronze", "kiosk"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    run_unidades = TriggerDagRunOperator(
        task_id="trigger_bronze_unidades",
        trigger_dag_id=DAG_UNIDADES,
        wait_for_completion=True,
        poke_interval=30,
        conf={"triggered_by": "bronze_master_kiosk"},
    )

    run_produtos = TriggerDagRunOperator(
        task_id="trigger_bronze_produtos",
        trigger_dag_id=DAG_PRODUTOS,
        wait_for_completion=True,
        poke_interval=30,
        conf={"triggered_by": "bronze_master_kiosk"},
    )

    run_cadastro = TriggerDagRunOperator(
        task_id="trigger_bronze_cadastro",
        trigger_dag_id=DAG_CADASTRO,
        wait_for_completion=True,
        poke_interval=30,
        conf={"triggered_by": "bronze_master_kiosk"},
        reset_dag_run=True,
    )

    run_relfatos = TriggerDagRunOperator(
        task_id="trigger_bronze_relfatos",
        trigger_dag_id=DAG_RELFATOS,
        wait_for_completion=True,
        poke_interval=30,
        conf={"triggered_by": "bronze_master_kiosk"},
    )

    end = EmptyOperator(task_id="end")

    # unidades, produtos e cadastro em paralelo; relfatos depois; fim
    start >> [run_unidades, run_produtos, run_cadastro] >> run_relfatos >> end
