from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

DBT_PROJECT_DIR = "/usr/local/airflow/include/dbt_kiosk"
DBT_PROFILES_DIR = "/usr/local/airflow/include/dbt_kiosk/profiles"
DBT_TARGET = "amavia"
DBT_SELECTOR = "tag:amavia"

PG_CONN_ID = "postgres_amavia"

PIPELINE_SILVER = "amavia__silver__dbt"
PIPELINE_BRONZE = "amavia__bronze__relfatos"

def _pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)

def iniciar_run_silver(**context):
    run_id = context["run_id"]
    pg = _pg()

    wm_in = pg.get_first(
        "select coalesce(last_watermark, '1900-01-01'::timestamp) "
        "from elt_controle.etl_watermarks where pipeline_name=%s",
        parameters=(PIPELINE_BRONZE,),
    )[0]

    pg.run(
        """
        insert into elt_controle.etl_runs_silver
          (run_id, pipeline_name, source_pipeline_name, started_at, status, watermark_in, notes)
        values
          (%s, %s, %s, now(), 'RUNNING', %s, %s)
        on conflict (run_id) do update
          set status='RUNNING', started_at=excluded.started_at, watermark_in=excluded.watermark_in, notes=excluded.notes;
        """,
        parameters=(run_id, PIPELINE_SILVER, PIPELINE_BRONZE, wm_in, f"DBT_SELECTOR={DBT_SELECTOR}"),
    )

def finalizar_run_silver_sucesso(**context):
    run_id = context["run_id"]
    pg = _pg()

    wm_out = pg.get_first(
        "select coalesce(last_watermark, '1900-01-01'::timestamp) "
        "from elt_controle.etl_watermarks where pipeline_name=%s",
        parameters=(PIPELINE_BRONZE,),
    )[0]

    # linhas afetadas aprox: tudo que foi carregado agora na silver (janela curta)
    rows_affected = pg.get_first(
        """
        select count(*)
        from elt_silver.silver_fato_amavia
        where loaded_at >= (now() - interval '30 minutes')
          and is_legado = 0;
        """
    )[0]

    pg.run(
        """
        update elt_controle.etl_runs_silver
        set status='SUCCESS',
            finished_at=now(),
            watermark_out=%s,
            rows_affected=%s
        where run_id=%s;
        """,
        parameters=(wm_out, rows_affected, run_id),
    )

def finalizar_run_silver_falha(context):
    run_id = context.get("run_id")
    if not run_id:
        return
    _pg().run(
        """
        update elt_controle.etl_runs_silver
        set status='FAILED',
            finished_at=now(),
            notes=coalesce(notes,'') || ' | Falha no dbt - ver logs.'
        where run_id=%s;
        """,
        parameters=(run_id,),
    )

with DAG(
    dag_id="_internal__silver_dbt_amavia",
    description="[INTERNAL] DBT Silver AMAVIA (run/test somente tag:amavia)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "dbt", "amavia"],
    max_active_runs=1,
    is_paused_upon_creation=True,
    on_failure_callback=finalizar_run_silver_falha,
) as dag:

    t_iniciar = PythonOperator(
        task_id="iniciar_run_silver",
        python_callable=iniciar_run_silver,
    )

    dbt_run = BashOperator(
        task_id="dbt_run_amavia",
        bash_command=f"""
        set -euo pipefail
        cd {DBT_PROJECT_DIR}
        dbt run -s {DBT_SELECTOR} --target {DBT_TARGET} --profiles-dir {DBT_PROFILES_DIR}
        """,
    )

    t_finalizar = PythonOperator(
        task_id="finalizar_run_silver_sucesso",
        python_callable=finalizar_run_silver_sucesso,
        trigger_rule="all_success",
    )

    t_iniciar >> dbt_run >> t_finalizar
