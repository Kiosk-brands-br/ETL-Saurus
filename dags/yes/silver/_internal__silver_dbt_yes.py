from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.errors import UndefinedTable

DBT_PROJECT_DIR = "/usr/local/airflow/include/dbt_kiosk"
DBT_PROFILES_DIR = "/usr/local/airflow/include/dbt_kiosk/profiles"

DBT_TARGET = "yes"
DBT_SELECTOR = "tag:yes"

PG_CONN_ID = "postgres_yes"

PIPELINE_SILVER = "yes__silver__silver_fato_yes"
PIPELINE_BRONZE = "yes__bronze__relfatos"


def _pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def _dbg_conn(pg: PostgresHook):
    r = pg.get_first("select current_database(), current_user, inet_server_addr(), inet_server_port();")
    print(f"DEBUG_CONN -> db={r[0]} user={r[1]} host={r[2]} port={r[3]}")


def _get_wm_bronze(pg: PostgresHook) -> tuple[datetime, str]:
    """
    Retorna (watermark, note_extra)
    note_extra vazio quando ok.
    """
    try:
        row = pg.get_first(
            """
            select coalesce(last_watermark, '1900-01-01'::timestamp)
            from elt_controle.etl_watermarks
            where pipeline_name=%s
            """,
            parameters=(PIPELINE_BRONZE,),
        )
        wm = row[0] if row and row[0] is not None else datetime(1900, 1, 1)
        return wm, ""
    except UndefinedTable:
        # Se cair aqui, você está em um DB que não tem a tabela, ou schema diferente.
        return datetime(1900, 1, 1), "WARN: elt_controle.etl_watermarks não existe neste DB."
    except Exception as e:
        return datetime(1900, 1, 1), f"WARN: falha ao ler watermark bronze: {e}"


def iniciar_run_silver(**context):
    run_id = context["run_id"]
    pg = _pg()

    _dbg_conn(pg)

    wm_in, note = _get_wm_bronze(pg)

    notes = f"DBT_SELECTOR={DBT_SELECTOR}"
    if note:
        notes = notes + " | " + note

    pg.run(
        """
        insert into elt_controle.etl_runs_silver
          (run_id, pipeline_name, source_pipeline_name, started_at, status, watermark_in, notes)
        values
          (%s, %s, %s, now(), 'RUNNING', %s, %s)
        on conflict (run_id) do update
          set status='RUNNING',
              started_at=excluded.started_at,
              watermark_in=excluded.watermark_in,
              notes=excluded.notes;
        """,
        parameters=(run_id, PIPELINE_SILVER, PIPELINE_BRONZE, wm_in, notes),
    )


def finalizar_run_silver_sucesso(**context):
    run_id = context["run_id"]
    pg = _pg()

    _dbg_conn(pg)

    wm_out, note = _get_wm_bronze(pg)

    rows_affected = pg.get_first(
        """
        select count(*)
        from elt_silver.silver_fato_yes
        where loaded_at >= (now() - interval '30 minutes')
          and is_legado = 0;
        """
    )[0]

    # mantém o notes anterior e só anexa warning se tiver
    if note:
        pg.run(
            """
            update elt_controle.etl_runs_silver
            set notes = coalesce(notes,'') || ' | ' || %s
            where run_id=%s;
            """,
            parameters=(note, run_id),
        )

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


default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="_internal__silver_dbt_yes",
    description="[INTERNAL] DBT Silver YES (run somente tag:yes)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "dbt", "yes"],
    max_active_runs=1,
    is_paused_upon_creation=True,
    on_failure_callback=finalizar_run_silver_falha,
) as dag:

    t_iniciar = PythonOperator(
        task_id="iniciar_run_silver",
        python_callable=iniciar_run_silver,
    )

    dbt_run = BashOperator(
        task_id="dbt_run_yes",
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
