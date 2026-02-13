from datetime import datetime
from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import ShortCircuitOperator

DBT_DIR = "/usr/local/airflow/include/dbt_kiosk"
PROFILES_DIR = "/usr/local/airflow/include/dbt_kiosk/profiles"

def should_run_full():
    return Variable.get("RUN_DBT_FULL", default_var="false").lower() == "true"

DBT_RUN_DAILY = f"""
set -euo pipefail
dbt run \
  --project-dir {DBT_DIR} \
  --profiles-dir {PROFILES_DIR} \
  --target-path /tmp/dbt_target \
  --log-path /tmp/dbt_logs \
  --select +silverfatosaurus \
  --vars "mode: daily"
"""

DBT_TEST = f"""
set -euo pipefail
dbt test \
  --project-dir {DBT_DIR} \
  --profiles-dir {PROFILES_DIR} \
  --target-path /tmp/dbt_target \
  --log-path /tmp/dbt_logs \
  --select silverfatosaurus
"""

DBT_RUN_FULL = f"""
set -euo pipefail
dbt run \
  --project-dir {DBT_DIR} \
  --profiles-dir {PROFILES_DIR} \
  --target-path /tmp/dbt_target \
  --log-path /tmp/dbt_logs \
  --select +silverfatosaurus \
  --vars "mode: full" \
  --vars "full_start: 2000-01-01"
"""

with DAG(
    dag_id="_internal__silver_dbt",
    description="[INTERNAL] dbt - Silver (runs/tests/full gate)",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "dbt", "kiosk"],
    default_args={"owner": "airflow"},
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    start = EmptyOperator(task_id="start")

    dbt_run_daily = BashOperator(
        task_id="dbt_run_daily",
        bash_command=DBT_RUN_DAILY,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_TEST,
    )

    gate_full = ShortCircuitOperator(
        task_id="gate_full",
        python_callable=should_run_full,
    )

    dbt_run_full = BashOperator(
        task_id="dbt_run_full_optional",
        bash_command=DBT_RUN_FULL,
    )

    end = EmptyOperator(task_id="end")

    start >> dbt_run_daily >> dbt_test >> end
    start >> gate_full >> dbt_run_full >> end
