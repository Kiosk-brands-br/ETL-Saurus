from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook

SQL_TESTE = """
SELECT TOP 5 *
FROM dbo.relFatos;
"""

def testar_sqlserver_relFatos():
    hook = OdbcHook(
        odbc_conn_id="sqlserver_saurus",
        driver="ODBC Driver 17 for SQL Server",
    )

    # Debug: se existir, mostra a connection string montada pelo hook
    try:
        print(f"🔍 odbc_connection_string: {hook.odbc_connection_string!r}")
    except Exception as e:
        print(f"ℹ️ Não consegui ler hook.odbc_connection_string: {e!r}")

    conn = hook.get_conn()
    cur = conn.cursor()

    cur.execute(SQL_TESTE)
    rows = cur.fetchall()

    print(f"✅ Conexão OK com SQL Server. Linhas retornadas: {len(rows)}")
    for i, r in enumerate(rows, start=1):
        print(f"🔹 Linha {i}: {r}")

    cur.close()
    conn.close()

with DAG(
    dag_id="_internal__test_sqlserver_relfatos",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "test", "infra"],
    is_paused_upon_creation=True,
) as dag:

    testar = PythonOperator(
        task_id="testar_sqlserver_relFatos",
        python_callable=testar_sqlserver_relFatos,
    )
