from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


def testar_conexao_postgres():
    hook = PostgresHook(postgres_conn_id="postgres_touti")

    print("🔌 Criando conexão com Postgres via conn_id=postgres_touti...")
    conn = hook.get_conn()
    cursor = conn.cursor()

    # 1) Teste mega simples: SELECT 1
    cursor.execute("SELECT 1;")
    resultado = cursor.fetchone()
    print("✅ SELECT 1 retornou:", resultado)

    # 2) Ver qual DB e schema default estamos usando
    cursor.execute("SELECT current_database(), current_schema();")
    db, schema = cursor.fetchone()
    print(f"📍 Database atual: {db}, schema padrão: {schema}")

    cursor.close()
    conn.close()
    print("🔚 Conexão fechada com sucesso.")


with DAG(
    dag_id="_internal__test_postgres_connection",
    schedule=None,
    catchup=False,
    tags=["_internal", "test", "infra"],
    is_paused_upon_creation=True,
) as dag:

    testar = PythonOperator(
        task_id="testar_conexao_postgres",
        python_callable=testar_conexao_postgres,
    )
