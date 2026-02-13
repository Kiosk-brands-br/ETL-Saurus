from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# =========================
# Config (AMAVIA)
# =========================
PG_CONN_ID = "postgres_amavia"
MSSQL_CONN_ID = "sqlserver_saurus_amavia"

LOAD_MODE = "INCR"  # "FULL" (primeira carga) | "INCR" (diário)

CHUNK_FETCH = 20_000
CHUNK_INSERT = 10_000

PK = "pro_idproduto"
WM_FIELD = "sys_idinsert"  # incremental field (conforme você definiu)

COLUNAS = [
    "pro_idproduto",
    "pro_idprodutopai",
    "pro_idloja",
    "pro_idsubcategoria",
    "pro_idmarca",
    "pro_idncm",
    "pro_idmedida",
    "pro_idpagamento",
    "pro_idcomissao",
    "pro_idregproduto",
    "pro_tpitem",
    "pro_origem",
    "pro_descproduto",
    "pro_descvariacao",
    "pro_tpbalanca",
    "pro_dval",
    "pro_infadic",
    "pro_status",
    "pro_cprodanp",
    "pro_descanp",
    "pro_combpbio",
    "pro_combindimport",
    "pro_combcuforig",
    "pro_combporig",
    "pro_combadrem",
    "pro_pglp",
    "pro_pgnn",
    "pro_pgni",
    "pro_codif",
    "pro_pesobruto",
    "pro_pesoliquido",
    "sys_idinsert",
    "sys_idupdate",
    "sys_dinsert",
    "sys_dupdate",
    "pro_dimensaoaltura",
    "pro_dimensaoprofundidade",
    "pro_dimensaolargura",
]

# =========================
# SQL Server
# =========================
SQL_FULL = f"""
SELECT {", ".join(COLUNAS)}
FROM dbo.tbProdutoDados
ORDER BY {PK} ASC;
"""

SQL_INCR = f"""
SELECT {", ".join(COLUNAS)}
FROM dbo.tbProdutoDados
WHERE sys_idInsert > ?
ORDER BY sys_idInsert ASC;
"""

# =========================
# Helpers
# =========================
def _get_pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)

def _upsert_tpl() -> str:
    set_cols = [c for c in COLUNAS if c != PK]
    set_clause = ",\n            ".join([f"{c} = EXCLUDED.{c}" for c in set_cols])

    # COALESCE aqui evita erro se sys_idinsert vier NULL (raro, mas acontece em bases antigas)
    return f"""
    INSERT INTO elt_bronze.produtos_raw ({", ".join(COLUNAS)})
    VALUES %s
    ON CONFLICT ({PK}) DO UPDATE
        SET
            {set_clause}
    WHERE
      COALESCE(EXCLUDED.{WM_FIELD}, 0) >= COALESCE(elt_bronze.produtos_raw.{WM_FIELD}, 0);
    """

def _get_watermark_from_bronze(pg: PostgresHook) -> int:
    wm = pg.get_first(f"SELECT COALESCE(MAX({WM_FIELD}), 0) FROM elt_bronze.produtos_raw;")[0]
    return int(wm)

def preparar_full(**_):
    if LOAD_MODE == "FULL":
        _get_pg().run("TRUNCATE TABLE elt_bronze.produtos_raw;")

def extrair_e_carregar(**_):
    from psycopg2.extras import execute_values

    pg = _get_pg()

    # MSSQL
    mssql = OdbcHook(odbc_conn_id=MSSQL_CONN_ID, driver="ODBC Driver 17 for SQL Server")
    mssql_conn = mssql.get_conn()
    mssql_cur = mssql_conn.cursor()
    mssql_cur.arraysize = CHUNK_FETCH

    # Postgres
    pg_conn = pg.get_conn()
    pg_cur = pg_conn.cursor()

    total_read = 0
    total_upserted = 0
    upsert = _upsert_tpl()

    if LOAD_MODE == "FULL":
        print("🧱 FULL: carregando tudo do SQL Server")
        mssql_cur.execute(SQL_FULL)
    else:
        wm = _get_watermark_from_bronze(pg)
        print(f"🧠 INCR: watermark (MAX {WM_FIELD} na bronze) = {wm}")
        mssql_cur.execute(SQL_INCR, (wm,))

    while True:
        rows = mssql_cur.fetchmany(CHUNK_FETCH)
        if not rows:
            break

        total_read += len(rows)

        for i in range(0, len(rows), CHUNK_INSERT):
            batch = rows[i : i + CHUNK_INSERT]
            execute_values(pg_cur, upsert, batch, page_size=len(batch))
            total_upserted += len(batch)

        pg_conn.commit()

    print(f"✅ Concluído | lidas={total_read} | upserted={total_upserted}")

    # fecha
    mssql_cur.close()
    mssql_conn.close()
    pg_cur.close()
    pg_conn.close()

with DAG(
    dag_id="_internal__bronze_produtos_amavia",
    description="[INTERNAL] AMAVIA Bronze - tbProdutoDados FULL 1x e INCR por sys_idInsert (sem staging / sem elt_controle)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "produtos", "amavia"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t_preparar_full = PythonOperator(task_id="preparar_full", python_callable=preparar_full)
    t_extrair_carregar = PythonOperator(task_id="extrair_e_carregar", python_callable=extrair_e_carregar)

    t_preparar_full >> t_extrair_carregar
