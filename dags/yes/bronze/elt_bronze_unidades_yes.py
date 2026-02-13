from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


# =========================
# Config (YES)
# =========================
PG_CONN_ID = "postgres_yes"
MSSQL_CONN_ID = "sqlserver_saurus_yescosmetics"

LOAD_MODE = "INCR"  # "FULL" (primeira carga) | "INCR" (diário)

CHUNK_FETCH = 20_000
CHUNK_INSERT = 10_000

BRAND = "YES"
SOURCE_SYSTEM = "saurus"

# PK/Watermark
WM_FIELD = "sys_dupdate"   # incremental field (timestamp) - melhor para UNIDADES

# Colunas no Postgres (ordem precisa bater com o SELECT do SQL Server)
COLUNAS_PG = [
    "brand",
    "source_system",
    "loj_idloja",
    "loj_doc",
    "loj_ie",
    "loj_im",
    "loj_xnome",
    "loj_fant",
    "loj_contato",
    "loj_cep",
    "loj_xlgr",
    "loj_nro",
    "loj_xcpl",
    "loj_xbairro",
    "loj_cmun",
    "loj_xmun",
    "loj_uf",
    "loj_cpais",
    "loj_xpais",
    "loj_fone",
    "loj_cnae",
    "loj_crt",
    "loj_email",
    "loj_site",
    "loj_infadic",
    "sys_idinsert",
    "sys_idupdate",
    "sys_dinsert",
    "sys_dupdate",
    "loj_indstatus",
]

# =========================
# SQL Server (Saurus)
# =========================
SQL_FULL = f"""
SELECT
  '{BRAND}' AS brand,
  '{SOURCE_SYSTEM}' AS source_system,
  loj_idLoja,
  loj_doc,
  loj_ie,
  loj_im,
  loj_xNome,
  loj_fant,
  loj_contato,
  loj_cep,
  loj_xLgr,
  loj_nro,
  loj_xCpl,
  loj_xBairro,
  loj_cMun,
  loj_xMun,
  loj_uf,
  loj_cPais,
  loj_xPais,
  loj_fone,
  loj_cnae,
  loj_crt,
  loj_email,
  loj_site,
  loj_infAdic,
  sys_idInsert,
  sys_idUpdate,
  sys_dInsert,
  sys_dUpdate,
  loj_indStatus
FROM dbo.tbLojaDados
ORDER BY loj_idLoja ASC;
"""

SQL_INCR = f"""
SELECT
  '{BRAND}' AS brand,
  '{SOURCE_SYSTEM}' AS source_system,
  loj_idLoja,
  loj_doc,
  loj_ie,
  loj_im,
  loj_xNome,
  loj_fant,
  loj_contato,
  loj_cep,
  loj_xLgr,
  loj_nro,
  loj_xCpl,
  loj_xBairro,
  loj_cMun,
  loj_xMun,
  loj_uf,
  loj_cPais,
  loj_xPais,
  loj_fone,
  loj_cnae,
  loj_crt,
  loj_email,
  loj_site,
  loj_infAdic,
  sys_idInsert,
  sys_idUpdate,
  sys_dInsert,
  sys_dUpdate,
  loj_indStatus
FROM dbo.tbLojaDados
WHERE sys_dUpdate > ?
ORDER BY sys_dUpdate ASC;
"""

# =========================
# Helpers
# =========================
def _get_pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)

def _get_watermark_from_bronze(pg: PostgresHook):
    # watermark por timestamp (sys_dupdate) - FILTRADO POR BRAND
    wm = pg.get_first(
        f"""
        SELECT COALESCE(MAX({WM_FIELD}), TIMESTAMP '1900-01-01')
        FROM elt_bronze.unidades_raw
        WHERE brand = %s;
        """,
        parameters=(BRAND,)
    )[0]
    return wm

def _upsert_tpl() -> str:
    # Atualiza tudo exceto PK composta
    set_cols = [c for c in COLUNAS_PG if c not in ("brand", "loj_idloja")]
    set_clause = ",\n            ".join([f"{c} = EXCLUDED.{c}" for c in set_cols])

    return f"""
    INSERT INTO elt_bronze.unidades_raw ({", ".join(COLUNAS_PG)})
    VALUES %s
    ON CONFLICT (brand, loj_idloja) DO UPDATE
        SET
            {set_clause}
    WHERE
      EXCLUDED.{WM_FIELD} >= elt_bronze.unidades_raw.{WM_FIELD};
    """

def preparar_full(**_):
    if LOAD_MODE == "FULL":
        _get_pg().run("TRUNCATE TABLE elt_bronze.unidades_raw;")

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
        print("🧱 FULL: carregando tudo do SQL Server (tbLojaDados)")
        mssql_cur.execute(SQL_FULL)
    else:
        wm = _get_watermark_from_bronze(pg)
        print(f"🧠 INCR: watermark (MAX {WM_FIELD} na bronze | brand={BRAND}) = {wm}")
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

    print(f"✅ Concluído | lidas={total_read} | upserted={total_upserted} | brand={BRAND}")

    # fecha
    mssql_cur.close()
    mssql_conn.close()
    pg_cur.close()
    pg_conn.close()


with DAG(
    dag_id="_internal__bronze_unidades_yes",
    description="[INTERNAL] YES Bronze - tbLojaDados FULL 1x e INCR por sys_dUpdate (watermark na bronze, sem staging/elt_controle)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "unidades", "yes"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t_preparar_full = PythonOperator(
        task_id="preparar_full",
        python_callable=preparar_full
    )

    t_extrair_carregar = PythonOperator(
        task_id="extrair_e_carregar",
        python_callable=extrair_e_carregar
    )

    t_preparar_full >> t_extrair_carregar
