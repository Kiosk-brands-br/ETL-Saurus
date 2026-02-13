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

PK = "cad_idcadastro"
WM_FIELD = "sys_idinsert"

COLUNAS = [
  "cad_idcadastro","cad_idloja","cad_idpagamento","cad_idrepresentante","cad_idgrupo",
  "cad_idregcadastro","cad_tpcadastro","cad_tpdoc",
  "cad_doc","cad_xnome","cad_fant","cad_contato","cad_site",
  "cad_cnae","cad_crt","cad_infadic",
  "cad_status","cad_indrevisao",
  "sys_idinsert","sys_idupdate","sys_dhinsert","sys_dhupdate",
  "cad_dtnascimento","cad_idplanocredito","cad_idplanodebito"
]

# =========================
# SQL Server
# =========================
SQL_FULL = f"""
SELECT
  cad_idCadastro      AS cad_idcadastro,
  cad_idLoja          AS cad_idloja,
  cad_idPagamento     AS cad_idpagamento,
  cad_idRepresentante AS cad_idrepresentante,
  cad_idGrupo         AS cad_idgrupo,
  cad_idRegCadastro   AS cad_idregcadastro,
  cad_tpCadastro      AS cad_tpcadastro,
  cad_tpDoc           AS cad_tpdoc,
  cad_doc             AS cad_doc,
  cad_xNome           AS cad_xnome,
  cad_fant            AS cad_fant,
  cad_contato         AS cad_contato,
  cad_site            AS cad_site,
  cad_cnae            AS cad_cnae,
  cad_crt             AS cad_crt,
  cad_infAdic         AS cad_infadic,
  cad_status          AS cad_status,
  cad_indRevisao      AS cad_indrevisao,
  sys_idInsert        AS sys_idinsert,
  sys_idUpdate        AS sys_idupdate,
  sys_dInsert         AS sys_dhinsert,
  sys_dUpdate         AS sys_dhupdate,
  cad_dtNascimento    AS cad_dtnascimento,
  cad_idPlanoCredito  AS cad_idplanocredito,
  cad_idPlanoDebito   AS cad_idplanodebito
FROM dbo.tbCadastroDados
ORDER BY {PK} ASC;
"""

SQL_INCR = f"""
SELECT
  cad_idCadastro      AS cad_idcadastro,
  cad_idLoja          AS cad_idloja,
  cad_idPagamento     AS cad_idpagamento,
  cad_idRepresentante AS cad_idrepresentante,
  cad_idGrupo         AS cad_idgrupo,
  cad_idRegCadastro   AS cad_idregcadastro,
  cad_tpCadastro      AS cad_tpcadastro,
  cad_tpDoc           AS cad_tpdoc,
  cad_doc             AS cad_doc,
  cad_xNome           AS cad_xnome,
  cad_fant            AS cad_fant,
  cad_contato         AS cad_contato,
  cad_site            AS cad_site,
  cad_cnae            AS cad_cnae,
  cad_crt             AS cad_crt,
  cad_infAdic         AS cad_infadic,
  cad_status          AS cad_status,
  cad_indRevisao      AS cad_indrevisao,
  sys_idInsert        AS sys_idinsert,
  sys_idUpdate        AS sys_idupdate,
  sys_dInsert         AS sys_dhinsert,
  sys_dUpdate         AS sys_dhupdate,
  cad_dtNascimento    AS cad_dtnascimento,
  cad_idPlanoCredito  AS cad_idplanocredito,
  cad_idPlanoDebito   AS cad_idplanodebito
FROM dbo.tbCadastroDados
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

    return f"""
    INSERT INTO elt_bronze.cadastro_raw ({", ".join(COLUNAS)})
    VALUES %s
    ON CONFLICT ({PK}) DO UPDATE
        SET
            {set_clause}
    WHERE
      COALESCE(EXCLUDED.{WM_FIELD}, 0) >= COALESCE(elt_bronze.cadastro_raw.{WM_FIELD}, 0);
    """

def _get_watermark_from_bronze(pg: PostgresHook) -> int:
    wm = pg.get_first(f"SELECT COALESCE(MAX({WM_FIELD}), 0) FROM elt_bronze.cadastro_raw;")[0]
    return int(wm)

def preparar_full(**_):
    if LOAD_MODE == "FULL":
        _get_pg().run("TRUNCATE TABLE elt_bronze.cadastro_raw;")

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
        print("🧱 FULL: carregando tudo do SQL Server (tbCadastroDados)")
        mssql_cur.execute(SQL_FULL)
    else:
        wm = _get_watermark_from_bronze(pg)
        print(f"🧠 INCR: watermark (MAX {WM_FIELD} na bronze cadastro) = {wm}")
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

    mssql_cur.close()
    mssql_conn.close()
    pg_cur.close()
    pg_conn.close()

with DAG(
    dag_id="_internal__bronze_cadastro_amavia",
    description="[INTERNAL] AMAVIA Bronze - tbCadastroDados FULL 1x e INCR por sys_idInsert",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "cadastro", "amavia"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t_preparar_full = PythonOperator(task_id="preparar_full", python_callable=preparar_full)
    t_extrair_carregar = PythonOperator(task_id="extrair_e_carregar", python_callable=extrair_e_carregar)

    t_preparar_full >> t_extrair_carregar
