from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

PIPELINE_NAME = "amavia__bronze__unidades"

PG_CONN_ID = "postgres_amavia"
MSSQL_CONN_ID = "sqlserver_saurus_amavia"

LOAD_MODE = "INCR"  # FULL (primeira carga) | INCR (diário)

CHUNK_FETCH = 20_000
CHUNK_INSERT = 10_000
SAFE_DAYS = 7  # janela de segurança do incremental

TGT_SCHEMA = "elt_bronze"
TGT_TABLE = "unidades_raw"

COLS = [
    "loj_idloja",
    "loj_doc","loj_ie","loj_im",
    "loj_xnome","loj_fant","loj_contato",
    "loj_cep","loj_xlgr","loj_nro","loj_xcpl","loj_xbairro",
    "loj_cmun","loj_xmun","loj_uf",
    "loj_cpais","loj_xpais",
    "loj_fone","loj_cnae","loj_crt",
    "loj_email","loj_site","loj_infadic",
    "sys_idinsert","sys_idupdate",
    "sys_dinsert","sys_dupdate",
    "loj_indstatus",
]

SQL_FULL = f"""
SELECT
  {", ".join(COLS)}
FROM dbo.tbLojaDados
ORDER BY sys_dUpdate ASC;
"""

SQL_INCR = f"""
SELECT
  {", ".join(COLS)}
FROM dbo.tbLojaDados
WHERE sys_dUpdate >= ?
ORDER BY sys_dUpdate ASC;
"""

SQL_NOW = "SELECT GETDATE();"


def _pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def _ensure_table():
    ddl = f"""
    CREATE SCHEMA IF NOT EXISTS {TGT_SCHEMA};

    CREATE TABLE IF NOT EXISTS {TGT_SCHEMA}.{TGT_TABLE} (
      loj_idloja      integer PRIMARY KEY,

      loj_doc         varchar(28),
      loj_ie          varchar(30) NOT NULL,
      loj_im          varchar(30),

      loj_xnome       varchar(120) NOT NULL,
      loj_fant        varchar(120) NOT NULL,
      loj_contato     varchar(120),

      loj_cep         varchar(16) NOT NULL,
      loj_xlgr        varchar(120) NOT NULL,
      loj_nro         varchar(120) NOT NULL,
      loj_xcpl        varchar(120),
      loj_xbairro     varchar(120),

      loj_cmun        integer NOT NULL,
      loj_xmun        varchar(120) NOT NULL,
      loj_uf          varchar(4)   NOT NULL,

      loj_cpais       integer NOT NULL,
      loj_xpais       varchar(120) NOT NULL,

      loj_fone        varchar(60),
      loj_cnae        integer,
      loj_crt         integer NOT NULL,

      loj_email       varchar(600),
      loj_site        varchar(120),
      loj_infadic     varchar(500),

      sys_idinsert    integer,
      sys_idupdate    integer,

      sys_dinsert     timestamp NOT NULL,
      sys_dupdate     timestamp NOT NULL,

      loj_indstatus   integer NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_unidades_raw_sys_dupdate
      ON {TGT_SCHEMA}.{TGT_TABLE} (sys_dupdate);
    """
    _pg().run(ddl)


def _get_watermark() -> datetime:
    wm = _pg().get_first(f"SELECT MAX(sys_dupdate) FROM {TGT_SCHEMA}.{TGT_TABLE};")[0]
    return wm or datetime(1900, 1, 1)


def load_unidades():
    _ensure_table()

    pg = _pg()
    pg_conn = pg.get_conn()
    pg_cur = pg_conn.cursor()

    mssql = OdbcHook(odbc_conn_id=MSSQL_CONN_ID, driver="ODBC Driver 17 for SQL Server")
    ms_conn = mssql.get_conn()
    ms_cur = ms_conn.cursor()
    ms_cur.arraysize = CHUNK_FETCH

    # UPSERT: atualiza se sys_dupdate for mais novo
    pk = "loj_idloja"
    set_cols = [c for c in COLS if c != pk]
    set_clause = ",\n  ".join([f"{c}=EXCLUDED.{c}" for c in set_cols])

    upsert_sql = f"""
    INSERT INTO {TGT_SCHEMA}.{TGT_TABLE} ({", ".join(COLS)})
    VALUES %s
    ON CONFLICT ({pk}) DO UPDATE SET
      {set_clause}
    WHERE
      COALESCE(EXCLUDED.sys_dupdate, '1900-01-01'::timestamp)
      > COALESCE({TGT_SCHEMA}.{TGT_TABLE}.sys_dupdate, '1900-01-01'::timestamp);
    """

    total = 0

    if LOAD_MODE == "FULL":
        ms_cur.execute(SQL_FULL)
        print("🧱 FULL: carregando tudo de dbo.tbLojaDados")
    else:
        wm_in = _get_watermark()
        wm_safe = wm_in - timedelta(days=SAFE_DAYS)
        dt_upper = mssql.get_first(SQL_NOW)[0]
        print(f"🧠 INCR: watermark={wm_in} safe={wm_safe} upper={dt_upper}")

        # fecha janela no upper (evita “corrida” durante carga)
        ms_cur.execute(
            f"""
            SELECT {", ".join(COLS)}
            FROM dbo.tbLojaDados
            WHERE sys_dUpdate >= ?
              AND sys_dUpdate <  ?
            ORDER BY sys_dUpdate ASC;
            """,
            (wm_safe, dt_upper)
        )

    while True:
        rows = ms_cur.fetchmany(CHUNK_FETCH)
        if not rows:
            break

        for i in range(0, len(rows), CHUNK_INSERT):
            batch = rows[i:i+CHUNK_INSERT]
            execute_values(pg_cur, upsert_sql, batch, page_size=len(batch))
        pg_conn.commit()

        total += len(rows)
        print(f"✅ upsert parcial: {total} linhas processadas")

    ms_cur.close()
    ms_conn.close()
    pg_cur.close()
    pg_conn.close()

    print(f"🏁 concluído: {total} linhas")


with DAG(
    dag_id="_internal__bronze_unidades_amavia",
    description="[INTERNAL] AMAVIA Bronze - tbLojaDados FULL 1x e INCR por sys_dUpdate (sem staging / sem elt_controle)",
    start_date=datetime(2026, 1, 1),
    schedule=None,   # depois você troca pra diário
    catchup=False,
    max_active_runs=1,
    tags=["_internal", "bronze", "amavia", "unidades"],
    is_paused_upon_creation=True,
) as dag:
    t = PythonOperator(task_id="load_unidades", python_callable=load_unidades)
