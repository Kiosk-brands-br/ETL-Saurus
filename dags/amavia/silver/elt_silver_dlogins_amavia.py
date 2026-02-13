from __future__ import annotations

from datetime import datetime
import hashlib
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.odbc.hooks.odbc import OdbcHook
from psycopg2.extras import execute_batch, execute_values

# =========================
# CONEXÕES (AMAVIA)
# =========================
CONN_SRC_SQLSERVER = "sqlserver_saurus_amavia"
CONN_TGT_PG = "postgres_amavia"

SILVER_TABLE = "elt_silver.dlogins"

# =========================
# PARAM (SLA)
# =========================
# Desativa (src_is_present=false) se não for visto há X dias
MISSING_AFTER_DAYS = 7

SQL_SRC = """
SELECT
  cad_idLogin     AS cad_idlogin,
  cad_idCadastro  AS cad_idcadastro,
  cad_login       AS cad_login,
  cad_senha       AS cad_senha,
  cad_lembrete    AS cad_lembrete,
  sys_idInsert    AS sys_idinsert,
  sys_idUpdate    AS sys_idupdate,
  sys_dInsert     AS sys_dhinsert,
  sys_dUpdate     AS sys_dhupdate
FROM dbo.tbCadastroLogins
"""

WRITE_COLS = [
  "cad_idlogin",
  "cad_idcadastro",
  "cad_login",
  "cad_lembrete",
  "password_hash",
  "hash_alg",
  "sys_idinsert",
  "sys_idupdate",
  "sys_dhinsert",
  "sys_dhupdate",
]

DATETIME_COLS = ["sys_dhinsert", "sys_dhupdate"]

UPSERT_SQL = f"""
INSERT INTO {SILVER_TABLE} (
  {",".join(WRITE_COLS)}
) VALUES (
  {",".join(["%s"] * len(WRITE_COLS))}
)
ON CONFLICT (cad_idlogin) DO UPDATE SET
  cad_idcadastro = EXCLUDED.cad_idcadastro,
  cad_login      = EXCLUDED.cad_login,
  cad_lembrete   = EXCLUDED.cad_lembrete,
  password_hash  = EXCLUDED.password_hash,
  hash_alg       = EXCLUDED.hash_alg,
  sys_idinsert   = EXCLUDED.sys_idinsert,
  sys_idupdate   = EXCLUDED.sys_idupdate,
  sys_dhinsert   = EXCLUDED.sys_dhinsert,
  sys_dhupdate   = EXCLUDED.sys_dhupdate,
  _silver_loaded_at = now();
"""

def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()

def _to_py_or_none(x):
    if x is None:
        return None
    if isinstance(x, str) and x.strip().lower() == "nat":
        return None
    if pd.isna(x):
        return None
    if isinstance(x, pd.Timestamp):
        return x.to_pydatetime()
    return x

def apply_presence_sla_logins(cur, *, current_ids: list[int], missing_after_days: int):
    """
    - Marca como PRESENTE apenas os IDs vistos nesta carga.
    - Desativa (src_is_present=false) apenas por SLA:
        last_seen_at < now() - X days
      (não depende de "inventário completo", então serve para incremental)
    """
    present_marked = 0

    if current_ids:
        cur.execute("DROP TABLE IF EXISTS temp_current_ids;")
        cur.execute("CREATE TEMP TABLE temp_current_ids (id INT PRIMARY KEY) ON COMMIT DROP;")

        execute_values(
            cur,
            "INSERT INTO temp_current_ids (id) VALUES %s ON CONFLICT DO NOTHING",
            [(int(x),) for x in current_ids],
            page_size=10000
        )

        cur.execute(f"""
            UPDATE {SILVER_TABLE} d
            SET src_is_present = TRUE,
                src_last_seen_at = now(),
                src_missing_since = NULL
            FROM temp_current_ids t
            WHERE d.cad_idlogin = t.id;
        """)
        present_marked = cur.rowcount

    # Expira somente por SLA (sem falso positivo de incremental)
    cur.execute(f"""
        UPDATE {SILVER_TABLE} d
        SET src_is_present = FALSE,
            src_missing_since = COALESCE(d.src_missing_since, now())
        WHERE d.src_is_present = TRUE
          AND d.src_last_seen_at IS NOT NULL
          AND d.src_last_seen_at < (now() - interval '{int(missing_after_days)} days');
    """)
    turned_missing = cur.rowcount

    return {
        "present_marked": int(present_marked),
        "turned_missing": int(turned_missing),
        "missing_after_days": int(missing_after_days),
    }

with DAG(
    dag_id="_internal__silver_dlogins_amavia",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "amavia", "dlogins", "security"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    @task
    def load_logins_to_silver(**context):
        src = OdbcHook(
            odbc_conn_id=CONN_SRC_SQLSERVER,
            driver="ODBC Driver 17 for SQL Server",
        )
        tgt = PostgresHook(postgres_conn_id=CONN_TGT_PG)

        df = src.get_pandas_df(SQL_SRC)

        if df.empty:
            # Se não veio nada do SQL Server, NÃO expira nada (evita desativação por falha de extração)
            return {"rows": 0, "presence": {"skipped": True, "reason": "no_data_from_source"}}

        df.columns = [c.lower() for c in df.columns]

        for c in DATETIME_COLS:
            df[c] = pd.to_datetime(df[c], errors="coerce")

        df["cad_login"]    = df["cad_login"].fillna("")
        df["cad_senha"]    = df["cad_senha"].fillna("")
        df["cad_lembrete"] = df["cad_lembrete"].fillna("")

        # hash (não grava senha em claro)
        df["password_hash"] = (df["cad_login"] + ":" + df["cad_senha"]).map(sha256_hex)
        df["hash_alg"] = "sha256"

        df_out = df[[
            "cad_idlogin",
            "cad_idcadastro",
            "cad_login",
            "cad_lembrete",
            "password_hash",
            "hash_alg",
            "sys_idinsert",
            "sys_idupdate",
            "sys_dhinsert",
            "sys_dhupdate",
        ]]

        current_ids = df_out["cad_idlogin"].dropna().astype(int).tolist()

        rows = []
        for tup in df_out.itertuples(index=False, name=None):
            rows.append(tuple(_to_py_or_none(v) for v in tup))

        conn = tgt.get_conn()
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                # 1) UPSERT
                execute_batch(cur, UPSERT_SQL, rows, page_size=5000)

                # 2) PRESENÇA por SLA (seguro para incremental)
                presence = apply_presence_sla_logins(
                    cur,
                    current_ids=current_ids,
                    missing_after_days=MISSING_AFTER_DAYS,
                )

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        nat_counts = {c: int(df_out[c].isna().sum()) for c in DATETIME_COLS}
        return {"rows": int(len(rows)), "nat_counts": nat_counts, "presence": presence}

    load_logins_to_silver()
