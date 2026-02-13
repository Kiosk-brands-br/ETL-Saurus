from datetime import datetime
import hashlib
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.odbc.hooks.odbc import OdbcHook
from psycopg2.extras import execute_batch, execute_values


CONN_SRC_SQLSERVER = "sqlserver_saurus"
CONN_TGT_PG = "postgres_elt_bronze"

SILVER_TABLE = "elt_silver.dlogins"
ALERT_TABLE = "elt_controle.alerts_dlogins"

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

def apply_missing_control_logins(cur, *, run_id: str, current_ids: list[int]):
    if not current_ids:
        return {"skipped": True, "present_marked": 0, "turned_missing": 0, "alerts_opened": 0}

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

    cur.execute(f"""
        WITH turned_missing AS (
          UPDATE {SILVER_TABLE} d
          SET src_is_present = FALSE,
              src_missing_since = COALESCE(d.src_missing_since, now())
          WHERE d.src_is_present = TRUE
            AND NOT EXISTS (SELECT 1 FROM temp_current_ids t WHERE t.id = d.cad_idlogin)
          RETURNING d.cad_idlogin AS pk_value, d.src_missing_since, d.src_last_seen_at
        ),
        inserted_alerts AS (
          INSERT INTO {ALERT_TABLE} (
            pk_value, first_missing_at, last_seen_at, detected_run_id, details
          )
          SELECT
            turned_missing.pk_value,
            turned_missing.src_missing_since,
            turned_missing.src_last_seen_at,
            %s,
            jsonb_build_object('rule', 'stopped_coming_from_source')
          FROM turned_missing
          ON CONFLICT DO NOTHING
          RETURNING 1
        )
        SELECT
          (SELECT COUNT(*) FROM turned_missing) AS turned_missing_count,
          (SELECT COUNT(*) FROM inserted_alerts) AS alerts_opened_count;
    """, (run_id,))

    turned_missing_count, alerts_opened_count = cur.fetchone()

    return {
        "skipped": False,
        "present_marked": int(present_marked),
        "turned_missing": int(turned_missing_count),
        "alerts_opened": int(alerts_opened_count),
    }


with DAG(
    dag_id="_internal__elt_silver_dlogins",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["silver", "login", "security"],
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
            return {"rows": 0, "missing_control": {"skipped": True, "reason": "no_data_from_source"}}

        # normaliza
        df.columns = [c.lower() for c in df.columns]

        # datetime -> NaT (se inválido)
        for c in DATETIME_COLS:
            df[c] = pd.to_datetime(df[c], errors="coerce")

        df["cad_login"]    = df["cad_login"].fillna("")
        df["cad_senha"]    = df["cad_senha"].fillna("")
        df["cad_lembrete"] = df["cad_lembrete"].fillna("")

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
        run_id = context.get("run_id") or "manual_run"

        # BLINDAGEM (evita NaT virar 'NaT'::timestamp no Postgres)
        rows = []
        for tup in df_out.itertuples(index=False, name=None):
            rows.append(tuple(_to_py_or_none(v) for v in tup))

        conn = tgt.get_conn()
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                execute_batch(cur, UPSERT_SQL, rows, page_size=5000)
                ctrl = apply_missing_control_logins(cur, run_id=run_id, current_ids=current_ids)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        nat_counts = {c: int(df_out[c].isna().sum()) for c in DATETIME_COLS}
        return {"rows": int(len(rows)), "nat_counts": nat_counts, "missing_control": ctrl}

    load_logins_to_silver()
