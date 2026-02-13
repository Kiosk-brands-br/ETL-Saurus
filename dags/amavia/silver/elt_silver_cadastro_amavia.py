from __future__ import annotations

from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch, execute_values

# AMAVIA
CONN_PG = "postgres_amavia"
BRONZE_TABLE = "elt_bronze.cadastro_raw"
SILVER_TABLE = "elt_silver.dcadastro"

COLS = [
    "cad_idcadastro", "cad_idloja", "cad_idpagamento", "cad_idrepresentante", "cad_idgrupo",
    "cad_idregcadastro", "cad_tpcadastro", "cad_tpdoc",
    "cad_doc", "cad_xnome", "cad_fant", "cad_contato", "cad_site",
    "cad_cnae", "cad_crt", "cad_infadic",
    "cad_status", "cad_indrevisao",
    "sys_idinsert", "sys_idupdate", "sys_dhinsert", "sys_dhupdate",
    "cad_dtnascimento", "cad_idplanocredito", "cad_idplanodebito"
]

DATETIME_COLS = ["sys_dhinsert", "sys_dhupdate", "cad_dtnascimento"]

UPSERT_SQL = f"""
INSERT INTO {SILVER_TABLE} (
  {",".join(COLS)}
) VALUES (
  {",".join(["%s"] * len(COLS))}
)
ON CONFLICT (cad_idcadastro) DO UPDATE SET
  cad_idloja = EXCLUDED.cad_idloja,
  cad_idpagamento = EXCLUDED.cad_idpagamento,
  cad_idrepresentante = EXCLUDED.cad_idrepresentante,
  cad_idgrupo = EXCLUDED.cad_idgrupo,
  cad_idregcadastro = EXCLUDED.cad_idregcadastro,
  cad_tpcadastro = EXCLUDED.cad_tpcadastro,
  cad_tpdoc = EXCLUDED.cad_tpdoc,
  cad_doc = EXCLUDED.cad_doc,
  cad_xnome = EXCLUDED.cad_xnome,
  cad_fant = EXCLUDED.cad_fant,
  cad_contato = EXCLUDED.cad_contato,
  cad_site = EXCLUDED.cad_site,
  cad_cnae = EXCLUDED.cad_cnae,
  cad_crt = EXCLUDED.cad_crt,
  cad_infadic = EXCLUDED.cad_infadic,
  cad_status = EXCLUDED.cad_status,
  cad_indrevisao = EXCLUDED.cad_indrevisao,
  sys_idinsert = EXCLUDED.sys_idinsert,
  sys_idupdate = EXCLUDED.sys_idupdate,
  sys_dhinsert = EXCLUDED.sys_dhinsert,
  sys_dhupdate = EXCLUDED.sys_dhupdate,
  cad_dtnascimento = EXCLUDED.cad_dtnascimento,
  cad_idplanocredito = EXCLUDED.cad_idplanocredito,
  cad_idplanodebito = EXCLUDED.cad_idplanodebito,
  _silver_loaded_at = now();
"""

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

def apply_missing_control(cur, *, run_id: str, target_table: str, pk_col: str, current_ids: list[int]):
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

    # 1) present
    cur.execute(f"""
        UPDATE {target_table} d
        SET src_is_present = TRUE,
            src_last_seen_at = now(),
            src_missing_since = NULL
        FROM temp_current_ids t
        WHERE d.{pk_col} = t.id;
    """)
    present_marked = cur.rowcount

    # 2) missing + 3) alertas (só transição)
    cur.execute(f"""
        WITH turned_missing AS (
          UPDATE {target_table} d
          SET src_is_present = FALSE,
              src_missing_since = COALESCE(d.src_missing_since, now())
          WHERE d.src_is_present = TRUE
            AND NOT EXISTS (SELECT 1 FROM temp_current_ids t WHERE t.id = d.{pk_col})
          RETURNING d.{pk_col} AS pk_value, d.src_missing_since, d.src_last_seen_at
        ),
        inserted_alerts AS (
          INSERT INTO elt_controle.alerts_cadastro (
            source_system, target_table, pk_name, pk_value,
            first_missing_at, last_seen_at, detected_run_id, details
          )
          SELECT
            'saurus',
            %s,
            %s,
            turned_missing.pk_value::text,
            turned_missing.src_missing_since,
            turned_missing.src_last_seen_at,
            %s,
            jsonb_build_object('rule', 'stopped_coming_from_source')
          FROM turned_missing
          WHERE NOT EXISTS (
            SELECT 1
            FROM elt_controle.alerts_cadastro a
            WHERE a.target_table = %s
              AND a.pk_value = turned_missing.pk_value::text
              AND a.is_resolved = FALSE
          )
          RETURNING 1
        )
        SELECT
          (SELECT COUNT(*) FROM turned_missing) AS turned_missing_count,
          (SELECT COUNT(*) FROM inserted_alerts) AS alerts_opened_count;
    """, (target_table, pk_col, run_id, target_table))

    turned_missing_count, alerts_opened_count = cur.fetchone()
    return {
        "skipped": False,
        "present_marked": int(present_marked),
        "turned_missing": int(turned_missing_count),
        "alerts_opened": int(alerts_opened_count),
    }

with DAG(
    dag_id="_internal__silver_dcadastro_amavia",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "amavia", "dcadastro"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    @task
    def upsert_bronze_to_silver(**context):
        pg = PostgresHook(postgres_conn_id=CONN_PG)

        # 0) watermark da silver
        wm = pg.get_first(f"SELECT COALESCE(MAX(sys_idinsert), 0) FROM {SILVER_TABLE};")[0]
        wm = int(wm or 0)

        # 1) pega só o delta da bronze (incremental real)
        df_delta = pg.get_pandas_df(
            f"SELECT {','.join(COLS)} FROM {BRONZE_TABLE} WHERE sys_idinsert > {wm};"
        )

        # 2) pega só os IDs atuais (leve) para controle “sumiu”
        df_ids = pg.get_pandas_df(f"SELECT cad_idcadastro FROM {BRONZE_TABLE};")

        if df_ids.empty:
            return {"rows_upserted": 0, "missing_control": {"skipped": True, "reason": "bronze_empty"}}

        current_ids = df_ids["cad_idcadastro"].dropna().astype(int).tolist()
        run_id = context.get("run_id") or "manual_run"

        # se não tem delta, ainda assim aplica missing control
        conn = pg.get_conn()
        conn.autocommit = False
        try:
            with conn.cursor() as cur:

                rows_upserted = 0
                nat_counts = {c: 0 for c in DATETIME_COLS}

                if not df_delta.empty:
                    df_delta.columns = [c.lower() for c in df_delta.columns]
                    df_delta = df_delta[COLS]

                    for c in DATETIME_COLS:
                        df_delta[c] = pd.to_datetime(df_delta[c], errors="coerce")
                    nat_counts = {c: int(df_delta[c].isna().sum()) for c in DATETIME_COLS}

                    rows = []
                    for tup in df_delta.itertuples(index=False, name=None):
                        rows.append(tuple(_to_py_or_none(v) for v in tup))

                    execute_batch(cur, UPSERT_SQL, rows, page_size=5000)
                    rows_upserted = len(rows)

                ctrl = apply_missing_control(
                    cur,
                    run_id=run_id,
                    target_table=SILVER_TABLE,
                    pk_col="cad_idcadastro",
                    current_ids=current_ids,
                )

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        return {
            "watermark_before": wm,
            "rows_upserted": int(rows_upserted),
            "nat_counts_delta": nat_counts,
            "missing_control": ctrl,
        }

    upsert_bronze_to_silver()
