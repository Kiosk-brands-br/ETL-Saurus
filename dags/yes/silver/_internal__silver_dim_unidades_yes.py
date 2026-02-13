from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch

# ======================================================
# CONEXÕES
# ======================================================
DW_CONN_ID = "postgres_yes"              # seu DW (database postgres_yes)
CHEFE_CONN_ID = "postgres_yes_lucas"     # DB do chefe (database yes_db)

# ======================================================
# TABELAS
# ======================================================
CHEFE_UNI_TABLE = "public.unidades_yes"

BRONZE_SCHEMA = "elt_bronze"
BRONZE_TABLE  = f"{BRONZE_SCHEMA}.unidades_raw"

STAGE_SCHEMA = "elt_stage"
STAGE_CHEFE  = f"{STAGE_SCHEMA}.unidades_yes_chefe_stage"
STAGE_SAURUS = f"{STAGE_SCHEMA}.unidades_yes_saurus_stage"

SILVER_SCHEMA = "elt_silver"
SILVER_DIM    = f"{SILVER_SCHEMA}.dim_unidades"

BRAND = "YES"
SOURCE_SYSTEM_SAURUS = "saurus"
SOURCE_SYSTEM_LEGADO = "legado_chefe"

# ======================================================
# MODO
# ======================================================
# SEED: carrega do chefe (uma vez, se quiser)
# INCR: incremental do SAURUS pela bronze + inativação de sumidos
MODE = "INCR"  # "SEED" | "INCR"

SAFE_DAYS = 7  # janela de segurança para reprocessar no incremental

# ======================================================
# SQL HELPERS
# ======================================================
BIGINT_MIN = -(2**63)
BIGINT_MAX = (2**63) - 1

SAFE_BIGINT_SQL = f"""
CASE
  WHEN {{col}} ~ '^-?\\d+$' AND ({{col}}::numeric BETWEEN {BIGINT_MIN} AND {BIGINT_MAX})
    THEN {{col}}::bigint
  ELSE NULL
END
"""

SAFE_INT_SQL = """
CASE
  WHEN {col} ~ '^-?\\d+$' AND ({col}::numeric BETWEEN -2147483648 AND 2147483647)
    THEN {col}::int
  ELSE NULL
END
"""

# ======================================================
# ESTRUTURAS
# ======================================================
def garantir_estruturas():
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    dw.run(f"CREATE SCHEMA IF NOT EXISTS {STAGE_SCHEMA};")
    dw.run(f"CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA};")

    # staging CHEFE (TEXT)
    dw.run(f"""
    CREATE TABLE IF NOT EXISTS {STAGE_CHEFE} (
      loj_idloja     text,
      loj_ie         text,
      loj_im         text,
      loj_xnome      text,
      loj_fant       text,
      loj_contato    text,
      loj_cep        text,
      loj_xlgr       text,
      loj_nro        text,
      loj_xcpl       text,
      loj_xbairro    text,
      loj_cmun       text,
      loj_xmun       text,
      loj_uf         text,
      loj_cpais      text,
      loj_xpais      text,
      loj_fone       text,
      loj_cnae       text,
      loj_crt        text,
      loj_email      text,
      loj_site       text,
      loj_infadic    text,
      sys_idinsert   text,
      sys_idupdate   text,
      sys_dinsert    text,
      sys_dupdate    text,
      loj_indstatus  text,
      loj_doc        text,
      loaded_at      timestamp without time zone default now()
    );
    """)

    # staging SAURUS (TEXT)
    dw.run(f"""
    CREATE TABLE IF NOT EXISTS {STAGE_SAURUS} (
      loj_idloja     text,
      loj_ie         text,
      loj_im         text,
      loj_xnome      text,
      loj_fant       text,
      loj_contato    text,
      loj_cep        text,
      loj_xlgr       text,
      loj_nro        text,
      loj_xcpl       text,
      loj_xbairro    text,
      loj_cmun       text,
      loj_xmun       text,
      loj_uf         text,
      loj_cpais      text,
      loj_xpais      text,
      loj_fone       text,
      loj_cnae       text,
      loj_crt        text,
      loj_email      text,
      loj_site       text,
      loj_infadic    text,
      sys_idinsert   text,
      sys_idupdate   text,
      sys_dinsert    text,
      sys_dupdate    text,
      loj_indstatus  text,
      loj_doc        text,
      loaded_at      timestamp without time zone default now()
    );
    """)

    # dim (não destrói se já existe)
    dw.run(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_DIM} (
      loj_idloja     bigint PRIMARY KEY,
      loj_ie         text,
      loj_im         text,
      loj_xnome      text,
      loj_fant       text,
      loj_contato    text,
      loj_cep        text,
      loj_xlgr       text,
      loj_nro        text,
      loj_xcpl       text,
      loj_xbairro    text,
      loj_cmun       bigint,
      loj_xmun       text,
      loj_uf         text,
      loj_cpais      bigint,
      loj_xpais      text,
      loj_fone       text,
      loj_cnae       bigint,
      loj_crt        bigint,
      loj_email      text,
      loj_site       text,
      loj_infadic    text,
      sys_idinsert   bigint,
      sys_idupdate   bigint,
      sys_dinsert    timestamp without time zone,
      sys_dupdate    timestamp without time zone,
      loj_indstatus  integer,
      loj_doc        text,
      brand          text,
      source_system  text,
      is_legado      boolean not null default false,
      last_seen_at   timestamp without time zone,
      loaded_at      timestamp without time zone not null default now()
    );
    """)

def truncate_stages():
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    dw.run(f"TRUNCATE TABLE {STAGE_CHEFE};")
    dw.run(f"TRUNCATE TABLE {STAGE_SAURUS};")

# ======================================================
# WATERMARK (para INCR SAURUS)
# ======================================================
def _get_watermark_saurus(dw: PostgresHook) -> datetime | None:
    row = dw.get_first(
        f"""
        SELECT MAX(COALESCE(sys_dupdate, sys_dinsert))::timestamp
        FROM {SILVER_DIM}
        WHERE brand=%s AND source_system=%s
        """,
        parameters=(BRAND, SOURCE_SYSTEM_SAURUS),
    )
    return row[0] if row and row[0] is not None else None

# ======================================================
# SEED (CHEFE) - opcional
# ======================================================
def seed_chefe_to_dim():
    if MODE != "SEED":
        print("ℹ️ MODE != SEED, pulando seed_chefe_to_dim.")
        return

    chefe = PostgresHook(postgres_conn_id=CHEFE_CONN_ID)
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)

    select_sql = f"""
      SELECT
        u.loj_idloja::text, u.loj_ie::text, u.loj_im::text, u.loj_xnome::text,
        u.loj_fant::text, u.loj_contato::text, u.loj_cep::text, u.loj_xlgr::text,
        u.loj_nro::text, u.loj_xcpl::text, u.loj_xbairro::text, u.loj_cmun::text,
        u.loj_xmun::text, u.loj_uf::text, u.loj_cpais::text, u.loj_xpais::text,
        u.loj_fone::text, u.loj_cnae::text, u.loj_crt::text, u.loj_email::text,
        u.loj_site::text, u.loj_infadic::text, u.sys_idinsert::text, u.sys_idupdate::text,
        u.sys_dinsert::text, u.sys_dupdate::text, u.loj_indstatus::text, u.loj_doc::text
      FROM {CHEFE_UNI_TABLE} u
      ORDER BY u.loj_idloja;
    """

    src_conn = chefe.get_conn()
    dst_conn = dw.get_conn()

    insert_stage = f"""
      INSERT INTO {STAGE_CHEFE} (
        loj_idloja, loj_ie, loj_im, loj_xnome, loj_fant, loj_contato,
        loj_cep, loj_xlgr, loj_nro, loj_xcpl, loj_xbairro,
        loj_cmun, loj_xmun, loj_uf, loj_cpais, loj_xpais,
        loj_fone, loj_cnae, loj_crt, loj_email, loj_site, loj_infadic,
        sys_idinsert, sys_idupdate, sys_dinsert, sys_dupdate, loj_indstatus, loj_doc,
        loaded_at
      )
      VALUES (%s,%s,%s,%s,%s,%s,
              %s,%s,%s,%s,%s,
              %s,%s,%s,%s,%s,
              %s,%s,%s,%s,%s,%s,
              %s,%s,%s,%s,%s,%s,
              now());
    """

    with src_conn.cursor(name="cur_unidades_chefe") as cur_src:
        cur_src.itersize = 5000
        cur_src.execute(select_sql)

        total = 0
        with dst_conn.cursor() as cur_dst:
            while True:
                rows = cur_src.fetchmany(5000)
                if not rows:
                    break
                execute_batch(cur_dst, insert_stage, rows, page_size=5000)
                total += len(rows)

        dst_conn.commit()

    src_conn.close()
    dst_conn.close()
    print(f"✅ SEED: stage_chefe carregado com {total} linhas.")

    # upsert dim (legado)
    upsert_legado = f"""
    INSERT INTO {SILVER_DIM} (
      loj_idloja,
      loj_ie, loj_im, loj_xnome, loj_fant, loj_contato,
      loj_cep, loj_xlgr, loj_nro, loj_xcpl, loj_xbairro,
      loj_cmun, loj_xmun, loj_uf, loj_cpais, loj_xpais,
      loj_fone, loj_cnae, loj_crt, loj_email, loj_site, loj_infadic,
      sys_idinsert, sys_idupdate, sys_dinsert, sys_dupdate,
      loj_indstatus, loj_doc,
      brand, source_system, is_legado,
      last_seen_at, loaded_at
    )
    SELECT
      {SAFE_BIGINT_SQL.format(col="s.loj_idloja")} AS loj_idloja,
      s.loj_ie, s.loj_im, s.loj_xnome, s.loj_fant, s.loj_contato,
      s.loj_cep, s.loj_xlgr, s.loj_nro, s.loj_xcpl, s.loj_xbairro,
      {SAFE_BIGINT_SQL.format(col="s.loj_cmun")}  AS loj_cmun,
      s.loj_xmun, s.loj_uf,
      {SAFE_BIGINT_SQL.format(col="s.loj_cpais")} AS loj_cpais,
      s.loj_xpais, s.loj_fone,
      {SAFE_BIGINT_SQL.format(col="s.loj_cnae")}  AS loj_cnae,
      {SAFE_BIGINT_SQL.format(col="s.loj_crt")}   AS loj_crt,
      s.loj_email, s.loj_site, s.loj_infadic,
      {SAFE_BIGINT_SQL.format(col="s.sys_idinsert")} AS sys_idinsert,
      {SAFE_BIGINT_SQL.format(col="s.sys_idupdate")} AS sys_idupdate,
      NULLIF(s.sys_dinsert,'')::timestamp,
      NULLIF(s.sys_dupdate,'')::timestamp,
      {SAFE_INT_SQL.format(col="s.loj_indstatus")} AS loj_indstatus,
      s.loj_doc,
      %s::text AS brand,
      %s::text AS source_system,
      TRUE AS is_legado,
      NULL::timestamp AS last_seen_at,
      now() AS loaded_at
    FROM {STAGE_CHEFE} s
    WHERE {SAFE_BIGINT_SQL.format(col="s.loj_idloja")} IS NOT NULL
    ON CONFLICT (loj_idloja) DO UPDATE SET
      loj_ie = EXCLUDED.loj_ie,
      loj_im = EXCLUDED.loj_im,
      loj_xnome = EXCLUDED.loj_xnome,
      loj_fant = EXCLUDED.loj_fant,
      loj_contato = EXCLUDED.loj_contato,
      loj_cep = EXCLUDED.loj_cep,
      loj_xlgr = EXCLUDED.loj_xlgr,
      loj_nro = EXCLUDED.loj_nro,
      loj_xcpl = EXCLUDED.loj_xcpl,
      loj_xbairro = EXCLUDED.loj_xbairro,
      loj_cmun = EXCLUDED.loj_cmun,
      loj_xmun = EXCLUDED.loj_xmun,
      loj_uf = EXCLUDED.loj_uf,
      loj_cpais = EXCLUDED.loj_cpais,
      loj_xpais = EXCLUDED.loj_xpais,
      loj_fone = EXCLUDED.loj_fone,
      loj_cnae = EXCLUDED.loj_cnae,
      loj_crt = EXCLUDED.loj_crt,
      loj_email = EXCLUDED.loj_email,
      loj_site = EXCLUDED.loj_site,
      loj_infadic = EXCLUDED.loj_infadic,
      sys_idinsert = EXCLUDED.sys_idinsert,
      sys_idupdate = EXCLUDED.sys_idupdate,
      sys_dinsert = EXCLUDED.sys_dinsert,
      sys_dupdate = EXCLUDED.sys_dupdate,
      loj_indstatus = EXCLUDED.loj_indstatus,
      loj_doc = EXCLUDED.loj_doc,
      brand = EXCLUDED.brand,
      source_system = EXCLUDED.source_system,
      is_legado = EXCLUDED.is_legado,
      loaded_at = now();
    """
    dw.run(upsert_legado, parameters=(BRAND, SOURCE_SYSTEM_LEGADO))
    print("✅ SEED: dim_unidades atualizada com legado_chefe.")

# ======================================================
# INCR (SAURUS) via BRONZE
# ======================================================
def incr_saurus_from_bronze_to_stage():
    if MODE != "INCR":
        print("ℹ️ MODE != INCR, pulando incr_saurus_from_bronze_to_stage.")
        return

    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    watermark = _get_watermark_saurus(dw)

    where_wm = ""
    if watermark is not None:
        where_wm = """
          AND COALESCE(u.sys_dupdate, u.sys_dinsert) >= (%s::timestamp - (%s || ' days')::interval)
        """

    sql = f"""
    INSERT INTO {STAGE_SAURUS} (
      loj_idloja, loj_ie, loj_im, loj_xnome, loj_fant, loj_contato,
      loj_cep, loj_xlgr, loj_nro, loj_xcpl, loj_xbairro,
      loj_cmun, loj_xmun, loj_uf, loj_cpais, loj_xpais,
      loj_fone, loj_cnae, loj_crt, loj_email, loj_site, loj_infadic,
      sys_idinsert, sys_idupdate, sys_dinsert, sys_dupdate, loj_indstatus, loj_doc,
      loaded_at
    )
    SELECT
      u.loj_idloja::text,
      u.loj_ie::text,
      u.loj_im::text,
      u.loj_xnome::text,
      u.loj_fant::text,
      u.loj_contato::text,
      u.loj_cep::text,
      u.loj_xlgr::text,
      u.loj_nro::text,
      u.loj_xcpl::text,
      u.loj_xbairro::text,
      u.loj_cmun::text,
      u.loj_xmun::text,
      u.loj_uf::text,
      u.loj_cpais::text,
      u.loj_xpais::text,
      u.loj_fone::text,
      u.loj_cnae::text,
      u.loj_crt::text,
      u.loj_email::text,
      u.loj_site::text,
      u.loj_infadic::text,
      u.sys_idinsert::text,
      u.sys_idupdate::text,
      u.sys_dinsert::text,
      u.sys_dupdate::text,
      u.loj_indstatus::text,
      u.loj_doc::text,
      now()
    FROM {BRONZE_TABLE} u
    WHERE COALESCE(u.brand, %s) = %s
      AND COALESCE(u.source_system, %s) = %s
      {where_wm};
    """

    if watermark is None:
        dw.run(sql, parameters=(BRAND, BRAND, SOURCE_SYSTEM_SAURUS, SOURCE_SYSTEM_SAURUS))
    else:
        dw.run(sql, parameters=(BRAND, BRAND, SOURCE_SYSTEM_SAURUS, SOURCE_SYSTEM_SAURUS, watermark, SAFE_DAYS))

    print(f"✅ INCR: stage_saurus carregado (watermark={watermark}, safe_days={SAFE_DAYS}).")

def upsert_dim_from_stage_saurus():
    if MODE != "INCR":
        print("ℹ️ MODE != INCR, pulando upsert_dim_from_stage_saurus.")
        return

    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)

    sql = f"""
    INSERT INTO {SILVER_DIM} (
      loj_idloja,
      loj_ie, loj_im, loj_xnome, loj_fant, loj_contato,
      loj_cep, loj_xlgr, loj_nro, loj_xcpl, loj_xbairro,
      loj_cmun, loj_xmun, loj_uf, loj_cpais, loj_xpais,
      loj_fone, loj_cnae, loj_crt, loj_email, loj_site, loj_infadic,
      sys_idinsert, sys_idupdate, sys_dinsert, sys_dupdate,
      loj_indstatus, loj_doc,
      brand, source_system, is_legado,
      last_seen_at, loaded_at
    )
    SELECT
      {SAFE_BIGINT_SQL.format(col="s.loj_idloja")} AS loj_idloja,
      s.loj_ie, s.loj_im, s.loj_xnome, s.loj_fant, s.loj_contato,
      s.loj_cep, s.loj_xlgr, s.loj_nro, s.loj_xcpl, s.loj_xbairro,
      {SAFE_BIGINT_SQL.format(col="s.loj_cmun")}  AS loj_cmun,
      s.loj_xmun, s.loj_uf,
      {SAFE_BIGINT_SQL.format(col="s.loj_cpais")} AS loj_cpais,
      s.loj_xpais, s.loj_fone,
      {SAFE_BIGINT_SQL.format(col="s.loj_cnae")}  AS loj_cnae,
      {SAFE_BIGINT_SQL.format(col="s.loj_crt")}   AS loj_crt,
      s.loj_email, s.loj_site, s.loj_infadic,
      {SAFE_BIGINT_SQL.format(col="s.sys_idinsert")} AS sys_idinsert,
      {SAFE_BIGINT_SQL.format(col="s.sys_idupdate")} AS sys_idupdate,
      NULLIF(s.sys_dinsert,'')::timestamp,
      NULLIF(s.sys_dupdate,'')::timestamp,
      {SAFE_INT_SQL.format(col="s.loj_indstatus")} AS loj_indstatus,
      s.loj_doc,
      %s::text AS brand,
      %s::text AS source_system,
      FALSE AS is_legado,
      now() AS last_seen_at,
      now() AS loaded_at
    FROM {STAGE_SAURUS} s
    WHERE {SAFE_BIGINT_SQL.format(col="s.loj_idloja")} IS NOT NULL
    ON CONFLICT (loj_idloja) DO UPDATE SET
      loj_ie = EXCLUDED.loj_ie,
      loj_im = EXCLUDED.loj_im,
      loj_xnome = EXCLUDED.loj_xnome,
      loj_fant = EXCLUDED.loj_fant,
      loj_contato = EXCLUDED.loj_contato,
      loj_cep = EXCLUDED.loj_cep,
      loj_xlgr = EXCLUDED.loj_xlgr,
      loj_nro = EXCLUDED.loj_nro,
      loj_xcpl = EXCLUDED.loj_xcpl,
      loj_xbairro = EXCLUDED.loj_xbairro,
      loj_cmun = EXCLUDED.loj_cmun,
      loj_xmun = EXCLUDED.loj_xmun,
      loj_uf = EXCLUDED.loj_uf,
      loj_cpais = EXCLUDED.loj_cpais,
      loj_xpais = EXCLUDED.loj_xpais,
      loj_fone = EXCLUDED.loj_fone,
      loj_cnae = EXCLUDED.loj_cnae,
      loj_crt = EXCLUDED.loj_crt,
      loj_email = EXCLUDED.loj_email,
      loj_site = EXCLUDED.loj_site,
      loj_infadic = EXCLUDED.loj_infadic,
      sys_idinsert = EXCLUDED.sys_idinsert,
      sys_idupdate = EXCLUDED.sys_idupdate,
      sys_dinsert = EXCLUDED.sys_dinsert,
      sys_dupdate = EXCLUDED.sys_dupdate,
      loj_indstatus = EXCLUDED.loj_indstatus,
      loj_doc = EXCLUDED.loj_doc,
      brand = EXCLUDED.brand,
      source_system = EXCLUDED.source_system,
      is_legado = FALSE,
      last_seen_at = EXCLUDED.last_seen_at,
      loaded_at = now()
    WHERE {SILVER_DIM}.source_system <> %s;  -- não sobrescreve legado_chefe
    """
    dw.run(sql, parameters=(BRAND, SOURCE_SYSTEM_SAURUS, SOURCE_SYSTEM_LEGADO))
    print("✅ INCR: upsert SAURUS aplicado na dim (sem sobrescrever legado).")

# ======================================================
# ✅ INATIVAÇÃO (REGRA QUE VOCÊ PEDIU)
# - Se NÃO está na bronze YES/saurus => loj_indstatus = 1
# - Mexe em QUALQUER registro da dim (inclusive legado_chefe) para preservar histórico
# ======================================================
def inativar_sumidos_vs_bronze():
    if MODE != "INCR":
        print("ℹ️ MODE != INCR, pulando inativar_sumidos_vs_bronze.")
        return

    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)

    sql = f"""
    UPDATE {SILVER_DIM} d
    SET
      loj_indstatus = 1,
      loaded_at = now()
    WHERE d.brand = %s
      AND COALESCE(d.loj_indstatus,0) <> 1
      AND NOT EXISTS (
        SELECT 1
        FROM {BRONZE_TABLE} b
        WHERE COALESCE(b.brand, %s) = %s
          AND COALESCE(b.source_system, %s) = %s
          AND b.loj_idloja::bigint = d.loj_idloja
      );
    """
    dw.run(
        sql,
        parameters=(
            BRAND,
            BRAND, BRAND,
            SOURCE_SYSTEM_SAURUS, SOURCE_SYSTEM_SAURUS,
        ),
    )
    print("✅ INCR: inativação aplicada para QUALQUER registro na dim que sumiu da bronze (YES/saurus).")

def quick_checks():
    dw = PostgresHook(postgres_conn_id=DW_CONN_ID)
    df = dw.get_pandas_df(
        f"""
        SELECT brand, source_system, is_legado,
               COUNT(*) AS qtd,
               SUM(CASE WHEN COALESCE(loj_indstatus,0)=1 THEN 1 ELSE 0 END) AS inativos
        FROM {SILVER_DIM}
        WHERE brand=%s
        GROUP BY 1,2,3
        ORDER BY 1,2,3;
        """,
        parameters=(BRAND,),
    )
    print(df.to_string(index=False))

# ======================================================
# DAG
# ======================================================
default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="_internal__silver_dim_unidades_yes",
    description="[INTERNAL] YES dim_unidades: SEED chefe (opcional) + INCR via bronze (saurus) + inativar sumidos (qualquer source)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "yes", "unidades"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t0 = PythonOperator(task_id="garantir_estruturas", python_callable=garantir_estruturas)
    t1 = PythonOperator(task_id="truncate_stages", python_callable=truncate_stages)

    # opcional (somente quando MODE="SEED")
    t2 = PythonOperator(task_id="seed_chefe_to_dim", python_callable=seed_chefe_to_dim)

    # incremental saurus
    t3 = PythonOperator(task_id="incr_saurus_from_bronze_to_stage", python_callable=incr_saurus_from_bronze_to_stage)
    t4 = PythonOperator(task_id="upsert_dim_from_stage_saurus", python_callable=upsert_dim_from_stage_saurus)

    # ✅ agora inativa geral vs bronze
    t5 = PythonOperator(task_id="inativar_sumidos_vs_bronze", python_callable=inativar_sumidos_vs_bronze)

    t6 = PythonOperator(task_id="quick_checks", python_callable=quick_checks)

    t0 >> t1 >> t2 >> t3 >> t4 >> t5 >> t6
