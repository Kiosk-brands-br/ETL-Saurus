from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# =========================
# Config (YES)
# =========================
PIPELINE_NAME = "yes__bronze__relfatos"

PG_CONN_ID = "postgres_yes"
MSSQL_CONN_ID = "sqlserver_saurus_yescosmetics"

LOAD_MODE = "INCR"  # "FULL" (primeira carga) | "INCR" (diário)

CHUNK_FETCH = 20_000
CHUNK_INSERT = 10_000

SAFE_WINDOW_DAYS = 7  # reprocessa últimos X dias para pegar atrasos/retificações

BRAND = "YES"
SOURCE_SYSTEM = "saurus"

# PK do RAW = (brand, rel_idprod)
COLUNAS = [
    "brand", "source_system",
    "rel_idprod", "rel_idprodpai", "rel_idmov", "rel_idsessao",
    "rel_idcaixa", "rel_idloja", "rel_idcadastro", "rel_idvendedor", "rel_idproduto", "rel_idnatop", "rel_idcfop",
    "rel_doc", "rel_tpmov", "rel_tpamb", "rel_tpop", "rel_tpnf", "rel_serie", "rel_nnf", "rel_dhemi",
    "rel_indestcfop", "rel_indesttpmov", "rel_indfincfop", "rel_indfintpmov", "rel_indfinprod",
    "rel_tpproduto", "rel_cprod", "rel_qcom", "rel_ucom", "rel_fator", "rel_qtransf", "rel_vcusto",
    "rel_vorig", "rel_vprod", "rel_vdesc", "rel_vdesctotal", "rel_vpromocao", "rel_voutros",
    "rel_voutrostotal", "rel_vfrete", "rel_vseg", "rel_vipi", "rel_vicmsst", "rel_vicmsdeson",
    "rel_indstatusprod", "rel_indstatusmov", "sys_dupdate",
    "sum_demi", "sum_hemi", "sum_memi", "sum_diaemi", "sum_diasemanaemi", "sum_mesemi", "sum_anoemi", "sum_anomesemi",
    "sum_vcusto", "sum_qcom", "sum_indest", "sum_indfin", "sum_vdesc", "sum_voutros", "sum_vitem", "sum_indstatus",
    "rel_vicmsdestacado", "sum_vimpostos", "sum_vtotal",
    "rel_vissqn", "rel_vissqnret", "rel_vissqnir", "rel_vis", "rel_vibsuf", "rel_vibsmun", "rel_vcbs",
]

# =========================================================
# SQL Server
# =========================================================
SQL_SELECT_BASE = f"""
SELECT
    '{BRAND}' AS brand,
    '{SOURCE_SYSTEM}' AS source_system,
    rel_idProd,
    rel_idProdPai,
    rel_idMov,
    rel_idSessao,
    rel_idCaixa,
    rel_idLoja,
    rel_idCadastro,
    rel_idVendedor,
    rel_idProduto,
    rel_idNatOp,
    rel_idCFOP,
    rel_doc,
    rel_tpMov,
    rel_tpAmb,
    rel_tpOp,
    rel_tpNF,
    rel_serie,
    rel_nNF,
    rel_dhEmi,
    rel_indEstCFOP,
    rel_indEstTpMov,
    rel_indFinCFOP,
    rel_indFinTpMov,
    rel_indFinProd,
    rel_tpProduto,
    rel_cProd,
    rel_qCom,
    rel_uCom,
    rel_fator,
    rel_qTransf,
    rel_vCusto,
    rel_vOrig,
    rel_vProd,
    rel_vDesc,
    rel_vDescTotal,
    rel_vPromocao,
    rel_vOutros,
    rel_vOutrosTotal,
    rel_vFrete,
    rel_vSeg,
    rel_vIPI,
    rel_vIcmsST,
    rel_vIcmsDeson,
    rel_indStatusProd,
    rel_indStatusMov,
    sys_dUpdate,
    sum_dEmi,
    sum_hEmi,
    sum_mEmi,
    sum_diaEmi,
    sum_diaSemanaEmi,
    sum_mesEmi,
    sum_anoEmi,
    sum_anoMesEmi,
    sum_vCusto,
    sum_qCom,
    sum_indEst,
    sum_indFin,
    sum_vDesc,
    sum_vOutros,
    sum_vItem,
    sum_indStatus,
    rel_vIcmsDestacado,
    sum_vImpostos,
    sum_vTotal,
    rel_vIssqn,
    rel_vIssqnRet,
    rel_vIssqnIR,
    rel_vIS,
    rel_vIBSUF,
    rel_vIBSMun,
    rel_vCBS
FROM dbo.relFatos
"""

SQL_FULL = SQL_SELECT_BASE + """
ORDER BY rel_idProd ASC;
"""

SQL_INCR = SQL_SELECT_BASE + """
WHERE sys_dUpdate >= ?
  AND sys_dUpdate <  ?
ORDER BY sys_dUpdate ASC;
"""

SQL_NOW_MSSQL = "SELECT GETDATE();"

# =========================================================
# Helpers
# =========================================================
def _get_pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)

def _ensure_watermark_row(pg: PostgresHook):
    pg.run(
        """
        INSERT INTO elt_controle.elt_watermarks (pipeline_name, last_watermark, updated_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (pipeline_name) DO NOTHING;
        """,
        parameters=(PIPELINE_NAME, datetime(1900, 1, 1)),
    )

def _get_watermark(pg: PostgresHook) -> datetime:
    wm = pg.get_first(
        "SELECT last_watermark FROM elt_controle.elt_watermarks WHERE pipeline_name=%s;",
        parameters=(PIPELINE_NAME,),
    )
    if not wm or wm[0] is None:
        return datetime(1900, 1, 1)
    return wm[0]

def _upsert_sql() -> str:
    pk = "rel_idprod"
    set_cols = [c for c in COLUNAS if c not in ("brand", pk)]
    set_clause = ",\n            ".join([f"{c} = EXCLUDED.{c}" for c in set_cols])

    return f"""
    INSERT INTO elt_bronze.relfatos_raw ({", ".join(COLUNAS)})
    SELECT {", ".join(COLUNAS)}
    FROM elt_bronze.relfatos_staging
    ON CONFLICT (brand, {pk}) DO UPDATE
        SET
            {set_clause}
    WHERE
      COALESCE(EXCLUDED.sys_dupdate, '1900-01-01'::timestamp)
      > COALESCE(elt_bronze.relfatos_raw.sys_dupdate, '1900-01-01'::timestamp);
    """

# =========================================================
# Tasks
# =========================================================
def iniciar_run(**context):
    run_id = context["run_id"]
    pg = _get_pg()

    _ensure_watermark_row(pg)
    wm_in = _get_watermark(pg)

    pg.run(
        """
        INSERT INTO elt_controle.elt_runs
            (run_id, pipeline_name, started_at, status, watermark_in, notes)
        VALUES
            (%s, %s, NOW(), 'RUNNING', %s, %s)
        ON CONFLICT (run_id) DO UPDATE
        SET status='RUNNING',
            started_at=EXCLUDED.started_at,
            watermark_in=EXCLUDED.watermark_in,
            notes=EXCLUDED.notes;
        """,
        parameters=(run_id, PIPELINE_NAME, wm_in, f"LOAD_MODE={LOAD_MODE}"),
    )

def preparar_staging(**_):
    # FULL e INCR sempre começam com staging limpo
    _get_pg().run("TRUNCATE TABLE elt_bronze.relfatos_staging;")
    if LOAD_MODE == "FULL":
        print("🧱 FULL: staging truncada (RAW NÃO é truncada aqui; só se você quiser refazer do zero)")
    else:
        print("🧠 INCR: staging truncada")

def extrair_e_carregar_staging(**context):
    """
    FULL:
      - carrega tudo do MSSQL para staging em streaming (sem WHERE)
    INCR:
      - carrega apenas janela (wm_safe -> upper)
    """
    from psycopg2.extras import execute_values

    run_id = context["run_id"]
    pg = _get_pg()
    _ensure_watermark_row(pg)

    # MSSQL
    mssql = OdbcHook(odbc_conn_id=MSSQL_CONN_ID, driver="ODBC Driver 17 for SQL Server")
    mssql_conn = mssql.get_conn()
    mssql_cur = mssql_conn.cursor()
    mssql_cur.arraysize = CHUNK_FETCH

    # Postgres
    pg_conn = pg.get_conn()
    pg_cur = pg_conn.cursor()

    total_read = 0

    if LOAD_MODE == "FULL":
        print("🧱 FULL | extraindo TUDO do MSSQL (sem filtro) -> STAGING")
        mssql_cur.execute(SQL_FULL)
    else:
        wm_in = _get_watermark(pg)
        wm_safe = wm_in - timedelta(days=SAFE_WINDOW_DAYS)

        dt_upper = mssql.get_first(SQL_NOW_MSSQL)[0]
        print(f"🧠 INCR | watermark_in={wm_in} | safe={wm_safe} | upper={dt_upper}")

        mssql_cur.execute(SQL_INCR, (wm_safe, dt_upper))

    sql_ins = f"INSERT INTO elt_bronze.relfatos_staging ({', '.join(COLUNAS)}) VALUES %s"

    while True:
        rows = mssql_cur.fetchmany(CHUNK_FETCH)
        if not rows:
            break

        total_read += len(rows)

        for i in range(0, len(rows), CHUNK_INSERT):
            batch = rows[i : i + CHUNK_INSERT]
            execute_values(pg_cur, sql_ins, batch, page_size=len(batch))

        pg_conn.commit()

    # fecha
    mssql_cur.close()
    mssql_conn.close()
    pg_cur.close()
    pg_conn.close()

    # log
    _get_pg().run(
        "UPDATE elt_controle.elt_runs SET rows_read=%s WHERE run_id=%s;",
        parameters=(total_read, run_id),
    )
    print(f"✅ Extração -> staging ok | lidas={total_read}")

def upsert_staging_para_bronze(**context):
    """
    Sempre faz upsert da staging na raw.
    INCR: a guarda por sys_dupdate evita regredir registro.
    """
    run_id = context["run_id"]
    pg = _get_pg()

    print("🧩 UPSERT staging -> raw ...")
    pg.run(_upsert_sql())

    qtd_staging = pg.get_first("SELECT COUNT(*) FROM elt_bronze.relfatos_staging;")[0]
    pg.run(
        "UPDATE elt_controle.elt_runs SET rows_upserted=%s WHERE run_id=%s;",
        parameters=(qtd_staging, run_id),
    )
    print(f"✅ Upsert concluído | staging_count={qtd_staging}")

def atualizar_watermark(**context):
    run_id = context["run_id"]
    pg = _get_pg()
    _ensure_watermark_row(pg)

    wm_atual = _get_watermark(pg)

    wm_out = pg.get_first(
        "SELECT MAX(sys_dupdate) FROM elt_bronze.relfatos_raw WHERE brand=%s;",
        parameters=(BRAND,),
    )[0]

    if wm_out is None:
        print("⚠️ Bronze vazia, watermark não atualizado.")
        return

    if wm_out <= wm_atual:
        print(f"ℹ️ Watermark não avançou (atual={wm_atual} | candidato={wm_out}). Mantendo atual.")
        pg.run(
            "UPDATE elt_controle.elt_runs SET watermark_out=%s WHERE run_id=%s;",
            parameters=(wm_atual, run_id),
        )
        return

    pg.run(
        "UPDATE elt_controle.elt_watermarks SET last_watermark=%s, updated_at=NOW() WHERE pipeline_name=%s;",
        parameters=(wm_out, PIPELINE_NAME),
    )
    pg.run(
        "UPDATE elt_controle.elt_runs SET watermark_out=%s WHERE run_id=%s;",
        parameters=(wm_out, run_id),
    )
    print(f"🏁 Watermark atualizado: {wm_out}")

def finalizar_run_sucesso(**context):
    run_id = context["run_id"]
    _get_pg().run(
        "UPDATE elt_controle.elt_runs SET status='SUCCESS', finished_at=NOW() WHERE run_id=%s;",
        parameters=(run_id,),
    )
    print("✅ Run finalizado com SUCCESS")

def finalizar_run_falha(context):
    run_id = context.get("run_id")
    if not run_id:
        return
    _get_pg().run(
        "UPDATE elt_controle.elt_runs SET status='FAILED', finished_at=NOW(), notes=%s WHERE run_id=%s;",
        parameters=("Falha na execução - verificar logs do Airflow.", run_id),
    )

# =========================================================
# DAG
# =========================================================
with DAG(
    dag_id="_internal__bronze_relfatos_yes",
    description="[INTERNAL] YES Bronze - relFatos INCR (watermark + safe window + upper bound) | FULL opcional",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "relfatos", "yes"],
    max_active_runs=1,
    is_paused_upon_creation=True,
    on_failure_callback=finalizar_run_falha,
) as dag:

    t_iniciar = PythonOperator(task_id="iniciar_run", python_callable=iniciar_run)
    t_preparar = PythonOperator(task_id="preparar_staging", python_callable=preparar_staging)
    t_extrair = PythonOperator(task_id="extrair_e_carregar_staging", python_callable=extrair_e_carregar_staging)
    t_upsert = PythonOperator(task_id="upsert_staging_para_bronze", python_callable=upsert_staging_para_bronze)
    t_watermark = PythonOperator(task_id="atualizar_watermark", python_callable=atualizar_watermark)
    t_finalizar = PythonOperator(
        task_id="finalizar_run_sucesso",
        python_callable=finalizar_run_sucesso,
        trigger_rule="all_success",
    )

    t_iniciar >> t_preparar >> t_extrair >> t_upsert >> t_watermark >> t_finalizar
