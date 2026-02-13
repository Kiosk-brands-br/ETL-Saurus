from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# =========================
# Config
# =========================
PIPELINE_NAME = "bronze_relfatos"
PG_CONN_ID = "postgres_elt_bronze"
MSSQL_CONN_ID = "sqlserver_saurus"

# >>> TROCA AQUI <<<
LOAD_MODE = "INCR"     # "FULL" (primeira carga) | "INCR" (diário)
CHUNK_FETCH = 20_000
CHUNK_INSERT = 10_000

# FULL: tamanho da janela por sys_dUpdate (recomendo 7; se pesar, 3)
FULL_WINDOW_DAYS = 7

COLUNAS = [
    "rel_idprod","rel_idprodpai","rel_idmov","rel_idsessao","rel_idcaixa","rel_idloja",
    "rel_idcadastro","rel_idvendedor","rel_idproduto","rel_idnatop","rel_idcfop","rel_doc",
    "rel_tpmov","rel_tpamb","rel_tpop","rel_tpnf","rel_serie","rel_nnf","rel_dhemi",
    "rel_indestcfop","rel_indesttpmov","rel_indfincfop","rel_indfintpmov","rel_indfinprod",
    "rel_tpproduto","rel_cprod","rel_qcom","rel_ucom","rel_fator","rel_qtransf","rel_vcusto",
    "rel_vorig","rel_vprod","rel_vdesc","rel_vdesctotal","rel_vpromocao","rel_voutros",
    "rel_voutrostotal","rel_vfrete","rel_vseg","rel_vipi","rel_vicmsst","rel_vicmsdeson",
    "rel_indstatusprod","rel_indstatusmov","sys_dupdate","sum_demi","sum_hemi","sum_memi",
    "sum_diaemi","sum_diasemanaemi","sum_mesemi","sum_anoemi","sum_anomesemi","sum_vcusto",
    "sum_qcom","sum_indest","sum_indfin","sum_vdesc","sum_voutros","sum_vitem","sum_indstatus",
    "rel_vicmsdestacado","sum_vimpostos","sum_vtotal","rel_vissqn","rel_vissqnret","rel_vissqnir",
]

# =========================================================
# SQLs
# =========================================================

# ✅ INCR com janela FECHADA (evita corrida e repetição infinita)
SQL_EXTRACAO_INCR = f"""
SELECT
    {", ".join(COLUNAS)}
FROM dbo.relFatos
WHERE rel_dhEmi >= '2000-01-01'
  AND sys_dUpdate >= ?
  AND sys_dUpdate <  ?
ORDER BY sys_dUpdate ASC;
"""

# FULL janelado por sys_dUpdate (sem filtro de 60 dias)
SQL_EXTRACAO_FULL_JANELA = f"""
SELECT
    {", ".join(COLUNAS)}
FROM dbo.relFatos
WHERE sys_dUpdate >= ?
  AND sys_dUpdate <  ?
ORDER BY sys_dUpdate ASC;
"""

SQL_MINMAX_SYS = """
SELECT MIN(sys_dUpdate) AS min_dt, MAX(sys_dUpdate) AS max_dt
FROM dbo.relFatos;
"""

SQL_NOW_MSSQL = "SELECT GETDATE();"


def _get_pg():
    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def _ensure_watermark_row(pg: PostgresHook):
    # garante que existe linha no controle (pra UPDATE não dar 0)
    pg.run(
        """
        INSERT INTO elt_controle.etl_watermarks (pipeline_name, last_watermark, updated_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (pipeline_name) DO NOTHING;
        """,
        parameters=(PIPELINE_NAME, datetime(1900, 1, 1)),
    )


def _get_watermark(pg: PostgresHook) -> datetime:
    wm = pg.get_first(
        "SELECT last_watermark FROM elt_controle.etl_watermarks WHERE pipeline_name=%s;",
        parameters=(PIPELINE_NAME,),
    )
    if not wm or wm[0] is None:
        return datetime(1900, 1, 1)
    return wm[0]


def _upsert_sql() -> str:
    pk = "rel_idprod"
    set_cols = [c for c in COLUNAS if c != pk]
    set_clause = ",\n            ".join([f"{c} = EXCLUDED.{c}" for c in set_cols])

    return f"""
    INSERT INTO elt_bronze.relfatos_raw ({", ".join(COLUNAS)})
    SELECT {", ".join(COLUNAS)}
    FROM elt_bronze.relfatos_staging
    ON CONFLICT ({pk}) DO UPDATE
        SET
            {set_clause}
    WHERE EXCLUDED.sys_dupdate > elt_bronze.relfatos_raw.sys_dupdate;
    """


def iniciar_run(**context):
    run_id = context["run_id"]
    pg = _get_pg()

    _ensure_watermark_row(pg)
    wm_in = _get_watermark(pg)

    pg.run(
        """
        INSERT INTO elt_controle.etl_runs
            (run_id, pipeline_name, started_at, status, watermark_in, notes)
        VALUES
            (%s, %s, NOW(), 'RUNNING', %s, %s)
        ON CONFLICT (run_id) DO UPDATE
        SET status='RUNNING', started_at=EXCLUDED.started_at, watermark_in=EXCLUDED.watermark_in, notes=EXCLUDED.notes;
        """,
        parameters=(run_id, PIPELINE_NAME, wm_in, f"LOAD_MODE={LOAD_MODE}"),
    )


def preparar_staging(**context):
    pg = _get_pg()
    pg.run("TRUNCATE TABLE elt_bronze.relfatos_staging;")


def _extract_to_staging(mssql_cursor, pg_cur, pg_conn, sql: str, params: tuple) -> tuple[int, int]:
    # usa execute_values sempre (bem mais rápido)
    from psycopg2.extras import execute_values

    total_lidas = 0
    total_inseridas = 0

    mssql_cursor.execute(sql, params)

    while True:
        rows = mssql_cursor.fetchmany(CHUNK_FETCH)
        if not rows:
            break

        total_lidas += len(rows)

        for i in range(0, len(rows), CHUNK_INSERT):
            batch = rows[i : i + CHUNK_INSERT]
            sql_ins = f"INSERT INTO elt_bronze.relfatos_staging ({', '.join(COLUNAS)}) VALUES %s"
            execute_values(pg_cur, sql_ins, batch, page_size=len(batch))
            total_inseridas += len(batch)

        pg_conn.commit()

    return total_lidas, total_inseridas


def extrair_e_carregar_staging(**context):
    run_id = context["run_id"]
    pg = _get_pg()
    _ensure_watermark_row(pg)

    mssql = OdbcHook(odbc_conn_id=MSSQL_CONN_ID, driver="ODBC Driver 17 for SQL Server")
    mssql_conn = mssql.get_conn()
    mssql_cursor = mssql_conn.cursor()
    mssql_cursor.arraysize = CHUNK_FETCH

    pg_conn = pg.get_conn()
    pg_cur = pg_conn.cursor()

    total_read = 0
    total_upsert_proxy = 0

    if LOAD_MODE == "INCR":
        wm_in = _get_watermark(pg)
        wm_safe = wm_in - timedelta(days=7)

        # ✅ teto do incremental vindo do SQL Server (evita corrida durante a extração)
        dt_upper = mssql.get_first(SQL_NOW_MSSQL)[0]

        print(f"🧠 INCR | watermark_in={wm_in} | watermark_safe={wm_safe} | upper={dt_upper}")

        lidas, inseridas = _extract_to_staging(
            mssql_cursor, pg_cur, pg_conn,
            SQL_EXTRACAO_INCR,
            (wm_safe, dt_upper)
        )
        total_read += lidas

        print(f"✅ INCR final | lidas={lidas} | staging={inseridas}")

        # ✅ watermark de progresso (pra amanhã não reprocessar infinito)
        pg.run(
            """
            UPDATE elt_controle.etl_watermarks
            SET last_watermark=%s, updated_at=NOW()
            WHERE pipeline_name=%s;
            """,
            parameters=(dt_upper, PIPELINE_NAME),
        )

    else:
        # FULL: janelas por sys_dUpdate (sem filtro de 60d)
        dt_min, dt_max = mssql.get_first(SQL_MINMAX_SYS)
        if dt_min is None or dt_max is None:
            raise Exception("relFatos sem sys_dUpdate válido (MIN/MAX retornou NULL).")

        dt_ini = dt_min
        print(f"🧱 FULL | sys_dUpdate: {dt_min} -> {dt_max} | janela={FULL_WINDOW_DAYS}d")

        while dt_ini < dt_max:
            dt_fim = min(dt_ini + timedelta(days=FULL_WINDOW_DAYS), dt_max + timedelta(seconds=1))

            # staging limpa por janela (não deixa staging gigante)
            pg_cur.execute("TRUNCATE TABLE elt_bronze.relfatos_staging;")
            pg_conn.commit()

            print(f"📆 FULL janela: {dt_ini} -> {dt_fim}")

            lidas, inseridas = _extract_to_staging(
                mssql_cursor, pg_cur, pg_conn,
                SQL_EXTRACAO_FULL_JANELA,
                (dt_ini, dt_fim)
            )

            total_read += lidas

            # upsert por janela (vai consolidando)
            pg.run(_upsert_sql())
            total_upsert_proxy += inseridas

            
            # ❌ NÃO atualiza watermark aqui no INCR.
            # Motivo: se o upsert falhar depois, você “adianta” o watermark e pode pular dados.
            # Deixa o watermark oficial ser atualizado só no task atualizar_watermark() (MAX(sys_dupdate) da bronze).

            # pg.run(
            #     """
            #     UPDATE elt_controle.etl_watermarks
            #     SET last_watermark=%s, updated_at=NOW()
            #     WHERE pipeline_name=%s;
            #     """,
            #     parameters=(dt_upper, PIPELINE_NAME),
            # )

            print(f"📦 Janela ok | lidas={lidas} | staging={inseridas} | total_lidas={total_read}")

            dt_ini = dt_fim

    # fecha conexões
    mssql_cursor.close()
    mssql_conn.close()
    pg_cur.close()
    pg_conn.close()

    # log
    pg = _get_pg()
    pg.run(
        """
        UPDATE elt_controle.etl_runs
        SET rows_read=%s
        WHERE run_id=%s;
        """,
        parameters=(total_read, run_id),
    )

    if LOAD_MODE == "FULL":
        pg.run(
            """
            UPDATE elt_controle.etl_runs
            SET rows_upserted=%s
            WHERE run_id=%s;
            """,
            parameters=(total_upsert_proxy, run_id),
        )


def upsert_staging_para_bronze(**context):
    # FULL já fez upsert por janela
    if LOAD_MODE == "FULL":
        print("ℹ️ FULL: upsert já executado por janela. Pulando etapa final.")
        return

    run_id = context["run_id"]
    pg = _get_pg()

    print("🧩 INCR: UPSERT staging -> bronze ...")
    pg.run(_upsert_sql())

    qtd_staging = pg.get_first("SELECT COUNT(*) FROM elt_bronze.relfatos_staging;")[0]

    pg.run(
        """
        UPDATE elt_controle.etl_runs
        SET rows_upserted=%s
        WHERE run_id=%s;
        """,
        parameters=(qtd_staging, run_id),
    )

    print(f"✅ Upsert concluído. staging_count={qtd_staging}")


def atualizar_watermark(**context):
    run_id = context["run_id"]
    pg = _get_pg()
    _ensure_watermark_row(pg)

    # watermark “verdadeiro” baseado na bronze (fonte de verdade)
    wm_out = pg.get_first("SELECT MAX(sys_dupdate) FROM elt_bronze.relfatos_raw;")[0]

    if wm_out is None:
        print("⚠️ Bronze vazia, watermark não atualizado.")
        return

    pg.run(
        """
        UPDATE elt_controle.etl_watermarks
        SET last_watermark=%s, updated_at=NOW()
        WHERE pipeline_name=%s;
        """,
        parameters=(wm_out, PIPELINE_NAME),
    )

    pg.run(
        """
        UPDATE elt_controle.etl_runs
        SET watermark_out=%s
        WHERE run_id=%s;
        """,
        parameters=(wm_out, run_id),
    )

    print(f"🏁 Watermark final atualizado: {wm_out}")


def finalizar_run_sucesso(**context):
    run_id = context["run_id"]
    pg = _get_pg()
    pg.run(
        """
        UPDATE elt_controle.etl_runs
        SET status='SUCCESS', finished_at=NOW()
        WHERE run_id=%s;
        """,
        parameters=(run_id,),
    )
    print("✅ Run finalizado com SUCCESS")


def finalizar_run_falha(context):
    run_id = context.get("run_id")
    if not run_id:
        return
    pg = _get_pg()
    pg.run(
        """
        UPDATE elt_controle.etl_runs
        SET status='FAILED', finished_at=NOW(), notes=%s
        WHERE run_id=%s;
        """,
        parameters=("Falha na execução - verificar logs do Airflow.", run_id),
    )


with DAG(
    dag_id="_internal__bronze_relfatos",
    description="[INTERNAL] Bronze - relFatos FULL (janelado sys_dUpdate) e INCR (watermark + safe window + upper bound)",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "relfatos", "kiosk"],
    max_active_runs=1,
    is_paused_upon_creation=True,
    on_failure_callback=finalizar_run_falha,
) as dag:

    t_iniciar = PythonOperator(task_id="iniciar_run", python_callable=iniciar_run)
    t_preparar_staging = PythonOperator(task_id="preparar_staging", python_callable=preparar_staging)
    t_extrair_carregar = PythonOperator(task_id="extrair_e_carregar_staging", python_callable=extrair_e_carregar_staging)
    t_upsert = PythonOperator(task_id="upsert_staging_para_bronze", python_callable=upsert_staging_para_bronze)
    t_watermark = PythonOperator(task_id="atualizar_watermark", python_callable=atualizar_watermark)
    t_finalizar = PythonOperator(task_id="finalizar_run_sucesso", python_callable=finalizar_run_sucesso, trigger_rule="all_success")

    t_iniciar >> t_preparar_staging >> t_extrair_carregar >> t_upsert >> t_watermark >> t_finalizar
