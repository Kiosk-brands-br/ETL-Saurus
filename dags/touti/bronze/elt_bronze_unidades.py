from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch


# ======================================================
# SQL ORIGEM (DEDUP NO SQL SERVER: 1 LINHA POR loj_idLoja)
# ======================================================
SQL_ORIGEM = """
WITH base AS (
    SELECT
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
        loj_indStatus,
        ROW_NUMBER() OVER (
            PARTITION BY loj_idLoja
            ORDER BY
                COALESCE(sys_dUpdate, sys_dInsert) DESC,
                sys_idUpdate DESC,
                sys_idInsert DESC
        ) AS rn
    FROM tbLojaDados
)
SELECT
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
FROM base
WHERE rn = 1;
"""


COLUNAS_DESTINO = [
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


def _garantir_tabela(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS elt_bronze;")

        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.unidades_raw (
              loj_idloja BIGINT,
              loj_doc TEXT,
              loj_ie TEXT,
              loj_im TEXT,
              loj_xnome TEXT,
              loj_fant TEXT,
              loj_contato TEXT,
              loj_cep TEXT,
              loj_xlgr TEXT,
              loj_nro TEXT,
              loj_xcpl TEXT,
              loj_xbairro TEXT,
              loj_cmun BIGINT,
              loj_xmun TEXT,
              loj_uf TEXT,
              loj_cpais BIGINT,
              loj_xpais TEXT,
              loj_fone TEXT,
              loj_cnae TEXT,
              loj_crt TEXT,
              loj_email TEXT,
              loj_site TEXT,
              loj_infadic TEXT,
              sys_idinsert BIGINT,
              sys_idupdate BIGINT,
              sys_dinsert TIMESTAMP,
              sys_dupdate TIMESTAMP,
              loj_indstatus INTEGER
            );
        """)
        conn.commit()

        try:
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS ux_unidades_raw_loj_idloja
                ON elt_bronze.unidades_raw (loj_idloja);
            """)
            conn.commit()
            return
        except Exception as e:
            conn.rollback()
            print("⚠️ Não consegui criar UNIQUE em loj_idloja (provável duplicidade). Vou corrigir a tabela...")
            print(f"Detalhe: {e}")

        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.unidades_raw_new (
              loj_idloja BIGINT PRIMARY KEY,
              loj_doc TEXT,
              loj_ie TEXT,
              loj_im TEXT,
              loj_xnome TEXT,
              loj_fant TEXT,
              loj_contato TEXT,
              loj_cep TEXT,
              loj_xlgr TEXT,
              loj_nro TEXT,
              loj_xcpl TEXT,
              loj_xbairro TEXT,
              loj_cmun BIGINT,
              loj_xmun TEXT,
              loj_uf TEXT,
              loj_cpais BIGINT,
              loj_xpais TEXT,
              loj_fone TEXT,
              loj_cnae TEXT,
              loj_crt TEXT,
              loj_email TEXT,
              loj_site TEXT,
              loj_infadic TEXT,
              sys_idinsert BIGINT,
              sys_idupdate BIGINT,
              sys_dinsert TIMESTAMP,
              sys_dupdate TIMESTAMP,
              loj_indstatus INTEGER
            );
        """)

        cur.execute("TRUNCATE TABLE elt_bronze.unidades_raw_new;")

        cur.execute("""
            INSERT INTO elt_bronze.unidades_raw_new
            SELECT DISTINCT ON (loj_idloja)
                loj_idloja,
                loj_doc,
                loj_ie,
                loj_im,
                loj_xnome,
                loj_fant,
                loj_contato,
                loj_cep,
                loj_xlgr,
                loj_nro,
                loj_xcpl,
                loj_xbairro,
                loj_cmun,
                loj_xmun,
                loj_uf,
                loj_cpais,
                loj_xpais,
                loj_fone,
                loj_cnae,
                loj_crt,
                loj_email,
                loj_site,
                loj_infadic,
                sys_idinsert,
                sys_idupdate,
                sys_dinsert,
                sys_dupdate,
                loj_indstatus
            FROM elt_bronze.unidades_raw
            WHERE loj_idloja IS NOT NULL
            ORDER BY
                loj_idloja,
                COALESCE(sys_dupdate, sys_dinsert) DESC,
                sys_idupdate DESC NULLS LAST,
                sys_idinsert DESC NULLS LAST;
        """)

        cur.execute("ALTER TABLE elt_bronze.unidades_raw RENAME TO unidades_raw_old;")
        cur.execute("ALTER TABLE elt_bronze.unidades_raw_new RENAME TO unidades_raw;")

        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS ux_unidades_raw_loj_idloja
            ON elt_bronze.unidades_raw (loj_idloja);
        """)

        conn.commit()
        print("✅ Tabela corrigida: agora loj_idloja é PK/UNIQUE e o ON CONFLICT vai funcionar.")


def _sql_upsert_unidades():
    cols = ", ".join(COLUNAS_DESTINO)
    placeholders = ", ".join(["%s"] * len(COLUNAS_DESTINO))
    updates = ", ".join([f"{c} = EXCLUDED.{c}" for c in COLUNAS_DESTINO if c != "loj_idloja"])

    return f"""
        INSERT INTO elt_bronze.unidades_raw ({cols})
        VALUES ({placeholders})
        ON CONFLICT (loj_idloja) DO UPDATE SET
            {updates};
    """


def carga_bronze_unidades():
    mssql_hook = OdbcHook(
        odbc_conn_id="sqlserver_saurus",
        driver="ODBC Driver 17 for SQL Server",
    )

    print("🔌 Lendo dados do SQL Server (tbLojaDados) com dedup (ROW_NUMBER)...")
    registros = mssql_hook.get_records(SQL_ORIGEM)
    print(f"✅ Linhas lidas do SQL Server (dedup): {len(registros)}")

    if not registros:
        print("⚠️ Nenhum registro retornado, encerrando tarefa.")
        return

    pg_hook = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg_hook.get_conn()
    conn.autocommit = False

    _garantir_tabela(conn)

    lock_id = 987654321

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s);", (lock_id,))
            locked = cur.fetchone()[0]
            if not locked:
                conn.rollback()
                raise ValueError("🚫 Outra execução da carga Bronze Unidades já está rodando (advisory lock).")

            # -----------------------------
            # 1) UPSERT (incremental)
            # -----------------------------
            sql_upsert = _sql_upsert_unidades()
            rows_to_insert = [tuple(r) for r in registros]
            print(f"📥 Upsert {len(rows_to_insert)} linhas em elt_bronze.unidades_raw ...")
            execute_batch(cur, sql_upsert, rows_to_insert, page_size=5000)

            # -----------------------------
            # 2) DELETE "sumiu do Saurus"
            # Bronze deve ser ESPELHO DO HOJE
            # -----------------------------
            ids_hoje = [int(r[0]) for r in registros if r and r[0] is not None]

            if not ids_hoje:
                conn.rollback()
                raise ValueError("🚨 Extract veio sem IDs (ids_hoje vazio). Abortando para não apagar a Bronze.")

            cur.execute(
                """
                DELETE FROM elt_bronze.unidades_raw
                WHERE loj_idloja IS NOT NULL
                  AND NOT (loj_idloja = ANY(%s));
                """,
                (ids_hoje,)
            )

            # commit ÚNICO (upsert+delete juntos)
            conn.commit()

            # valida duplicidade
            cur.execute("""
                SELECT loj_idloja, COUNT(*) AS qtd
                FROM elt_bronze.unidades_raw
                GROUP BY loj_idloja
                HAVING COUNT(*) > 1
                LIMIT 5;
            """)
            dup = cur.fetchall()
            if dup:
                raise ValueError(f"🚨 Duplicidade detectada mesmo com PK: {dup}")

            print("✅ Bronze Unidades OK: UPSERT + DELETE (espelho do Saurus) concluído e sem duplicidade.")

    finally:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s);", (lock_id,))
            conn.commit()
        except Exception:
            pass
        conn.close()


with DAG(
    dag_id="_internal__bronze_unidades",
    description="[INTERNAL] Bronze - Unidades (tbLojaDados -> elt_bronze.unidades_raw) com UPSERT + DELETE (espelho)",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["_internal", "bronze", "unidades", "kiosk"],
    is_paused_upon_creation=True,
) as dag:

    tarefa = PythonOperator(
        task_id="carga_bronze_unidades",
        python_callable=carga_bronze_unidades,
    )
