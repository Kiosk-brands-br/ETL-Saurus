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

TARGET_TABLE = "elt_bronze.produtos_raw"

# PK/Watermark
PK_FIELD = "pro_idproduto"
WM_FIELD = "sys_idinsert"  # seguindo teu padrão (Amavia)


# Ordem precisa bater com SELECT do SQL Server
COLUNAS_PG = [
    "brand",
    "source_system",
    "pro_idproduto",
    "pro_idprodutopai",
    "pro_idloja",
    "pro_idsubcategoria",
    "pro_idmarca",
    "pro_idncm",
    "pro_idmedida",
    "pro_idpagamento",
    "pro_idcomissao",
    "pro_idregproduto",
    "pro_tpitem",
    "pro_origem",
    "pro_descproduto",
    "pro_descvariacao",
    "pro_tpbalanca",
    "pro_dval",
    "pro_infadic",
    "pro_status",
    "pro_cprodanp",
    "pro_descanp",
    "pro_combpbio",
    "pro_combindimport",
    "pro_combcuforig",
    "pro_combporig",
    "pro_combadrem",
    "pro_pglp",
    "pro_pgnn",
    "pro_pgni",
    "pro_codif",
    "pro_pesobruto",
    "pro_pesoliquido",
    "sys_idinsert",
    "sys_idupdate",
    "sys_dinsert",
    "sys_dupdate",
    "pro_dimensaoaltura",
    "pro_dimensaoprofundidade",
    "pro_dimensaolargura",
]


# =========================
# SQL Server (Saurus)
# =========================
SQL_FULL = f"""
SELECT
  '{BRAND}' AS brand,
  '{SOURCE_SYSTEM}' AS source_system,
  pro_idProduto,
  pro_idProdutoPai,
  pro_idLoja,
  pro_idSubCategoria,
  pro_idMarca,
  pro_idNcm,
  pro_idMedida,
  pro_idPagamento,
  pro_idComissao,
  pro_idRegProduto,
  pro_tpItem,
  pro_origem,
  pro_descProduto,
  pro_descVariacao,
  pro_tpBalanca,
  pro_dVal,
  pro_infAdic,
  pro_status,
  pro_cProdANP,
  pro_descANP,
  pro_combPBio,
  pro_combIndImport,
  pro_combCUFOrig,
  pro_combPOrig,
  pro_combAdRem,
  pro_pGLP,
  pro_pGNn,
  pro_pGNi,
  pro_CODIF,
  pro_pesoBruto,
  pro_pesoLiquido,
  sys_idInsert,
  sys_idUpdate,
  sys_dInsert,
  sys_dUpdate,
  pro_dimensaoAltura,
  pro_dimensaoProfundidade,
  pro_dimensaoLargura
FROM dbo.tbProdutoDados
ORDER BY pro_idProduto ASC;
"""

SQL_INCR = f"""
SELECT
  '{BRAND}' AS brand,
  '{SOURCE_SYSTEM}' AS source_system,
  pro_idProduto,
  pro_idProdutoPai,
  pro_idLoja,
  pro_idSubCategoria,
  pro_idMarca,
  pro_idNcm,
  pro_idMedida,
  pro_idPagamento,
  pro_idComissao,
  pro_idRegProduto,
  pro_tpItem,
  pro_origem,
  pro_descProduto,
  pro_descVariacao,
  pro_tpBalanca,
  pro_dVal,
  pro_infAdic,
  pro_status,
  pro_cProdANP,
  pro_descANP,
  pro_combPBio,
  pro_combIndImport,
  pro_combCUFOrig,
  pro_combPOrig,
  pro_combAdRem,
  pro_pGLP,
  pro_pGNn,
  pro_pGNi,
  pro_CODIF,
  pro_pesoBruto,
  pro_pesoLiquido,
  sys_idInsert,
  sys_idUpdate,
  sys_dInsert,
  sys_dUpdate,
  pro_dimensaoAltura,
  pro_dimensaoProfundidade,
  pro_dimensaoLargura
FROM dbo.tbProdutoDados
WHERE sys_idInsert > ?
ORDER BY sys_idInsert ASC;
"""


# =========================
# Helpers
# =========================
def _get_pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def _get_watermark_from_bronze(pg: PostgresHook) -> int:
    wm = pg.get_first(
        f"""
        SELECT COALESCE(MAX({WM_FIELD}), 0)
        FROM {TARGET_TABLE}
        WHERE brand = %s;
        """,
        parameters=(BRAND,),
    )[0]
    return int(wm)


def _upsert_tpl() -> str:
    # Atualiza tudo exceto PK composta (brand + pro_idproduto)
    set_cols = [c for c in COLUNAS_PG if c not in ("brand", PK_FIELD)]
    set_clause = ",\n            ".join([f"{c} = EXCLUDED.{c}" for c in set_cols])

    return f"""
    INSERT INTO {TARGET_TABLE} ({", ".join(COLUNAS_PG)})
    VALUES %s
    ON CONFLICT (brand, {PK_FIELD}) DO UPDATE
        SET
            {set_clause}
    WHERE
      COALESCE(EXCLUDED.{WM_FIELD}, 0) >= COALESCE({TARGET_TABLE}.{WM_FIELD}, 0);
    """


def preparar_full(**_):
    if LOAD_MODE == "FULL":
        _get_pg().run(f"TRUNCATE TABLE {TARGET_TABLE};")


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
        print("🧱 FULL: carregando tudo do SQL Server (tbProdutoDados)")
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
    dag_id="_internal__bronze_produtos_yes",
    description="[INTERNAL] YES Bronze - tbProdutoDados FULL 1x e INCR por sys_idInsert (watermark na bronze, sem staging/elt_controle)",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "produtos", "yes"],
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
