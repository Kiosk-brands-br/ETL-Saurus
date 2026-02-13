from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch


# ======================================================
# SQL ORIGEM (SAURUS)
# ======================================================
SQL_PRODUTOS = """
SELECT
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
    pro_combPBio,
    pro_combIndImport,
    pro_combCUFOrig,
    pro_combPOrig,
    pro_combAdRem,
    pro_dimensaoAltura,
    pro_dimensaoProfundidade,
    pro_dimensaoLargura
FROM dbo.tbProdutoDados;
"""

SQL_MARCAS = """
SELECT
    pro_idMarca,
    pro_descMarca
FROM dbo.tbProdutoMarcas;
"""

SQL_CATEGORIAS = """
SELECT
    pro_idCategoria,
    pro_descCategoria
FROM dbo.tbProdutoCategorias;
"""

SQL_SUBCATEGORIAS = """
SELECT
    pro_idSubCategoria,
    pro_descSubCategoria,
    pro_idCategoria
FROM dbo.tbProdutoSubCategorias;
"""


# ======================================================
# COLUNAS DESTINO (POSTGRES)
# ======================================================
COLS_PRODUTOS = [
    "pro_idproduto","pro_idprodutopai","pro_idloja",
    "pro_idsubcategoria","pro_idmarca","pro_idncm","pro_idmedida",
    "pro_idpagamento","pro_idcomissao","pro_idregproduto",
    "pro_tpitem","pro_origem",
    "pro_descproduto","pro_descvariacao","pro_tpbalanca","pro_dval",
    "pro_infadic","pro_status",
    "pro_cprodanp","pro_descanp",
    "pro_pglp","pro_pgnn","pro_pgni","pro_codif",
    "pro_pesobruto","pro_pesoliquido",
    "sys_idinsert","sys_idupdate","sys_dinsert","sys_dupdate",
    "pro_combpbio","pro_combindimport","pro_combcuforig",
    "pro_combporig","pro_combadrem",
    "pro_dimensaoaltura","pro_dimensaoprofundidade","pro_dimensaolargura",
]

COLS_MARCAS = ["pro_idmarca", "pro_descmarca"]
COLS_CATEGORIAS = ["pro_idcategoria", "pro_desccategoria"]
COLS_SUBCATEGORIAS = ["pro_idsubcategoria", "pro_descsubcategoria", "pro_idcategoria"]


# ======================================================
# HELPERS
# ======================================================
def _limpar_valores(registro: tuple):
    """Converte strings vazias em None."""
    reg = []
    for v in registro:
        if v == "":
            reg.append(None)
        else:
            reg.append(v)
    return tuple(reg)

def _sql_upsert_on_conflict(table_fullname: str, colunas: list[str], conflict_col: str) -> str:
    cols = ", ".join(colunas)
    placeholders = ", ".join(["%s"] * len(colunas))
    updates = ", ".join([f"{c} = EXCLUDED.{c}" for c in colunas if c != conflict_col])

    return f"""
        INSERT INTO {table_fullname} ({cols})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_col}) DO UPDATE SET
            {updates};
    """

def _fetch_registros_mssql(sql: str):
    mssql_hook = OdbcHook(
        odbc_conn_id="sqlserver_saurus",
        driver="ODBC Driver 17 for SQL Server",
    )
    return mssql_hook.get_records(sql)

def _garantir_schema_e_tabelas(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS elt_bronze;")

        # Marcas
        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.produto_marcas_raw (
              pro_idmarca INTEGER PRIMARY KEY,
              pro_descmarca TEXT
            );
        """)

        # Categorias
        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.produto_categorias_raw (
              pro_idcategoria INTEGER PRIMARY KEY,
              pro_desccategoria TEXT
            );
        """)

        # Subcategorias
        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.produto_subcategorias_raw (
              pro_idsubcategoria INTEGER PRIMARY KEY,
              pro_descsubcategoria TEXT,
              pro_idcategoria INTEGER
            );
        """)

        # Produtos (tabela já existe no seu projeto, mas garantimos o PK)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_bronze.produtos_raw (
              pro_idproduto INTEGER PRIMARY KEY,
              pro_idprodutopai INTEGER,
              pro_idloja INTEGER,
              pro_idsubcategoria INTEGER,
              pro_idmarca INTEGER,
              pro_idncm INTEGER,
              pro_idmedida INTEGER,
              pro_idpagamento INTEGER,
              pro_idcomissao INTEGER,
              pro_idregproduto INTEGER,
              pro_tpitem INTEGER,
              pro_origem INTEGER,
              pro_descproduto TEXT,
              pro_descvariacao TEXT,
              pro_tpbalanca INTEGER,
              pro_dval INTEGER,
              pro_infadic TEXT,
              pro_status INTEGER,
              pro_cprodanp TEXT,
              pro_descanp TEXT,
              pro_pglp NUMERIC,
              pro_pgnn NUMERIC,
              pro_pgni NUMERIC,
              pro_codif TEXT,
              pro_pesobruto NUMERIC,
              pro_pesoliquido NUMERIC,
              sys_idinsert INTEGER,
              sys_idupdate INTEGER,
              sys_dinsert TIMESTAMP,
              sys_dupdate TIMESTAMP,
              pro_combpbio INTEGER,
              pro_combindimport INTEGER,
              pro_combcuforig INTEGER,
              pro_combporig NUMERIC,
              pro_combadrem NUMERIC,
              pro_dimensaoaltura NUMERIC,
              pro_dimensaoprofundidade NUMERIC,
              pro_dimensaolargura NUMERIC
            );
        """)

        conn.commit()


# ======================================================
# TASKS BRONZE
# ======================================================
def carga_bronze_marcas():
    registros = _fetch_registros_mssql(SQL_MARCAS)
    if not registros:
        print("⚠️ Nenhuma marca retornada.")
        return

    registros = [_limpar_valores(r) for r in registros]

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()
    _garantir_schema_e_tabelas(conn)

    sql_upsert = _sql_upsert_on_conflict("elt_bronze.produto_marcas_raw", COLS_MARCAS, "pro_idmarca")

    print(f"🚀 Marcas: upsert {len(registros)} registros...")
    with conn.cursor() as cur:
        execute_batch(cur, sql_upsert, registros, page_size=5000)
    conn.commit()

    qtd = pg.get_first("SELECT count(*) FROM elt_bronze.produto_marcas_raw;")[0]
    print(f"🏁 Bronze Marcas OK | Linhas: {qtd}")


def carga_bronze_categorias():
    registros = _fetch_registros_mssql(SQL_CATEGORIAS)
    if not registros:
        print("⚠️ Nenhuma categoria retornada.")
        return

    registros = [_limpar_valores(r) for r in registros]

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()
    _garantir_schema_e_tabelas(conn)

    sql_upsert = _sql_upsert_on_conflict("elt_bronze.produto_categorias_raw", COLS_CATEGORIAS, "pro_idcategoria")

    print(f"🚀 Categorias: upsert {len(registros)} registros...")
    with conn.cursor() as cur:
        execute_batch(cur, sql_upsert, registros, page_size=5000)
    conn.commit()

    qtd = pg.get_first("SELECT count(*) FROM elt_bronze.produto_categorias_raw;")[0]
    print(f"🏁 Bronze Categorias OK | Linhas: {qtd}")


def carga_bronze_subcategorias():
    registros = _fetch_registros_mssql(SQL_SUBCATEGORIAS)
    if not registros:
        print("⚠️ Nenhuma subcategoria retornada.")
        return

    registros = [_limpar_valores(r) for r in registros]

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()
    _garantir_schema_e_tabelas(conn)

    sql_upsert = _sql_upsert_on_conflict("elt_bronze.produto_subcategorias_raw", COLS_SUBCATEGORIAS, "pro_idsubcategoria")

    print(f"🚀 Subcategorias: upsert {len(registros)} registros...")
    with conn.cursor() as cur:
        execute_batch(cur, sql_upsert, registros, page_size=5000)
    conn.commit()

    qtd = pg.get_first("SELECT count(*) FROM elt_bronze.produto_subcategorias_raw;")[0]
    print(f"🏁 Bronze Subcategorias OK | Linhas: {qtd}")


def carga_bronze_produtos():
    registros = _fetch_registros_mssql(SQL_PRODUTOS)
    if not registros:
        print("⚠️ Nenhum produto retornado.")
        return

    registros = [_limpar_valores(r) for r in registros]

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()
    _garantir_schema_e_tabelas(conn)

    sql_upsert = _sql_upsert_on_conflict("elt_bronze.produtos_raw", COLS_PRODUTOS, "pro_idproduto")

    print(f"🚀 Produtos: upsert {len(registros)} registros...")
    with conn.cursor() as cur:
        execute_batch(cur, sql_upsert, registros, page_size=5000)
    conn.commit()

    qtd = pg.get_first("SELECT count(*) FROM elt_bronze.produtos_raw;")[0]
    print(f"🏁 Bronze Produtos OK | Linhas: {qtd}")


# ======================================================
# DAG
# ======================================================
with DAG(
    dag_id="_internal__bronze_produtos_dimensoes",
    description="[INTERNAL] Bronze - Produtos + Dimensões (Marcas/Categorias/Subcategorias)",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "bronze", "produtos", "kiosk"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t_marcas = PythonOperator(
        task_id="carga_bronze_marcas",
        python_callable=carga_bronze_marcas,
    )

    t_categorias = PythonOperator(
        task_id="carga_bronze_categorias",
        python_callable=carga_bronze_categorias,
    )

    t_subcategorias = PythonOperator(
        task_id="carga_bronze_subcategorias",
        python_callable=carga_bronze_subcategorias,
    )

    t_produtos = PythonOperator(
        task_id="carga_bronze_produtos",
        python_callable=carga_bronze_produtos,
    )

    # ordem recomendada
    t_marcas >> t_categorias >> t_subcategorias >> t_produtos
