from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch

ENABLE_DAG = False  # True = aparece no Airflow | False = some do Airflow

SQL_ORIGEM = """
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

COLUNAS_DESTINO = [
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

# Só pra referência (não precisamos mais de índice por tipo aqui),
# mas mantive pra você evoluir depois se quiser validar tipos:
NUMERIC_OR_INT_IDX = {
    0,1,2,3,4,5,6,7,8,9,10,11,14,15,17,
    20,21,22,24,25,26,27,
    30,31,33,34,35,36,37
}

def _limpar_valores(registro: tuple):
    """Converte strings vazias em None (Postgres aceita NULL; numeric não aceita '')"""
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

    # Atualiza tudo, exceto a chave
    updates = ", ".join([f"{c} = EXCLUDED.{c}" for c in colunas if c != conflict_col])

    return f"""
        INSERT INTO {table_fullname} ({cols})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_col}) DO UPDATE SET
            {updates};
    """


def carga_bronze_produtos():
    # 1) Fonte: SQL Server
    mssql_hook = OdbcHook(
        odbc_conn_id="sqlserver_saurus",
        driver="ODBC Driver 17 for SQL Server",
    )

    print("🔌 Lendo dados do SQL Server (dbo.tbProdutoDados)...")
    registros = mssql_hook.get_records(SQL_ORIGEM)

    if not registros:
        print("⚠️ Nenhum registro retornado.")
        return

    print(f"✅ Registros lidos: {len(registros)}")

    # 2) Sanitiza "" -> None
    registros = [_limpar_valores(r) for r in registros]

    # 3) Destino: Postgres
    pg_hook = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg_hook.get_conn()

    sql_insert = _sql_upsert_on_conflict("elt_bronze.produtos_raw", COLUNAS_DESTINO, "pro_idproduto")

    print("🚀 Inserção incremental (sem TRUNCATE) com ON CONFLICT DO UPDATE...")
    with conn.cursor() as cur:
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS ux_produtos_raw_pro_idproduto
            ON elt_bronze.produtos_raw (pro_idproduto);
        """)
    conn.commit()

    qtd = pg_hook.get_first("SELECT count(*) FROM elt_bronze.produtos_raw;")[0]
    print(f"🏁 Bronze Produtos OK | Linhas na tabela: {qtd}")

if ENABLE_DAG:
    with DAG(
        dag_id="elt_bronze_produtos",
        description="Carga Bronze - Produtos (dbo.tbProdutoDados -> elt_bronze.produtos_raw)",
        start_date=datetime(2024, 12, 1),
        schedule=None,
        catchup=False,
        tags=["elt", "bronze", "produtos"],
    ) as dag:
        PythonOperator(
            task_id="carga_bronze_produtos",
            python_callable=carga_bronze_produtos,
        )
