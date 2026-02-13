from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.odbc.hooks.odbc import OdbcHook
from psycopg2.extras import execute_batch


CONN_SRC_SQLSERVER = "sqlserver_saurus"
CONN_TGT_PG_BRONZE = "postgres_elt_bronze"

BRONZE_TABLE = "elt_bronze.cadastro_raw"

SQL_SRC = """
SELECT
  cad_idCadastro      AS cad_idcadastro,
  cad_idLoja          AS cad_idloja,
  cad_idPagamento     AS cad_idpagamento,
  cad_idRepresentante AS cad_idrepresentante,
  cad_idGrupo         AS cad_idgrupo,
  cad_idRegCadastro   AS cad_idregcadastro,
  cad_tpCadastro      AS cad_tpcadastro,
  cad_tpDoc           AS cad_tpdoc,
  cad_doc             AS cad_doc,
  cad_xNome           AS cad_xnome,
  cad_fant            AS cad_fant,
  cad_contato         AS cad_contato,
  cad_site            AS cad_site,
  cad_cnae            AS cad_cnae,
  cad_crt             AS cad_crt,
  cad_infAdic         AS cad_infadic,
  cad_status          AS cad_status,
  cad_indRevisao      AS cad_indrevisao,
  sys_idInsert        AS sys_idinsert,
  sys_idUpdate        AS sys_idupdate,
  sys_dInsert         AS sys_dhinsert,
  sys_dUpdate         AS sys_dhupdate,
  cad_dtNascimento    AS cad_dtnascimento,
  cad_idPlanoCredito  AS cad_idplanocredito,
  cad_idPlanoDebito   AS cad_idplanodebito
FROM dbo.tbCadastroDados
"""

COLS = [
  "cad_idcadastro","cad_idloja","cad_idpagamento","cad_idrepresentante","cad_idgrupo",
  "cad_idregcadastro","cad_tpcadastro","cad_tpdoc",
  "cad_doc","cad_xnome","cad_fant","cad_contato","cad_site",
  "cad_cnae","cad_crt","cad_infadic",
  "cad_status","cad_indrevisao",
  "sys_idinsert","sys_idupdate","sys_dhinsert","sys_dhupdate",
  "cad_dtnascimento","cad_idplanocredito","cad_idplanodebito"
]

DATETIME_COLS = ["sys_dhinsert", "sys_dhupdate", "cad_dtnascimento"]

UPSERT_SQL = f"""
INSERT INTO {BRONZE_TABLE} (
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
  cad_idplanodebito = EXCLUDED.cad_idplanodebito;
"""

def _to_py_or_none(x):
    """Converte NaN/NaT/strings 'NaT' para None e timestamps para datetime Python."""
    if x is None:
        return None
    # string literal vindo de algum lugar
    if isinstance(x, str) and x.strip().lower() == "nat":
        return None
    # pandas NaT / NaN
    if pd.isna(x):
        return None
    # Timestamp pandas -> datetime python
    if isinstance(x, pd.Timestamp):
        return x.to_pydatetime()
    return x


with DAG(
  dag_id="_internal__elt_bronze_cadastro_raw",
  start_date=datetime(2025, 1, 1),
  schedule=None,
  catchup=False,
  tags=["bronze", "cadastro", "sqlserver"],
) as dag:

  @task
  def extract_sqlserver_to_bronze():
    src = OdbcHook(
      odbc_conn_id=CONN_SRC_SQLSERVER,
      driver="ODBC Driver 17 for SQL Server",
    )
    tgt = PostgresHook(postgres_conn_id=CONN_TGT_PG_BRONZE)

    df = src.get_pandas_df(SQL_SRC)
    if df.empty:
      return {"rows": 0}

    df.columns = [c.lower() for c in df.columns]
    df = df[COLS]

    # Converte datetime via pandas (qualquer lixo vira NaT)
    for c in DATETIME_COLS:
      df[c] = pd.to_datetime(df[c], errors="coerce")

    # DEBUG rápido: quantos NaT existem antes de converter?
    nat_counts = {c: int(df[c].isna().sum()) for c in DATETIME_COLS}

    # >>> BLINDAGEM REAL: gera as tuplas manualmente, item a item
    rows = []
    for tup in df.itertuples(index=False, name=None):
      rows.append(tuple(_to_py_or_none(v) for v in tup))

    conn = tgt.get_conn()
    conn.autocommit = False
    try:
      with conn.cursor() as cur:
        execute_batch(cur, UPSERT_SQL, rows, page_size=5000)
      conn.commit()
    except Exception:
      conn.rollback()
      raise
    finally:
      conn.close()

    return {"rows": int(len(rows)), "nat_counts": nat_counts}

  extract_sqlserver_to_bronze()
