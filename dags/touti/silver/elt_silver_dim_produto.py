from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch
import pandas as pd
import json
import hashlib


# ======================================================
# CONFIG
# ======================================================
EXCEL_PATH = "/usr/local/airflow/dags/files/dim_produto.xlsx"
MODO_RIGIDO = False  # False = registra e segue | True = registra e falha DAG

ORIGEM = "SAURUS"  # mantém como 'SAURUS' para rastrear fonte (mesmo lendo da Bronze)


# ======================================================
# UTILITÁRIOS (MESMO PADRÃO DO DIM_UNIDADES)
# ======================================================
def json_dumps_canonico(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def md5_text(s: str) -> str:
    if s is None:
        return None
    return hashlib.md5(s.encode("utf-8")).hexdigest()

def sanitize_df(df: pd.DataFrame) -> pd.DataFrame:
    return df.where(pd.notnull(df), None)


# ======================================================
# SQL (POSTGRES - BRONZE JOIN)
# ======================================================
SQL_BRONZE_JOIN = """
SELECT
  p.pro_idproduto       AS id_produto,
  p.pro_descproduto     AS produto_nome,
  m.pro_descmarca       AS marca,
  c.pro_desccategoria   AS categoria_macro,
  CASE
    WHEN s.pro_descsubcategoria = c.pro_desccategoria THEN NULL
    ELSE s.pro_descsubcategoria
  END                   AS subcategoria,
  p.pro_status          AS pro_status
FROM elt_bronze.produtos_raw p
LEFT JOIN elt_bronze.produto_marcas_raw m
  ON m.pro_idmarca = p.pro_idmarca
LEFT JOIN elt_bronze.produto_subcategorias_raw s
  ON s.pro_idsubcategoria = p.pro_idsubcategoria
LEFT JOIN elt_bronze.produto_categorias_raw c
  ON c.pro_idcategoria = s.pro_idcategoria;
"""


# ======================================================
# UPSERT SQL (SILVER BASE)
# ======================================================
COLS_BASE = [
    "origem", "id_produto", "produto_nome",
    "marca", "categoria_macro", "subcategoria", "pro_status"
]

def _sql_upsert(table: str, cols: list[str], conflict_cols: list[str]) -> str:
    cols_sql = ", ".join(cols)
    placeholders = ", ".join(["%s"] * len(cols))
    conflict_sql = ", ".join(conflict_cols)
    updates = ", ".join([f"{c} = EXCLUDED.{c}" for c in cols if c not in conflict_cols])

    return f"""
        INSERT INTO {table} ({cols_sql})
        VALUES ({placeholders})
        ON CONFLICT ({conflict_sql}) DO UPDATE SET
            {updates},
            dt_carga = now();
    """


# ======================================================
# SETUP (SCHEMAS/TABELAS/ÍNDICES)
# ======================================================
def _garantir_estruturas(conn):
    with conn.cursor() as cur:
        # Schemas
        cur.execute("CREATE SCHEMA IF NOT EXISTS elt_silver;")
        cur.execute("CREATE SCHEMA IF NOT EXISTS elt_controle;")

        # Cria tabela se não existir (versão mínima)
        cur.execute("""
        CREATE TABLE IF NOT EXISTS elt_silver.dim_produto (
            sk_produto BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            id_produto INTEGER,
            dt_carga TIMESTAMP DEFAULT now()
        );
        """)

        # 🔧 Garante TODAS as colunas (migração segura)
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS origem TEXT DEFAULT 'SAURUS';")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS produto_nome TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS marca TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS categoria_macro TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS subcategoria TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS pro_status INTEGER;")

        # campos enriquecidos via Excel
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS tipo_produto TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS linha_produto TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS publico_alvo TEXT;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS eh_produto_venda BOOLEAN;")
        cur.execute("ALTER TABLE elt_silver.dim_produto ADD COLUMN IF NOT EXISTS tipo_uso TEXT;")

        # Índice único (agora seguro)
        cur.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_produto_origem_id
        ON elt_silver.dim_produto (origem, id_produto);
        """)

        # Controle
        cur.execute("""
        CREATE TABLE IF NOT EXISTS elt_controle.produtos_divergentes (
            id_produto INTEGER NOT NULL,
            detalhes_diferencas JSONB NOT NULL,
            dt_carga TIMESTAMP NOT NULL DEFAULT now()
        );
        """)

        conn.commit()


# ======================================================
# TASK 1 — CARGA SILVER BASE (A PARTIR DO BRONZE)
# ======================================================
def carga_silver_dim_produto_base():
    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()

    _garantir_estruturas(conn)

    df = pd.read_sql(SQL_BRONZE_JOIN, conn)

    if df.empty:
        print("⚠️ Bronze join retornou 0 registros. Verifique a Bronze.")
        return

    # prepara registros
    df = sanitize_df(df)
    # injeta origem
    df.insert(0, "origem", ORIGEM)

    registros = list(df[COLS_BASE].itertuples(index=False, name=None))

    sql_upsert = _sql_upsert("elt_silver.dim_produto", COLS_BASE, ["origem", "id_produto"])

    with conn.cursor() as cur:
        execute_batch(cur, sql_upsert, registros, page_size=5000)
    conn.commit()

    qtd = pg.get_first("SELECT count(*) FROM elt_silver.dim_produto WHERE origem = %s;", parameters=(ORIGEM,))[0]
    print(f"✅ Silver base carregada/atualizada com sucesso. Linhas (origem={ORIGEM}): {qtd}")


# ======================================================
# TASK 2 — CONTROLE (EXCEL x SILVER)
#   - registra NOVO_NO_SAURUS (id na silver e não no excel)
#   - (pode evoluir depois pra divergência de nome etc.)
# ======================================================
def controle_produtos_excel_vs_silver():
    dt_carga = datetime.now()

    # Lê Excel
    df_excel = pd.read_excel(EXCEL_PATH)
    df_excel.columns = [c.strip() for c in df_excel.columns]

    if "id_produto" not in df_excel.columns:
        raise ValueError("Excel sem coluna 'id_produto'.")

    df_excel = df_excel.dropna(subset=["id_produto"]).copy()
    df_excel["id_produto"] = pd.to_numeric(df_excel["id_produto"], errors="coerce").astype("Int64")
    df_excel = df_excel.dropna(subset=["id_produto"]).copy()
    df_excel["id_produto"] = df_excel["id_produto"].astype(int)

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()

    _garantir_estruturas(conn)

    df_silver = pd.read_sql("""
        SELECT id_produto, produto_nome
        FROM elt_silver.dim_produto
        WHERE origem = %s
    """, conn, params=(ORIGEM,))

    if df_silver.empty:
        print("⚠️ Silver está vazia para origem SAURUS. Rode a task base antes.")
        return

    df_silver["id_produto"] = df_silver["id_produto"].astype(int)

    ids_excel = set(df_excel["id_produto"].tolist())
    ids_silver = set(df_silver["id_produto"].tolist())

    eventos_rows = []

    # IDs que existem na Silver (Saurus/Bronze) mas não no Excel
    novos = sorted(list(ids_silver - ids_excel))
    if novos:
        payloads = [{
            "tipo_evento": "AUDITORIA_EXCEL_VS_SILVER",
            "tipo_divergencia": "NOVO_NO_SAURUS",
            "id_produto": int(i),
            "dt_carga": str(dt_carga),
        } for i in novos]

        df_evt = pd.DataFrame({
            "id_produto": [p["id_produto"] for p in payloads],
            "detalhes_json": [json_dumps_canonico(p) for p in payloads],
        })
        df_evt["hash_evento"] = df_evt["detalhes_json"].apply(md5_text)
        eventos_rows.append(df_evt)

    if not eventos_rows:
        print("✅ Controle Produtos OK — nenhum evento novo.")
        return

    df_eventos = pd.concat(eventos_rows, ignore_index=True)
    df_eventos = sanitize_df(df_eventos)
    df_eventos = df_eventos.drop_duplicates(subset=["id_produto", "hash_evento"])

    # Delta contra o que já existe no controle (por hash do JSON)
    df_existentes = pd.read_sql("""
        SELECT id_produto, md5(detalhes_diferencas::text) AS hash_existente
        FROM elt_controle.produtos_divergentes
        WHERE id_produto = ANY(%(ids)s)
    """, conn, params={"ids": df_eventos["id_produto"].astype(int).unique().tolist()})

    df_delta = df_eventos.merge(
        df_existentes,
        left_on=["id_produto", "hash_evento"],
        right_on=["id_produto", "hash_existente"],
        how="left"
    )
    df_delta = df_delta[df_delta["hash_existente"].isna()].copy()

    if df_delta.empty:
        print("✅ Controle Produtos OK — eventos já existentes (sem delta).")
        return

    records = list(
        df_delta[["id_produto", "detalhes_json"]]
        .assign(dt_carga=dt_carga)
        .itertuples(index=False, name=None)
    )

    with conn.cursor() as cur:
        execute_batch(
            cur,
            """
            INSERT INTO elt_controle.produtos_divergentes
            (id_produto, detalhes_diferencas, dt_carga)
            VALUES (%s, %s::jsonb, %s)
            """,
            records,
            page_size=1000
        )
    conn.commit()

    msg = f"⚠️ {len(records)} evento(s) registrados em elt_controle.produtos_divergentes."
    print(msg)

    if MODO_RIGIDO:
        raise ValueError(msg)


# ======================================================
# TASK 3 — APLICA EXCEL NA SILVER (ENRIQUECE)
#   - Atualiza só as colunas extras (não mexe em nome/marca/categoria/subcategoria)
# ======================================================
def aplicar_excel_enriquecimento_na_silver():
    df_excel = pd.read_excel(EXCEL_PATH)
    df_excel.columns = [c.strip() for c in df_excel.columns]

    obrig = {"id_produto"}
    if not obrig.issubset(set(df_excel.columns)):
        raise ValueError("Excel precisa ter coluna 'id_produto'.")

    # colunas que vamos usar do excel (se não existir, vira None)
    cols_extra = ["tipo_produto", "linha_produto", "publico_alvo", "eh_produto_venda", "tipo_uso"]

    df_excel = df_excel.dropna(subset=["id_produto"]).copy()
    df_excel["id_produto"] = pd.to_numeric(df_excel["id_produto"], errors="coerce").astype("Int64")
    df_excel = df_excel.dropna(subset=["id_produto"]).copy()
    df_excel["id_produto"] = df_excel["id_produto"].astype(int)

    # garante todas as colunas extras no DF
    for c in cols_extra:
        if c not in df_excel.columns:
            df_excel[c] = None

    # normaliza boolean (aceita 0/1, True/False, "SIM"/"NAO")
    def _to_bool(v):
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        if isinstance(v, bool):
            return v
        s = str(v).strip().upper()
        if s in ("1", "TRUE", "VERDADEIRO", "SIM", "S"):
            return True
        if s in ("0", "FALSE", "FALSO", "NAO", "NÃO", "N"):
            return False
        return None

    df_excel["eh_produto_venda"] = df_excel["eh_produto_venda"].apply(_to_bool)

    df_excel = sanitize_df(df_excel)

    pg = PostgresHook(postgres_conn_id="postgres_elt_bronze")
    conn = pg.get_conn()

    _garantir_estruturas(conn)

    # Monta records para UPDATE em lote
    # atualiza SOMENTE extras e dt_carga
    records = list(
        df_excel[["tipo_produto", "linha_produto", "publico_alvo", "eh_produto_venda", "tipo_uso", "id_produto"]]
        .itertuples(index=False, name=None)
    )

    sql_update = """
        UPDATE elt_silver.dim_produto
        SET
          tipo_produto = %s,
          linha_produto = %s,
          publico_alvo = %s,
          eh_produto_venda = %s,
          tipo_uso = %s,
          dt_carga = now()
        WHERE origem = %s
          AND id_produto = %s;
    """

    # injeta origem no final de cada tupla
    records = [r[:-1] + (ORIGEM, r[-1]) for r in records]

    with conn.cursor() as cur:
        execute_batch(cur, sql_update, records, page_size=2000)
    conn.commit()

    print(f"✅ Enriquecimento aplicado na Silver via Excel. Linhas processadas: {len(records)}")


# ======================================================
# DAG
# ======================================================
with DAG(
    dag_id="_internal__silver_dim_produto",
    description="[INTERNAL] Silver dim_produto (base via Bronze join) + controle Excel + enriquecimento",
    start_date=datetime(2024, 12, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "produtos", "kiosk"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    t1 = PythonOperator(
        task_id="carga_silver_dim_produto_base",
        python_callable=carga_silver_dim_produto_base,
    )

    t2 = PythonOperator(
        task_id="controle_produtos_excel_vs_silver",
        python_callable=controle_produtos_excel_vs_silver,
    )

    t3 = PythonOperator(
        task_id="aplicar_excel_enriquecimento_na_silver",
        python_callable=aplicar_excel_enriquecimento_na_silver,
    )

    t1 >> t2 >> t3
