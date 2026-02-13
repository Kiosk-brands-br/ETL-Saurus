from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


# =========================
# CONFIG
# =========================
CONN_ETL = "postgres_elt_bronze"  # seu Postgres do DW (bronze+dw no mesmo)
CSV_PATH = "/usr/local/airflow/dags/files/unidades_id_map_seed.csv"

CRIADO_POR = "seed_csv_one_shot"
MOTIVO = "seed_inicial_csv"

# Se quiser "resetar e recarregar", deixe True (vai TRUNCATE antes)
TRUNCATE_ANTES = False


def seed_unidades_id_map_from_csv():
    pg = PostgresHook(postgres_conn_id=CONN_ETL)
    conn = pg.get_conn()

    # 1) lê CSV
    df = pd.read_csv(CSV_PATH)

    # normaliza colunas esperadas
    expected = {"source_loj_idloja", "canonical_loj_idloja"}
    missing = expected - set(df.columns)
    if missing:
        raise ValueError(f"CSV sem colunas obrigatórias: {sorted(list(missing))}. "
                         f"Esperado: {sorted(list(expected))}")

    # is_active / motivo / criado_por podem existir no CSV, mas não são obrigatórias
    if "is_active" not in df.columns:
        df["is_active"] = True
    if "motivo" not in df.columns:
        df["motivo"] = MOTIVO
    if "criado_por" not in df.columns:
        df["criado_por"] = CRIADO_POR

    # 2) limpeza e tipos
    df = df.dropna(subset=["source_loj_idloja", "canonical_loj_idloja"]).copy()
    df["source_loj_idloja"] = pd.to_numeric(df["source_loj_idloja"], errors="coerce")
    df["canonical_loj_idloja"] = pd.to_numeric(df["canonical_loj_idloja"], errors="coerce")
    df = df.dropna(subset=["source_loj_idloja", "canonical_loj_idloja"]).copy()

    df["source_loj_idloja"] = df["source_loj_idloja"].astype("int64")
    df["canonical_loj_idloja"] = df["canonical_loj_idloja"].astype("int64")

    # 3) valida duplicidade no CSV
    dup = df.duplicated(subset=["source_loj_idloja"]).sum()
    if dup > 0:
        exemplos = (
            df[df.duplicated(subset=["source_loj_idloja"], keep=False)]
            .sort_values("source_loj_idloja")
            .head(20)[["source_loj_idloja", "canonical_loj_idloja"]]
            .to_dict("records")
        )
        raise ValueError(f"CSV tem duplicidade de source_loj_idloja (qtd={dup}). Exemplos: {exemplos}")

    # 4) cria estrutura se não existir
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS elt_controle;")

        cur.execute("""
            CREATE TABLE IF NOT EXISTS elt_controle.unidades_id_map (
              source_loj_idloja     BIGINT PRIMARY KEY,
              canonical_loj_idloja  BIGINT NOT NULL,
              is_active             BOOLEAN NOT NULL DEFAULT TRUE,
              motivo                TEXT,
              criado_por            TEXT,
              criado_em             TIMESTAMP NOT NULL DEFAULT now()
            );
        """)

        # se quiser “resetar”
        if TRUNCATE_ANTES:
            cur.execute("TRUNCATE TABLE elt_controle.unidades_id_map;")

    conn.commit()

    # 5) insere (sem sobrescrever manual)
    #    - se já existir source_loj_idloja, NÃO mexe (manual > seed)
    records = list(
        df[["source_loj_idloja", "canonical_loj_idloja", "is_active", "motivo", "criado_por"]]
        .itertuples(index=False, name=None)
    )

    if not records:
        print("⚠️ CSV não trouxe registros válidos após limpeza.")
        return

    insert_sql = """
        INSERT INTO elt_controle.unidades_id_map
            (source_loj_idloja, canonical_loj_idloja, is_active, motivo, criado_por)
        VALUES %s
        ON CONFLICT (source_loj_idloja) DO NOTHING;
    """

    with conn.cursor() as cur:
        execute_values(cur, insert_sql, records, page_size=5000)

    conn.commit()

    total = pg.get_first("SELECT count(*) FROM elt_controle.unidades_id_map;")[0]
    print(f"✅ Seed concluído. Inseridos (tentativa): {len(records)} | Total na tabela: {total}")


with DAG(
    dag_id="_internal__seed_unidades_id_map",
    description="[ONE-SHOT] Seed elt_controle.unidades_id_map a partir de CSV (não sobrescreve manual)",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "seed", "unidades", "controle"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    seed = PythonOperator(
        task_id="seed_unidades_id_map_from_csv",
        python_callable=seed_unidades_id_map_from_csv,
    )

    seed
