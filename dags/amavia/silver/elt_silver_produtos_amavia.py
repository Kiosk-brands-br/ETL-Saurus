from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


PG_CONN_ID = "postgres_amavia"  # DW (postgres_amavia)

BRONZE_SCHEMA = "elt_bronze"
SILVER_SCHEMA = "elt_silver"

BRONZE_PROD = f"{BRONZE_SCHEMA}.produtos_raw"
BRONZE_CAT  = f"{BRONZE_SCHEMA}.produto_categorias_raw"
BRONZE_MAR  = f"{BRONZE_SCHEMA}.produto_marcas_raw"

SILVER_DIM  = f"{SILVER_SCHEMA}.dim_produtos"


def _pg() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CONN_ID)


def ensure_dim_table(**_):
    """
    Mantém a dim pronta pro modelo "legado + manutenção".
    """
    _pg().run(f"""
    CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA};

    CREATE TABLE IF NOT EXISTS {SILVER_DIM} (
        idproduto     BIGINT PRIMARY KEY,
        produto       TEXT,
        idcategoria   BIGINT,
        categoria     TEXT,
        status        INTEGER,
        idmarca       BIGINT,
        marca         TEXT,
        sys_idinsert  INTEGER,
        sys_dupdate   TIMESTAMP,
        is_legado     BOOLEAN NOT NULL DEFAULT FALSE,
        last_seen_at  TIMESTAMP,
        loaded_at     TIMESTAMP NOT NULL DEFAULT now()
    );

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS idcategoria  BIGINT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS categoria    TEXT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS status       INTEGER;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS idmarca      BIGINT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS marca        TEXT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS sys_idinsert INTEGER;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS sys_dupdate  TIMESTAMP;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS is_legado    BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMP;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS loaded_at    TIMESTAMP NOT NULL DEFAULT now();
    """)


def upsert_from_bronze(**_):
    """
    Incremental "bronze espelho" -> dim_produtos.

    Regras importantes:
    - Se existe na bronze e não existe na dim => INSERT (não afeta legado)
    - Se existe na bronze e já existe na dim => UPDATE (pode atualizar status e descrições base)
    - Marca last_seen_at = now() pra tudo que veio na bronze
    """
    _pg().run(f"""
    INSERT INTO {SILVER_DIM} (
        idproduto, produto, status, idmarca, idcategoria, sys_idinsert, sys_dupdate,
        last_seen_at, loaded_at
    )
    SELECT
        p.pro_idproduto::bigint        AS idproduto,
        p.pro_descproduto::text        AS produto,
        p.pro_status::int              AS status,
        p.pro_idmarca::bigint          AS idmarca,
        p.pro_idsubcategoria::bigint   AS idcategoria,
        p.sys_idinsert::int            AS sys_idinsert,
        p.sys_dupdate::timestamp       AS sys_dupdate,
        now()                          AS last_seen_at,
        now()                          AS loaded_at
    FROM {BRONZE_PROD} p
    ON CONFLICT (idproduto) DO UPDATE SET
        produto      = EXCLUDED.produto,
        status       = EXCLUDED.status,
        idmarca      = EXCLUDED.idmarca,
        idcategoria  = EXCLUDED.idcategoria,
        sys_idinsert = EXCLUDED.sys_idinsert,
        sys_dupdate  = EXCLUDED.sys_dupdate,
        last_seen_at = EXCLUDED.last_seen_at,
        loaded_at    = now()
    WHERE
        -- Atualiza se mudou conteúdo OU se mudou status (mesmo sem sys_idinsert maior)
        COALESCE(EXCLUDED.sys_idinsert, 0) > COALESCE({SILVER_DIM}.sys_idinsert, 0)
        OR COALESCE(EXCLUDED.sys_dupdate, '1900-01-01'::timestamp) > COALESCE({SILVER_DIM}.sys_dupdate, '1900-01-01'::timestamp)
        OR COALESCE(EXCLUDED.status, -1) <> COALESCE({SILVER_DIM}.status, -1)
        OR COALESCE(EXCLUDED.produto, '') <> COALESCE({SILVER_DIM}.produto, '');
    """)


def refresh_joins(**_):
    """
    Atualiza descrições de categoria e marca
    a partir das tabelas bronze reais.
    """
    _pg().run(f"""
    UPDATE {SILVER_DIM} d
    SET
        categoria = c.pro_desccategoria,
        marca     = m.pro_descmarca,
        loaded_at = now()
    FROM {BRONZE_PROD} p
    LEFT JOIN {BRONZE_CAT} c
        ON c.pro_idcategoria::bigint = p.pro_idsubcategoria::bigint
    LEFT JOIN {BRONZE_MAR} m
        ON m.pro_idmarca::bigint = p.pro_idmarca::bigint
    WHERE d.idproduto = p.pro_idproduto::bigint
      AND (
        d.categoria IS DISTINCT FROM c.pro_desccategoria
        OR d.marca  IS DISTINCT FROM m.pro_descmarca
      );
    """)



def deactivate_missing_from_saurus(**_):
    """
    Se sumiu do Saurus (não está mais na bronze), desativa na dim.
    Regra: status = 1 e atualiza loaded_at.

    ⚠️ Não apaga nada. Apenas marca como desativado.
    """
    _pg().run(f"""
    UPDATE {SILVER_DIM} d
    SET
        status = 1,
        loaded_at = now()
    WHERE NOT EXISTS (
        SELECT 1
        FROM {BRONZE_PROD} p
        WHERE p.pro_idproduto::bigint = d.idproduto
    )
    AND COALESCE(d.status, 0) <> 1;
    """)


def quick_checks(**_):
    pg = _pg()
    total = pg.get_first(f"SELECT COUNT(*) FROM {SILVER_DIM};")[0]
    ativos = pg.get_first(f"SELECT COUNT(*) FROM {SILVER_DIM} WHERE status = 0;")[0]
    inativos = pg.get_first(f"SELECT COUNT(*) FROM {SILVER_DIM} WHERE status = 1;")[0]
    sem_bronze = pg.get_first(f"""
        SELECT COUNT(*)
        FROM {SILVER_DIM} d
        WHERE NOT EXISTS (
            SELECT 1 FROM {BRONZE_PROD} p WHERE p.pro_idproduto::bigint = d.idproduto
        );
    """)[0]
    print(f"✅ dim_produtos total={total} | ativos={ativos} | inativos={inativos} | fora_do_saurus={sem_bronze}")


with DAG(
    dag_id="_internal__silver_dim_produtos_amavia",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # depois você troca pra diário
    catchup=False,
    max_active_runs=1,
    tags=["_internal", "silver", "amavia", "produtos"],
    is_paused_upon_creation=True,
) as dag:

    t0 = PythonOperator(task_id="ensure_dim_table", python_callable=ensure_dim_table)
    t1 = PythonOperator(task_id="upsert_from_bronze", python_callable=upsert_from_bronze)
    t2 = PythonOperator(task_id="refresh_joins", python_callable=refresh_joins)
    t3 = PythonOperator(task_id="deactivate_missing_from_saurus", python_callable=deactivate_missing_from_saurus)
    t4 = PythonOperator(task_id="quick_checks", python_callable=quick_checks)

    t0 >> t1 >> t2 >> t3 >> t4
