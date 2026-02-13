from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# =========================================================
# Config (YES) - DIM PRODUTOS
# =========================================================
PG_DW_CONN_ID = "postgres_yes"          # seu DW (onde fica elt_silver)
PG_CHEFE_CONN_ID = "postgres_yes_lucas" # Postgres do chefe (public.produtos_yes)

LOAD_MODE = "INCR"  # "FULL" (primeira carga via chefe) | "INCR" (diário via Saurus/Bronze)

BRONZE_SCHEMA = "elt_bronze"
SILVER_SCHEMA = "elt_silver"

BRAND = "YES"

# FULL (chefe)
CHEFE_PROD_TABLE = "public.produtos_yes"

# INCR (saurus)
SOURCE_SYSTEM_SAURUS = "saurus"

BRONZE_PROD = f"{BRONZE_SCHEMA}.produtos_raw"
BRONZE_SUB  = f"{BRONZE_SCHEMA}.produto_subcategorias_raw"
BRONZE_CAT  = f"{BRONZE_SCHEMA}.produto_categorias_raw"
BRONZE_MAR  = f"{BRONZE_SCHEMA}.produto_marcas_raw"

SILVER_DIM  = f"{SILVER_SCHEMA}.dim_produtos"


def _pg_dw() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_DW_CONN_ID)


def _pg_chefe() -> PostgresHook:
    return PostgresHook(postgres_conn_id=PG_CHEFE_CONN_ID)


# =========================================================
# DDL
# =========================================================
def ensure_dim_table(**_):
    """
    OBS: removemos idsubcategoria/subcategoria.
    Agora o canônico é: idcategoria/categoria.
    """
    _pg_dw().run(f"""
    CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA};

    CREATE TABLE IF NOT EXISTS {SILVER_DIM} (
        idproduto       BIGINT PRIMARY KEY,
        produto         TEXT,
        status          INTEGER,

        idmarca         BIGINT,
        marca           TEXT,

        idcategoria     BIGINT,
        categoria       TEXT,

        sys_idinsert    INTEGER,
        sys_dupdate     TIMESTAMP,

        brand           TEXT NOT NULL DEFAULT '{BRAND}',
        source_system   TEXT,

        is_legado       BOOLEAN NOT NULL DEFAULT FALSE,
        last_seen_at    TIMESTAMP,
        loaded_at       TIMESTAMP NOT NULL DEFAULT now()
    );

    -- garante colunas caso já exista
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS produto        TEXT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS status         INTEGER;

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS idmarca        BIGINT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS marca          TEXT;

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS idcategoria    BIGINT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS categoria      TEXT;

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS sys_idinsert   INTEGER;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS sys_dupdate    TIMESTAMP;

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS brand          TEXT;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS source_system  TEXT;

    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS is_legado      BOOLEAN NOT NULL DEFAULT FALSE;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS last_seen_at   TIMESTAMP;
    ALTER TABLE {SILVER_DIM} ADD COLUMN IF NOT EXISTS loaded_at      TIMESTAMP NOT NULL DEFAULT now();
    """)


def preparar_full(**_):
    """
    FULL (chefe) = foto completa do DW do chefe.
    Então a silver começa do zero.
    """
    if LOAD_MODE == "FULL":
        _pg_dw().run(f"TRUNCATE TABLE {SILVER_DIM};")
        print("🧱 FULL: TRUNCATE dim_produtos")


# =========================================================
# FULL (chefe -> silver)
# =========================================================
def full_from_chefe(**_):
    """
    FULL: carrega a dim a partir do Postgres do chefe.
    Chefe tem: idproduto, produto, idcategoria, categoria, status
    """
    if LOAD_MODE != "FULL":
        print("ℹ️ LOAD_MODE != FULL, pulando full_from_chefe")
        return

    dw = _pg_dw()
    chefe = _pg_chefe()

    rows = chefe.get_records(f"""
        SELECT
            idproduto::bigint,
            produto::text,
            status::int,
            idcategoria::bigint,
            categoria::text
        FROM {CHEFE_PROD_TABLE}
        ORDER BY idproduto;
    """)

    if not rows:
        raise Exception(f"FULL chefe retornou 0 linhas em {CHEFE_PROD_TABLE}")

    conn = dw.get_conn()
    cur = conn.cursor()
    from psycopg2.extras import execute_values

    sql = f"""
        INSERT INTO {SILVER_DIM} (
            idproduto, produto, status,
            idcategoria, categoria,
            brand, source_system,
            is_legado, last_seen_at, loaded_at
        )
        VALUES %s
        ON CONFLICT (idproduto) DO UPDATE SET
            produto       = EXCLUDED.produto,
            status        = EXCLUDED.status,
            idcategoria   = EXCLUDED.idcategoria,
            categoria     = EXCLUDED.categoria,
            brand         = EXCLUDED.brand,
            source_system = EXCLUDED.source_system,
            is_legado     = EXCLUDED.is_legado,
            last_seen_at  = EXCLUDED.last_seen_at,
            loaded_at     = now();
    """

    now = datetime.now()
    payload = [
        (idp, prod, st, idcat, cat, BRAND, "legado_chefe", True, None, now)
        for (idp, prod, st, idcat, cat) in rows
    ]

    execute_values(cur, sql, payload, page_size=10_000)
    conn.commit()
    cur.close()
    conn.close()

    print(f"✅ FULL chefe -> silver ok | linhas={len(payload)}")


# =========================================================
# INCR (bronze/saurus -> silver)
# =========================================================
def upsert_from_bronze(**_):
    """
    INCR: bronze (saurus) -> dim.
    Agora já traz idcategoria via join com tbProdutoSubCategorias (BRONZE_SUB).
    """
    if LOAD_MODE != "INCR":
        print("ℹ️ LOAD_MODE != INCR, pulando upsert_from_bronze")
        return

    guard = f"""
    WHERE
        COALESCE(EXCLUDED.sys_idinsert, 0) > COALESCE({SILVER_DIM}.sys_idinsert, 0)
        OR COALESCE(EXCLUDED.sys_dupdate, '1900-01-01'::timestamp) > COALESCE({SILVER_DIM}.sys_dupdate, '1900-01-01'::timestamp)
        OR COALESCE(EXCLUDED.status, -1) <> COALESCE({SILVER_DIM}.status, -1)
        OR COALESCE(EXCLUDED.produto, '') <> COALESCE({SILVER_DIM}.produto, '')
        OR COALESCE(EXCLUDED.idmarca, -1) <> COALESCE({SILVER_DIM}.idmarca, -1)
        OR COALESCE(EXCLUDED.idcategoria, -1) <> COALESCE({SILVER_DIM}.idcategoria, -1)
    """

    _pg_dw().run(f"""
    INSERT INTO {SILVER_DIM} (
        idproduto, produto, status,
        idmarca, idcategoria,
        sys_idinsert, sys_dupdate,
        brand, source_system,
        is_legado,
        last_seen_at, loaded_at
    )
    SELECT
        p.pro_idproduto::bigint       AS idproduto,
        p.pro_descproduto::text       AS produto,
        p.pro_status::int             AS status,
        p.pro_idmarca::bigint         AS idmarca,

        -- produto aponta para subcategoria (pro_idsubcategoria),
        -- então buscamos a categoria "pai" na tbProdutoSubCategorias:
        s.pro_idcategoria::bigint     AS idcategoria,

        p.sys_idinsert::int           AS sys_idinsert,
        p.sys_dupdate::timestamp      AS sys_dupdate,
        p.brand::text                 AS brand,
        p.source_system::text         AS source_system,
        FALSE                         AS is_legado,
        now()                         AS last_seen_at,
        now()                         AS loaded_at
    FROM {BRONZE_PROD} p
    LEFT JOIN {BRONZE_SUB} s
      ON s.brand = p.brand
     AND s.source_system = p.source_system
     AND s.pro_idsubcategoria::bigint = p.pro_idsubcategoria::bigint
    WHERE p.brand = %s
      AND p.source_system = %s
    ON CONFLICT (idproduto) DO UPDATE SET
        produto        = EXCLUDED.produto,
        status         = EXCLUDED.status,
        idmarca        = EXCLUDED.idmarca,
        idcategoria    = EXCLUDED.idcategoria,
        sys_idinsert   = EXCLUDED.sys_idinsert,
        sys_dupdate    = EXCLUDED.sys_dupdate,
        brand          = EXCLUDED.brand,
        source_system  = EXCLUDED.source_system,

        -- não deixar o legado virar não-legado
        is_legado      = {SILVER_DIM}.is_legado,

        last_seen_at   = EXCLUDED.last_seen_at,
        loaded_at      = now()
    {guard};
    """, parameters=(BRAND, SOURCE_SYSTEM_SAURUS))


def refresh_joins(**_):
    """
    Atualiza descrições:
      - categoria vem de BRONZE_CAT via idcategoria
      - marca vem de BRONZE_MAR via idmarca
    Sem destruir o legado:
      - COALESCE(..., d.categoria/d.marca) preserva valores do chefe
        quando o saurus não tem.
    """
    _pg_dw().run(f"""
    UPDATE {SILVER_DIM} d
    SET
        categoria = COALESCE(c.pro_desccategoria, d.categoria),
        marca     = COALESCE(m.pro_descmarca, d.marca),
        loaded_at = now()
    FROM {BRONZE_PROD} p
    LEFT JOIN {BRONZE_SUB} s
      ON s.brand = p.brand
     AND s.source_system = p.source_system
     AND s.pro_idsubcategoria::bigint = p.pro_idsubcategoria::bigint
    LEFT JOIN {BRONZE_CAT} c
      ON c.brand = p.brand
     AND c.source_system = p.source_system
     AND c.pro_idcategoria::bigint = s.pro_idcategoria::bigint
    LEFT JOIN {BRONZE_MAR} m
      ON m.brand = p.brand
     AND m.source_system = p.source_system
     AND m.pro_idmarca::bigint = p.pro_idmarca::bigint
    WHERE d.idproduto = p.pro_idproduto::bigint
      AND p.brand = %s
      AND p.source_system = %s;
    """, parameters=(BRAND, SOURCE_SYSTEM_SAURUS))


def deactivate_missing_from_saurus(**_):
    """
    INCR: se sumiu do saurus (não está na bronze), marca status=1.
    Preserva legado: nunca desativa is_legado=true
    """
    if LOAD_MODE != "INCR":
        print("ℹ️ LOAD_MODE != INCR, pulando deactivate_missing_from_saurus")
        return

    _pg_dw().run(f"""
    UPDATE {SILVER_DIM} d
    SET
        status = 1,
        loaded_at = now()
    WHERE d.brand = %s
      AND COALESCE(d.is_legado, FALSE) = FALSE
      AND NOT EXISTS (
        SELECT 1
        FROM {BRONZE_PROD} p
        WHERE p.brand = d.brand
          AND p.source_system = %s
          AND p.pro_idproduto::bigint = d.idproduto
      )
      AND COALESCE(d.status, 0) <> 1;
    """, parameters=(BRAND, SOURCE_SYSTEM_SAURUS))


def quick_checks(**_):
    pg = _pg_dw()
    total = pg.get_first(f"SELECT COUNT(*) FROM {SILVER_DIM};")[0]
    legado = pg.get_first(f"SELECT COUNT(*) FROM {SILVER_DIM} WHERE is_legado IS TRUE;")[0]
    saurus = pg.get_first(
        f"SELECT COUNT(*) FROM {SILVER_DIM} WHERE source_system=%s;",
        parameters=(SOURCE_SYSTEM_SAURUS,),
    )[0]
    print(f"✅ dim_produtos total={total} | legado={legado} | saurus_in_dim={saurus} | LOAD_MODE={LOAD_MODE}")


# =========================================================
# DAG
# =========================================================
with DAG(
    dag_id="_internal__silver_dim_produtos_yes",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["_internal", "silver", "yes", "produtos"],
    is_paused_upon_creation=True,
) as dag:

    t0 = PythonOperator(task_id="ensure_dim_table", python_callable=ensure_dim_table)
    t1 = PythonOperator(task_id="preparar_full", python_callable=preparar_full)

    t2_full = PythonOperator(task_id="full_from_chefe", python_callable=full_from_chefe)

    t2_incr = PythonOperator(task_id="upsert_from_bronze", python_callable=upsert_from_bronze)
    t3 = PythonOperator(task_id="refresh_joins", python_callable=refresh_joins)
    t4 = PythonOperator(task_id="deactivate_missing_from_saurus", python_callable=deactivate_missing_from_saurus)

    t5 = PythonOperator(task_id="quick_checks", python_callable=quick_checks)

    t0 >> t1 >> t2_full >> t2_incr >> t3 >> t4 >> t5
