from __future__ import annotations

from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

# ====== CONEXÕES ======
SRC_CONN_ID = "postgres_amavia_lucas"   # banco do chefe (amavia_db)
TGT_CONN_ID = "postgres_amavia"         # seu banco (postgres_amavia)

# ====== ORIGEM / DESTINO ======
SRC_SCHEMA = "public"
SRC_TABLE  = "silverfato_amavia"        # ajuste se no amavia_db estiver em outro schema

TGT_SCHEMA = "elt_silver"
TGT_TABLE  = "silver_fato_amavia"

FETCH_CHUNK = 50_000
INSERT_BATCH = 10_000
VALUES_PAGE_SIZE = 1000

COLS = [
    "rel_idprod","rel_idmov","rel_idsessao","rel_idcaixa","rel_idloja","rel_tpmov",
    "rel_idcadastro","rel_idvendedor","rel_idproduto","rel_nnf","rel_dhemi",
    "sum_vtotal","rel_qcom","is_legado","sk_fato","loaded_at",
]

def _pg_src() -> PostgresHook:
    return PostgresHook(postgres_conn_id=SRC_CONN_ID)

def _pg_tgt() -> PostgresHook:
    return PostgresHook(postgres_conn_id=TGT_CONN_ID)

def ensure_cols_and_indexes(**_):
    pg = _pg_tgt()
    pg.run(f"""
      ALTER TABLE {TGT_SCHEMA}.{TGT_TABLE}
        ADD COLUMN IF NOT EXISTS is_legado SMALLINT NOT NULL DEFAULT 0;

      ALTER TABLE {TGT_SCHEMA}.{TGT_TABLE}
        ADD COLUMN IF NOT EXISTS sk_fato TEXT;

      ALTER TABLE {TGT_SCHEMA}.{TGT_TABLE}
        ADD COLUMN IF NOT EXISTS loaded_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT now();

      CREATE INDEX IF NOT EXISTS ix_{TGT_TABLE}_dhemi
        ON {TGT_SCHEMA}.{TGT_TABLE}(rel_dhemi);

      CREATE INDEX IF NOT EXISTS ix_{TGT_TABLE}_lookup
        ON {TGT_SCHEMA}.{TGT_TABLE}(rel_idprod, rel_idmov, rel_idloja);

      CREATE INDEX IF NOT EXISTS ix_{TGT_TABLE}_hist_key
        ON {TGT_SCHEMA}.{TGT_TABLE}(rel_idprod, rel_idmov, rel_idsessao);

      CREATE INDEX IF NOT EXISTS ix_{TGT_TABLE}_sk_fato
        ON {TGT_SCHEMA}.{TGT_TABLE}(sk_fato);

      CREATE INDEX IF NOT EXISTS ix_{TGT_TABLE}_is_legado
        ON {TGT_SCHEMA}.{TGT_TABLE}(is_legado);
    """)

def assert_source_exists(**_):
    pg = _pg_src()
    exists = pg.get_first(f"""
      SELECT EXISTS (
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = '{SRC_SCHEMA}'
          AND table_name = '{SRC_TABLE}'
      );
    """)[0]
    if not exists:
        raise Exception(
            f"Fonte não existe em {SRC_CONN_ID}: {SRC_SCHEMA}.{SRC_TABLE}. "
            "Ajuste SRC_SCHEMA/SRC_TABLE."
        )

def truncate_target(**_):
    _pg_tgt().run(f"TRUNCATE TABLE {TGT_SCHEMA}.{TGT_TABLE} RESTART IDENTITY;")

def full_load_from_boss_silver(**_):
    src = _pg_src()
    tgt = _pg_tgt()

    src_conn = src.get_conn()
    tgt_conn = tgt.get_conn()

    src_conn.autocommit = False
    tgt_conn.autocommit = False

    src_cur = None
    tgt_cur = None

    try:
        # cursores
        src_cur = src_conn.cursor(name="csr_src_silver")
        src_cur.itersize = FETCH_CHUNK
        tgt_cur = tgt_conn.cursor()

        # SELECT no SRC
        src_cur.execute(f"""
          SELECT
            rel_idprod::text,
            rel_idmov::text,
            rel_idsessao::text,
            rel_idcaixa::int,
            rel_idloja::bigint,
            rel_tpmov::int,
            rel_idcadastro::int,
            rel_idvendedor::int,
            rel_idproduto::bigint,
            rel_nnf::int,
            rel_dhemi::timestamp,
            sum_vtotal::numeric,
            rel_qcom::numeric,

            0::smallint as is_legado,

            md5(concat_ws('|',
              'S',
              coalesce(rel_idprod::text,''),
              coalesce(rel_idmov::text,''),
              coalesce(rel_idsessao::text,''),
              coalesce(rel_idproduto::text,''),
              coalesce(rel_idloja::text,''),
              coalesce(rel_idcaixa::text,''),
              coalesce(rel_nnf::text,''),
              coalesce(rel_tpmov::text,''),
              coalesce(rel_dhemi::text,''),
              coalesce(sum_vtotal::text,''),
              coalesce(rel_qcom::text,'')
            )) as sk_fato,

            now() as loaded_at
          FROM {SRC_SCHEMA}.{SRC_TABLE}
        """)

        insert_sql = f"""
          INSERT INTO {TGT_SCHEMA}.{TGT_TABLE} ({", ".join(COLS)})
          VALUES %s
        """

        total = 0
        while True:
            rows = src_cur.fetchmany(FETCH_CHUNK)
            if not rows:
                break

            for i in range(0, len(rows), INSERT_BATCH):
                batch = rows[i:i+INSERT_BATCH]
                execute_values(
                    tgt_cur,
                    insert_sql,
                    batch,
                    page_size=VALUES_PAGE_SIZE
                )

            tgt_conn.commit()
            total += len(rows)
            print(f"✅ FULL carregando: {total:,} linhas...")

        tgt_cur.execute(f"ANALYZE {TGT_SCHEMA}.{TGT_TABLE};")
        tgt_conn.commit()
        print(f"🏁 FULL finalizado: {total:,} linhas em {TGT_SCHEMA}.{TGT_TABLE}")

    except Exception:
        tgt_conn.rollback()
        raise
    finally:
        if src_cur is not None:
            src_cur.close()
        if tgt_cur is not None:
            tgt_cur.close()
        src_conn.close()
        tgt_conn.close()

def validate_full_counts(**_):
    src = _pg_src()
    tgt = _pg_tgt()

    src_count = src.get_first(f"SELECT COUNT(*) FROM {SRC_SCHEMA}.{SRC_TABLE};")[0]
    tgt_count = tgt.get_first(f"SELECT COUNT(*) FROM {TGT_SCHEMA}.{TGT_TABLE};")[0]

    if int(src_count) != int(tgt_count):
        raise Exception(f"Contagem divergente FULL: SRC={src_count} vs TGT={tgt_count}")

    bad_sk = tgt.get_first(f"""
      SELECT COUNT(*) FROM {TGT_SCHEMA}.{TGT_TABLE}
      WHERE sk_fato IS NULL OR sk_fato = ''
    """)[0]
    if int(bad_sk) > 0:
        raise Exception(f"sk_fato vazia em {bad_sk} linhas")

    print(f"✅ FULL OK: {tgt_count:,} linhas copiadas (SRC bate com TGT).")

with DAG(
    dag_id="_oneshot__full_bootstrap_silver_fato_amavia_from_boss",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["_oneshot", "amavia", "silver", "full", "bootstrap"],
    is_paused_upon_creation=True,
) as dag:

    t0 = PythonOperator(task_id="assert_source_exists", python_callable=assert_source_exists)
    t1 = PythonOperator(task_id="ensure_cols_and_indexes", python_callable=ensure_cols_and_indexes)
    t2 = PythonOperator(task_id="truncate_target", python_callable=truncate_target)
    t3 = PythonOperator(task_id="full_load_from_boss_silver", python_callable=full_load_from_boss_silver)
    t4 = PythonOperator(task_id="validate_full_counts", python_callable=validate_full_counts)

    t0 >> t1 >> t2 >> t3 >> t4
