from __future__ import annotations

from datetime import datetime, timedelta, date
import hashlib
import pendulum
import pandas as pd
import json
import re
import math
import numpy as np

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_batch

# =========================
# Conexão (DW + Bronze no mesmo Postgres)
# =========================
CONN = "postgres_amavia"  # <- seu DW amavia (onde está bronze+silver)

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# =========================
# Utils (iguais)
# =========================
def sanitize_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df = df.replace({pd.NaT: None})
    df = df.where(pd.notnull(df), None)
    return df

def norm_text(v: str | None) -> str | None:
    if v is None or pd.isna(v):
        return None
    s = str(v).strip()
    if s == "":
        return None
    return re.sub(r"\s+", " ", s).upper()

def _none_if_blank(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    try:
        import pandas as _pd
        if v is _pd.NA:
            return None
    except Exception:
        pass
    if isinstance(v, str):
        s = v.strip()
        return None if s == "" else s
    return v

def normalizar_fantasia_bruta(nome: str) -> str:
    if pd.isna(nome):
        return nome
    if not isinstance(nome, str):
        nome = str(nome)

    nome = nome.strip().upper()
    nome = nome.replace("–", "-").replace("—", "-").replace("−", "-")
    nome = re.sub(r"\s+", " ", nome)

    nome = re.sub(r"^BOX\s*-\s*", "LOJA - ", nome)

    padrao_mini_full = r"^(MINI\s*FULL|MINIFULL|MINIFUL)\s*[- ]\s*"
    nome = re.sub(padrao_mini_full, "FULL - ", nome)

    padrao_mini_full2 = r"^(MINI\s*FULL|MINIFULL|MINIFUL)\s+"
    nome = re.sub(padrao_mini_full2, "FULL - ", nome)

    nome = re.sub(r"^(I{1,3})\s+(FULL|SMART|LOJA)\s+(.+)$", r"\2 - \3 \1", nome)
    nome = re.sub(r"^MART\s*-\s*", "SMART - ", nome)

    nome = re.sub(r"^STRONG\s*[- ]\s*", "SMART - ", nome)
    nome = re.sub(r"^SMART\s+V\d+\s*[- ]\s*", "SMART - ", nome)
    nome = re.sub(r"^SMART\s*-\s*V\d+\s+", "SMART - ", nome)
    nome = re.sub(r"^SMART\s+(?!-)", "SMART - ", nome)
    nome = re.sub(r"^SMRT\s*-\s*", "SMART - ", nome)
    nome = re.sub(r"^SMRT\s+", "SMART - ", nome)

    nome = re.sub(r"^LOJA\s+(?!-)", "LOJA - ", nome)
    nome = re.sub(r"^FULL\s+(?!-)", "FULL - ", nome)

    nome = re.sub(r"\s*-\s*", " - ", nome)
    nome = re.sub(r"\s+", " ", nome)
    return nome

def inteiro_para_romano(n: int) -> str:
    romanos = ["","I","II","III","IV","V","VI","VII","VIII","IX","X","XI","XII","XIII","XIV","XV","XVI","XVII","XVIII","XIX","XX"]
    if 0 < n < len(romanos):
        return romanos[n]
    return str(n)

def converter_numeros_para_romanos(texto: str) -> str:
    tokens = texto.split()
    novos = []
    for t in tokens:
        if re.fullmatch(r"\d{1,2}", t):
            novos.append(inteiro_para_romano(int(t)))
        else:
            novos.append(t)
    return " ".join(novos)

def padronizar_nome_loja(nome: str) -> str:
    if pd.isna(nome):
        return nome

    nome = normalizar_fantasia_bruta(nome)
    m = re.match(r"^(FULL|SMART|LOJA)\s*-\s*(.+)$", nome)
    if not m:
        return nome

    tipo = m.group(1)
    resto = m.group(2).strip()
    tokens = [t for t in resto.replace(" - ", " ").split() if t != "-"]

    if not tokens:
        nome_loja_final = ""
    else:
        if tokens[0] == "UP" and tokens[-1] in ["SHOP", "SHOPPING"]:
            meio = " ".join(tokens[1:-1]).strip()
            nome_loja_final = f"SHOP {meio}".strip()
        elif tokens[0] == "UP" and len(tokens) >= 2 and tokens[1] == "SHOP":
            base = " ".join(tokens[2:]).strip()
            nome_loja_final = ("SHOP " + base).strip()
        else:
            if len(tokens) == 1 and tokens[0].endswith("SHOP") and tokens[0] != "SHOP":
                base = tokens[0][:-4].strip()
                nome_loja_final = f"SHOP {base}".strip()
            else:
                if tipo == "SMART":
                    if tokens[-1] == "SHOPPING":
                        base = " ".join(tokens[:-1]).strip()
                        nome_loja_final = ("SHOP " + base).strip()
                    elif tokens[0] == "SHOPPING":
                        tokens[0] = "SHOP"
                        nome_loja_final = " ".join(tokens).strip()
                    elif "SHOP" in tokens[1:]:
                        i = tokens.index("SHOP")
                        pre = tokens[:i]
                        pos = tokens[i + 1:]
                        nome_loja_final = " ".join(["SHOP"] + pre + pos).strip()
                    else:
                        nome_loja_final = " ".join(tokens).strip()
                else:
                    if tokens[0] == "SHOPPING":
                        base = " ".join(tokens[1:]).strip()
                        nome_loja_final = ("SHOP " + base).strip()
                    elif tokens[-1] == "SHOPPING":
                        base = " ".join(tokens[:-1]).strip()
                        nome_loja_final = ("SHOP " + base).strip()
                    elif "SHOPPING" in tokens:
                        idx = tokens.index("SHOPPING")
                        antes = " ".join(tokens[:idx]).strip()
                        depois = " ".join(tokens[idx + 1:]).strip()
                        base = ("SHOP " + antes).strip()
                        nome_loja_final = f"{base} {depois}".strip() if depois else base
                    elif "SHOP" in tokens:
                        i = tokens.index("SHOP")
                        pre = tokens[:i]
                        pos = tokens[i + 1:]
                        nome_loja_final = " ".join(["SHOP"] + pre + pos).strip()
                    else:
                        nome_loja_final = " ".join(tokens).strip()

    nome_loja_final = converter_numeros_para_romanos(nome_loja_final)
    prefixo = {"FULL":"F","SMART":"S","LOJA":"L"}.get(tipo, tipo)
    return f"{prefixo} - {nome_loja_final}".strip()

def calc_hash_dim(row) -> str:
    def norm_any(v):
        v = _none_if_blank(v)
        if v is None:
            return ""
        if isinstance(v, (pd.Timestamp, datetime, date)):
            try:
                return pd.to_datetime(v).isoformat()
            except Exception:
                return str(v)
        try:
            if isinstance(v, float) and float(v).is_integer():
                return str(int(v))
        except Exception:
            pass
        if isinstance(v, (np.integer,)):
            return str(int(v))
        if isinstance(v, (np.floating,)):
            fv = float(v)
            if not math.isnan(fv) and fv.is_integer():
                return str(int(fv))
            return str(fv)
        if isinstance(v, str):
            return norm_text(v) or ""
        return str(v)

    cols = [
        "loj_doc","loj_ie","loj_im","loj_xnome","loj_fant","loj_contato",
        "loj_cep","loj_xlgr","loj_nro","loj_xcpl","loj_xbairro",
        "loj_cmun","loj_xmun","loj_uf","loj_cpais","loj_xpais",
        "loj_fone","loj_email","loj_site",
        "loj_cnae","loj_crt",
        "loj_infadic","loj_indstatus",
        "sys_dinsert","sys_dupdate","sys_idinsert","sys_idupdate",
    ]
    key = "|".join(norm_any(row.get(c)) for c in cols)
    return hashlib.md5(key.encode("utf-8")).hexdigest()

def dedup_mais_recente(df: pd.DataFrame, key: str, cols_data=("sys_dupdate", "sys_dinsert")):
    d = df.copy()
    for c in cols_data:
        if c in d.columns:
            d[c] = pd.to_datetime(d[c], errors="coerce")

    if cols_data[0] in d.columns and cols_data[1] in d.columns:
        d["_ord"] = d[cols_data[0]].fillna(d[cols_data[1]])
    elif cols_data[0] in d.columns:
        d["_ord"] = d[cols_data[0]]
    elif cols_data[1] in d.columns:
        d["_ord"] = d[cols_data[1]]
    else:
        d["_ord"] = pd.NaT

    d = d.sort_values(by=[key, "_ord"], ascending=[True, False])
    d = d.drop_duplicates(subset=[key], keep="first").drop(columns=["_ord"])
    return d

# =========================
# DAG
# =========================
with DAG(
    dag_id="_internal__silver_unidades_amavia",
    description="[INTERNAL] Silver dim_unidades AMAVIA (snapshot) com regra: sumiu do saurus => loj_indstatus=1",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "unidades", "amavia"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    @task
    def reconciliar():
        agora_ts = pendulum.now("America/Recife").naive()
        dt_carga = pendulum.now("America/Recife").date()

        pg = PostgresHook(postgres_conn_id=CONN)

        # 1) bronze (saurus)
        df_saurus = pg.get_pandas_df("""
            SELECT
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
        """)

        # 2) dim atual
        df_dim = pg.get_pandas_df("""
            SELECT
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
                loj_indstatus,
                hash_atributos,
                dt_inicio_vigencia,
                dt_fim_vigencia,
                is_current,
                dt_carga_etl
            FROM elt_silver.dim_unidades
            WHERE is_current = TRUE
        """)

        # dedup bronze
        df_saurus = dedup_mais_recente(df_saurus, "loj_idloja")

        # normaliza nomes
        df_saurus["loj_fant"] = df_saurus["loj_fant"].apply(padronizar_nome_loja)
        if not df_dim.empty:
            df_dim["loj_fant"] = df_dim["loj_fant"].apply(padronizar_nome_loja)

        # tipos
        df_saurus["loj_idloja"] = pd.to_numeric(df_saurus["loj_idloja"], errors="coerce").astype("Int64")
        if not df_dim.empty:
            df_dim["loj_idloja"] = pd.to_numeric(df_dim["loj_idloja"], errors="coerce").astype("Int64")

        # ids sets
        ids_saurus = set(df_saurus["loj_idloja"].dropna().astype(int).tolist())
        ids_dim = set(df_dim["loj_idloja"].dropna().astype(int).tolist()) if not df_dim.empty else set()

        ids_sumiram = sorted(list(ids_dim - ids_saurus))

        # desired = tudo que está no bronze
        df_desired = pd.DataFrame({
            "loj_idloja": df_saurus["loj_idloja"],
            "loj_doc": df_saurus["loj_doc"],
            "loj_ie": df_saurus["loj_ie"],
            "loj_im": df_saurus["loj_im"],
            "loj_xnome": df_saurus["loj_xnome"],
            "loj_fant": df_saurus["loj_fant"],
            "loj_contato": df_saurus["loj_contato"],
            "loj_cep": df_saurus["loj_cep"],
            "loj_xlgr": df_saurus["loj_xlgr"],
            "loj_nro": df_saurus["loj_nro"],
            "loj_xcpl": df_saurus["loj_xcpl"],
            "loj_xbairro": df_saurus["loj_xbairro"],
            "loj_cmun": df_saurus["loj_cmun"],
            "loj_xmun": df_saurus["loj_xmun"],
            "loj_uf": df_saurus["loj_uf"],
            "loj_cpais": df_saurus["loj_cpais"],
            "loj_xpais": df_saurus["loj_xpais"],
            "loj_fone": df_saurus["loj_fone"],
            "loj_cnae": df_saurus["loj_cnae"],
            "loj_crt": df_saurus["loj_crt"],
            "loj_email": df_saurus["loj_email"],
            "loj_site": df_saurus["loj_site"],
            "loj_infadic": df_saurus["loj_infadic"],
            "sys_idinsert": df_saurus["sys_idinsert"],
            "sys_idupdate": df_saurus["sys_idupdate"],
            "sys_dinsert": df_saurus["sys_dinsert"],
            "sys_dupdate": df_saurus["sys_dupdate"],
            "loj_indstatus": df_saurus["loj_indstatus"],  # se quiser ignorar bronze status, trocamos aqui
            "dt_inicio_vigencia": dt_carga,
            "dt_fim_vigencia": None,
            "is_current": True,
            "dt_carga_etl": agora_ts,
        })
        df_desired = sanitize_df(df_desired)

        # regra SUMIU => inativo (mantém atributos atuais da dim)
        if ids_sumiram:
            df_sumiu = df_dim[df_dim["loj_idloja"].isin(ids_sumiram)].copy()
            df_sumiu = sanitize_df(df_sumiu)

            df_sumiu["loj_indstatus"] = 1
            df_sumiu["dt_inicio_vigencia"] = dt_carga
            df_sumiu["dt_fim_vigencia"] = None
            df_sumiu["is_current"] = True
            df_sumiu["dt_carga_etl"] = agora_ts

            # traz colunas que existem no desired
            df_sumiu = df_sumiu[df_desired.columns]
            df_desired = pd.concat([df_desired, df_sumiu], ignore_index=True)

        # 1 linha por loj_idloja
        df_desired["loj_idloja"] = pd.to_numeric(df_desired["loj_idloja"], errors="coerce").astype("Int64")
        df_desired = df_desired.sort_values(by=["loj_idloja", "dt_carga_etl"], ascending=[True, False])
        df_desired = df_desired.drop_duplicates(subset=["loj_idloja"], keep="first")

        # hash desired
        df_desired["hash_atributos"] = df_desired.apply(calc_hash_dim, axis=1)

        # hash atual da dim
        if df_dim.empty:
            dim_key = pd.DataFrame(columns=["loj_idloja", "hash_atributos"])
        else:
            dim_key = df_dim[["loj_idloja", "hash_atributos"]].copy()
            dim_key["loj_idloja"] = pd.to_numeric(dim_key["loj_idloja"], errors="coerce").astype("Int64")
            dim_key = dim_key.drop_duplicates(subset=["loj_idloja"])

        df_merge = df_desired.merge(
            dim_key,
            on="loj_idloja",
            how="left",
            suffixes=("", "_atual"),
        )

        df_novas = df_merge[df_merge["hash_atributos_atual"].isna()].copy()
        df_mudou = df_merge[
            df_merge["hash_atributos_atual"].notna()
            & (df_merge["hash_atributos"] != df_merge["hash_atributos_atual"])
        ].copy()

        df_upsert = pd.concat([df_novas, df_mudou], ignore_index=True)
        df_upsert = sanitize_df(df_upsert)
        df_upsert = df_upsert.sort_values(by=["loj_idloja", "dt_carga_etl"], ascending=[True, False])
        df_upsert = df_upsert.drop_duplicates(subset=["loj_idloja"], keep="first")

        if df_upsert.empty:
            print("✅ Nenhuma mudança detectada. dim_unidades permanece igual.")
            print(f"ℹ️ ids_sumiram={len(ids_sumiram)} (já estariam refletidos se fosse mudança)")
            return

        # UPSERT
        DIM_COLS = [
            "loj_idloja","loj_doc","loj_ie","loj_im","loj_xnome","loj_fant","loj_contato",
            "loj_cep","loj_xlgr","loj_nro","loj_xcpl","loj_xbairro",
            "loj_cmun","loj_xmun","loj_uf","loj_cpais","loj_xpais","loj_fone",
            "loj_cnae","loj_crt","loj_email","loj_site","loj_infadic",
            "sys_idinsert","sys_idupdate","sys_dinsert","sys_dupdate","loj_indstatus",
            "hash_atributos","dt_inicio_vigencia","dt_fim_vigencia","is_current","dt_carga_etl",
        ]

        for c in DIM_COLS:
            if c not in df_upsert.columns:
                df_upsert[c] = None

        df_upsert = df_upsert[DIM_COLS]

        def to_py(v):
            if v is None or v is pd.NA:
                return None
            try:
                if isinstance(v, float) and math.isnan(v):
                    return None
            except Exception:
                pass
            if isinstance(v, pd.Timestamp):
                return v.to_pydatetime()
            if isinstance(v, (np.integer,)):
                return int(v)
            if isinstance(v, (np.floating,)):
                return float(v)
            if isinstance(v, (np.bool_,)):
                return bool(v)
            return v

        rows = [tuple(to_py(x) for x in r) for r in df_upsert.itertuples(index=False, name=None)]

        upsert_sql = f"""
            INSERT INTO elt_silver.dim_unidades ({", ".join(DIM_COLS)})
            VALUES ({", ".join(["%s"] * len(DIM_COLS))})
            ON CONFLICT (loj_idloja)
            DO UPDATE SET
                loj_doc = EXCLUDED.loj_doc,
                loj_ie = EXCLUDED.loj_ie,
                loj_im = EXCLUDED.loj_im,
                loj_xnome = EXCLUDED.loj_xnome,
                loj_fant = EXCLUDED.loj_fant,
                loj_contato = EXCLUDED.loj_contato,
                loj_cep = EXCLUDED.loj_cep,
                loj_xlgr = EXCLUDED.loj_xlgr,
                loj_nro = EXCLUDED.loj_nro,
                loj_xcpl = EXCLUDED.loj_xcpl,
                loj_xbairro = EXCLUDED.loj_xbairro,
                loj_cmun = EXCLUDED.loj_cmun,
                loj_xmun = EXCLUDED.loj_xmun,
                loj_uf = EXCLUDED.loj_uf,
                loj_cpais = EXCLUDED.loj_cpais,
                loj_xpais = EXCLUDED.loj_xpais,
                loj_fone = EXCLUDED.loj_fone,
                loj_cnae = EXCLUDED.loj_cnae,
                loj_crt = EXCLUDED.loj_crt,
                loj_email = EXCLUDED.loj_email,
                loj_site = EXCLUDED.loj_site,
                loj_infadic = EXCLUDED.loj_infadic,
                sys_idinsert = EXCLUDED.sys_idinsert,
                sys_idupdate = EXCLUDED.sys_idupdate,
                sys_dinsert = EXCLUDED.sys_dinsert,
                sys_dupdate = EXCLUDED.sys_dupdate,
                loj_indstatus = EXCLUDED.loj_indstatus,
                hash_atributos = EXCLUDED.hash_atributos,
                dt_inicio_vigencia = EXCLUDED.dt_inicio_vigencia,
                dt_fim_vigencia = EXCLUDED.dt_fim_vigencia,
                is_current = EXCLUDED.is_current,
                dt_carga_etl = EXCLUDED.dt_carga_etl;
        """

        conn = pg.get_conn()
        with conn.cursor() as cur:
            execute_batch(cur, upsert_sql, rows, page_size=2000)
        conn.commit()

        print(f"✅ UPSERT concluído: {len(rows)} registros (novos + alterados).")
        print(f"🧾 ids_sumiram (marcados como inativos no desired): {len(ids_sumiram)}")

    reconciliar()
