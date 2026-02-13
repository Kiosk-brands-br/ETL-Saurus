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

# ======================================
# Conexão (DW + Bronze no mesmo Postgres)
# ======================================
CONN_ETL = "postgres_elt_bronze"

# ======================================
# Default Args
# ======================================
default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ======================================
# Utilitários
# ======================================
def sanitize_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df = df.replace({pd.NaT: None})
    df = df.where(pd.notnull(df), None)
    return df

def md5_text(s: str | None) -> str | None:
    if s is None:
        return None
    return hashlib.md5(s.encode("utf-8")).hexdigest()

def json_dumps_canonico(obj: dict | None) -> str | None:
    if obj is None:
        return None
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)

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

def to_status(v):
    if v is None or pd.isna(v):
        return ""
    try:
        # ✅ pega float 1.0 e vira 1
        if isinstance(v, float) and float(v).is_integer():
            v = int(v)
        return str(int(v))
    except Exception:
        s = str(v).strip()
        return s

def calc_hash_dim(row) -> str:
    """
    Hash completo para snapshot: detecta mudança em qualquer atributo relevante
    que você atualiza no UPSERT.

    Obs:
    - sys_* também entra, porque se o SAURUS mudou sys_dupdate/sys_idupdate,
      você provavelmente quer refletir no snapshot.
    - dt_* e is_current NÃO entram (são carimbos do ETL).
    - loj_idloja_canonico NÃO entra (é sticky/manual).
    """

    def norm_any(v):
        v = _none_if_blank(v)
        if v is None:
            return ""
        # datas/timestamps: padroniza
        if isinstance(v, (pd.Timestamp, datetime, date)):
            try:
                return pd.to_datetime(v).isoformat()
            except Exception:
                return str(v)
        # números: remove ruído 1.0 -> 1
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

        # strings: normaliza espaços e caixa
        if isinstance(v, str):
            return norm_text(v) or ""

        return str(v)

    cols = [
        # identidade/descrição
        "loj_doc", "loj_ie", "loj_im", "loj_xnome", "loj_fant", "loj_contato",

        # endereço
        "loj_cep", "loj_xlgr", "loj_nro", "loj_xcpl", "loj_xbairro",
        "loj_cmun", "loj_xmun", "loj_uf", "loj_cpais", "loj_xpais",

        # contato/tributação
        "loj_fone", "loj_email", "loj_site",

        # fiscal/empresa
        "loj_cnae", "loj_crt",

        # info extra / status
        "loj_infadic", "loj_indstatus",

        # metadados origem (se você quiser refletir no snapshot)
        "sys_dinsert", "sys_dupdate", "sys_idinsert", "sys_idupdate",
    ]

    key = "|".join(norm_any(row.get(c)) for c in cols)
    return hashlib.md5(key.encode("utf-8")).hexdigest()


# ======================================
# Normalização / padronização loj_fant
# ======================================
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
    romanos = [
        "",
        "I", "II", "III", "IV", "V",
        "VI", "VII", "VIII", "IX", "X",
        "XI", "XII", "XIII", "XIV", "XV",
        "XVI", "XVII", "XVIII", "XIX", "XX",
    ]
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
    tokens_raw = [t for t in resto.replace(" - ", " ").split() if t != "-"]
    tokens = tokens_raw.copy()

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
                        nova = ["SHOP"] + pre + pos
                        nome_loja_final = " ".join(nova).strip()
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
                        nova = ["SHOP"] + pre + pos
                        nome_loja_final = " ".join(nova).strip()
                    else:
                        nome_loja_final = " ".join(tokens).strip()

    nome_loja_final = converter_numeros_para_romanos(nome_loja_final)
    mapa_prefixo = {"FULL": "F", "SMART": "S", "LOJA": "L"}
    prefixo = mapa_prefixo.get(tipo, tipo)
    return f"{prefixo} - {nome_loja_final}".strip()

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

# ======================================
# Payloads (controle)
# ======================================
def gerar_payload_historico_dim(row_antes: dict, row_depois: dict) -> dict:
    campos = ["loj_doc", "loj_fant", "loj_xnome", "loj_contato", "loj_site", "loj_indstatus"]

    diff = {}
    for c in campos:
        a = _none_if_blank(row_antes.get(c))
        d = _none_if_blank(row_depois.get(c))
        if a != d:
            diff[c] = {"antes": a, "depois": d}

    return {
        "tipo_evento": "HISTORICO_DIM_UNIDADES",
        "loj_idloja": int(row_depois.get("loj_idloja")) if row_depois.get("loj_idloja") is not None else None,
        "mudancas": diff or None,
        "snapshot_antes": {c: _none_if_blank(row_antes.get(c)) for c in ["loj_idloja"] + campos},
        "snapshot_depois": {c: _none_if_blank(row_depois.get(c)) for c in ["loj_idloja"] + campos},
    }

def gerar_payload_auditoria_saurus_vs_dim(row) -> dict | None:
    def to_json_safe(v):
        if v is None:
            return None

        # pandas / numpy nulls
        try:
            import pandas as _pd
            if v is _pd.NA:
                return None
        except Exception:
            pass

        # NaN
        try:
            if isinstance(v, float) and math.isnan(v):
                return None
        except Exception:
            pass
        try:
            if isinstance(v, (np.floating,)) and np.isnan(v):
                return None
        except Exception:
            pass

        # ✅ NORMALIZA: 1.0 -> 1  (evita hash variar)
        if isinstance(v, float) and v.is_integer():
            return int(v)

        # ✅ NORMALIZA numpy floats ints
        if isinstance(v, (np.floating,)):
            fv = float(v)
            if not math.isnan(fv) and fv.is_integer():
                return int(fv)
            return fv

        if isinstance(v, (np.integer,)):
            return int(v)

        if isinstance(v, str):
            s = v.strip()
            return None if s == "" else s

        return v


    campos = [
        ("loj_doc_saurus",       "loj_doc_dim",       "loj_doc"),
        ("loj_site_saurus",      "loj_site_dim",      "loj_site"),
        ("loj_fant_saurus",      "loj_fant_dim",      "loj_fant"),
        ("loj_xnome_saurus",     "loj_xnome_dim",     "loj_xnome"),
        ("loj_contato_saurus",   "loj_contato_dim",   "loj_contato"),
        ("loj_indstatus_saurus", "loj_indstatus_dim", "loj_indstatus"),
    ]

    diff_campos = {}
    for campo_s, campo_d, nome in campos:
        v_s = to_json_safe(row.get(campo_s))
        v_d = to_json_safe(row.get(campo_d))
        if v_s != v_d:
            diff_campos[nome] = {"saurus": v_s, "dw_dim": v_d}

    payload = {
        "tipo_evento": "AUDITORIA_SAURUS_VS_DIM_UNIDADES",
        "tipo_divergencia": row.get("status"),
        "campos": diff_campos or None,
    }

    if payload["tipo_divergencia"] is None and payload["campos"] is None:
        return None
    if payload["tipo_divergencia"] == "DIF_CONTEUDO" and not diff_campos:
        return None
    return payload

# ======================================
# DAG (INTERNAL)
# ======================================
with DAG(
    dag_id="_internal__silver_unidades_conciliacao",
    description="[INTERNAL] Silver dim_unidades (DW snapshot) + auditoria (controle) vs SAURUS bronze",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["_internal", "silver", "unidades", "conciliacao", "kiosk"],
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:

    @task
    def reconciliar_unidades_snapshot_com_alertas():
        agora_ts = pendulum.now("America/Recife").naive()
        dt_carga = pendulum.now("America/Recife").date()

        etl_pg = PostgresHook(postgres_conn_id=CONN_ETL)

        # ----------------------------------------------------------
        # (Opcional) Garanta unique/PK pra UPSERT funcionar
        #   -- rode manualmente se precisar:
        #
        #   CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_unidades_loj_idloja
        #   ON elt_silver.dim_unidades (loj_idloja);
        # ----------------------------------------------------------

        # ==========================================================
        # 1) Lê SAURUS (bronze) e DIM atual (snapshot)
        # ==========================================================
        sql_saurus = """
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
                sys_dinsert,
                sys_dupdate,
                loj_indstatus,
                sys_idinsert,
                sys_idupdate
            FROM elt_bronze.unidades_raw
        """

        sql_dim_current = """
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
                sys_dinsert,
                sys_dupdate,
                loj_indstatus,
                sys_idinsert,
                sys_idupdate,
                hash_atributos,
                loj_idloja_canonico
            FROM elt_silver.dim_unidades
            WHERE is_current = TRUE
        """

        df_saurus = etl_pg.get_pandas_df(sql_saurus)
        df_dim = etl_pg.get_pandas_df(sql_dim_current)

        # dedup saurus
        df_saurus = dedup_mais_recente(df_saurus, "loj_idloja")

        # blindagem dim
        df_dim["loj_idloja"] = pd.to_numeric(df_dim["loj_idloja"], errors="coerce").astype("Int64")
        df_dim = df_dim.drop_duplicates(subset=["loj_idloja"])

        # garante hash_atributos no snapshot atual (blindagem)
        if "hash_atributos" in df_dim.columns:
            df_dim["hash_atributos"] = df_dim["hash_atributos"].fillna(df_dim.apply(calc_hash_dim, axis=1))
        else:
            # se não vier do select por algum motivo, cria
            df_dim["hash_atributos"] = df_dim.apply(calc_hash_dim, axis=1)



        # normaliza nomes
        df_saurus["loj_fant"] = df_saurus["loj_fant"].apply(padronizar_nome_loja)
        df_dim["loj_fant"] = df_dim["loj_fant"].apply(padronizar_nome_loja)

        # ==========================================================
        # 2) Auditoria: merge SAURUS x DIM
        # ==========================================================
        merged = df_saurus.merge(
            df_dim,
            on="loj_idloja",
            how="outer",
            suffixes=("_saurus", "_dim"),
            indicator=True,
        )

        def classificar(row):
            if row["_merge"] == "left_only":
                return "SO_NO_SAURUS"
            if row["_merge"] == "right_only":
                return "SO_NO_DIM"

            campos = [
                ("loj_doc_saurus", "loj_doc_dim"),
                ("loj_site_saurus", "loj_site_dim"),
                ("loj_fant_saurus", "loj_fant_dim"),
                ("loj_xnome_saurus", "loj_xnome_dim"),
                ("loj_contato_saurus", "loj_contato_dim"),
                ("loj_indstatus_saurus", "loj_indstatus_dim"),
            ]

            def _eq(a, b):
                return _none_if_blank(a) == _none_if_blank(b)

            for a, b in campos:
                if not _eq(row.get(a), row.get(b)):
                    return "DIF_CONTEUDO"
            return "IGUAL"

        merged["status"] = merged.apply(classificar, axis=1)

        # ==========================================================
        # 3) "Estado desejado" da DIM: bronze manda.
        #    E se SUMIR da bronze => marcar inativo na dim.
        # ==========================================================
        df_saurus["loj_idloja"] = pd.to_numeric(df_saurus["loj_idloja"], errors="coerce").astype("Int64")
        ids_saurus_hoje = set(df_saurus["loj_idloja"].dropna().astype(int).tolist())
        ids_dim_current = set(df_dim["loj_idloja"].dropna().astype(int).tolist())

        ids_sumiram = sorted(list(ids_dim_current - ids_saurus_hoje))

        # Base: tudo que existe no bronze hoje
        df_desired = sanitize_df(pd.DataFrame({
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
            "sys_dinsert": df_saurus["sys_dinsert"],
            "sys_dupdate": df_saurus["sys_dupdate"],
            "loj_indstatus": df_saurus["loj_indstatus"],
            "sys_idinsert": df_saurus["sys_idinsert"],
            "sys_idupdate": df_saurus["sys_idupdate"],

            # snapshot fields
            "dt_inicio_vigencia": dt_carga,
            "dt_fim_vigencia": None,
            "is_current": True,
            "dt_carga_etl": agora_ts,

            # sticky canonico (preenche depois)
            "loj_idloja_canonico": None,
        }))
        df_desired["loj_idloja"] = pd.to_numeric(df_desired["loj_idloja"], errors="coerce").astype("Int64")

        # Se sumiu da bronze: manter os atributos atuais, mas marcar inativo
        if ids_sumiram:
            df_sumiu = df_dim[df_dim["loj_idloja"].isin(ids_sumiram)].copy()
            df_sumiu = sanitize_df(df_sumiu)

            # regra: sumiu => inativo
            df_sumiu["loj_indstatus"] = 1

            # carimbos snapshot
            df_sumiu["dt_inicio_vigencia"] = dt_carga
            df_sumiu["dt_fim_vigencia"] = None
            df_sumiu["is_current"] = True
            df_sumiu["dt_carga_etl"] = agora_ts

            # injeta no desired (vai sobrescrever por loj_idloja)
            df_desired = pd.concat([df_desired, df_sumiu[df_desired.columns]], ignore_index=True)

        # garante 1 linha por loj_idloja (prioriza o mais recente / inativo do sumiu)
        df_desired = df_desired.sort_values(by=["loj_idloja", "dt_carga_etl"], ascending=[True, False])
        df_desired = df_desired.drop_duplicates(subset=["loj_idloja"], keep="first")

        # hash do estado desejado
        df_desired["hash_atributos"] = df_desired.apply(calc_hash_dim, axis=1)

       # ==========================================================
        # 3.X) Sticky canônico (REGRA CORRETA)
        #   - Se existir mapeamento ativo em elt_controle.unidades_id_map => ELE MANDA (manual)
        #   - Se não existir map => mantém o canônico já gravado na dim (não muda sozinho)
        #   - Se for novo => canonico = loj_idloja
        # ==========================================================

        # 1) puxa canonico atual (DIM current)
        dim_key = df_dim[["loj_idloja", "loj_idloja_canonico", "hash_atributos"]].copy()
        dim_key["loj_idloja"] = pd.to_numeric(dim_key["loj_idloja"], errors="coerce").astype("Int64")
        dim_key["loj_idloja_canonico"] = pd.to_numeric(dim_key["loj_idloja_canonico"], errors="coerce").astype("Int64")
        dim_key = dim_key.drop_duplicates(subset=["loj_idloja"])

        # injeta canonico atual no desired (isso garante "não mexer sozinho" quando não houver map)
        df_desired = df_desired.drop(columns=["loj_idloja_canonico"], errors="ignore")
        df_desired = df_desired.merge(
            dim_key[["loj_idloja", "loj_idloja_canonico"]],
            on="loj_idloja",
            how="left",
        )

        # 2) lê unidades_id_map (se existir)
        df_map = pd.DataFrame(columns=["source_loj_idloja", "canonical_loj_idloja"])
        conn = etl_pg.get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = 'elt_controle'
                    AND table_name = 'unidades_id_map'
                )
            """)
            existe_map = cur.fetchone()[0]

        if existe_map:
            df_map = etl_pg.get_pandas_df("""
                SELECT source_loj_idloja, canonical_loj_idloja
                FROM elt_controle.unidades_id_map
                WHERE is_active = TRUE
            """)

        # 2.1) aplica o map como "fonte de verdade" quando existir linha no map
        if not df_map.empty:
            df_map["source_loj_idloja"] = pd.to_numeric(df_map["source_loj_idloja"], errors="coerce").astype("Int64")
            df_map["canonical_loj_idloja"] = pd.to_numeric(df_map["canonical_loj_idloja"], errors="coerce").astype("Int64")

            # bloqueia duplicidade (map errado)
            dup = df_map[df_map["source_loj_idloja"].notna()].duplicated(subset=["source_loj_idloja"]).sum()
            if dup > 0:
                exemplos = (
                    df_map[df_map["source_loj_idloja"].notna()]
                    .loc[df_map[df_map["source_loj_idloja"].notna()].duplicated(subset=["source_loj_idloja"], keep=False),
                        ["source_loj_idloja", "canonical_loj_idloja"]]
                    .head(10)
                    .to_dict("records")
                )
                raise ValueError(f"[unidades_id_map] Duplicidade de source_loj_idloja (qtd={dup}). Exemplos: {exemplos}")

            df_desired = df_desired.merge(
                df_map,
                left_on="loj_idloja",
                right_on="source_loj_idloja",
                how="left",
            )

            # ✅ REGRA: se tem canonical_loj_idloja no map => sobrescreve (manual manda)
            df_desired["loj_idloja_canonico"] = df_desired["canonical_loj_idloja"].combine_first(
                df_desired["loj_idloja_canonico"]
            )

        # 3) fallback final: se ainda for NULL => idloja (novo)
        df_desired["loj_idloja_canonico"] = df_desired["loj_idloja_canonico"].fillna(df_desired["loj_idloja"])

        # limpa colunas auxiliares
        df_desired = df_desired.drop(columns=["source_loj_idloja", "canonical_loj_idloja"], errors="ignore")


        # ==========================================================
        # 4) Detecta delta: novos e mudaram (via hash)
        # ==========================================================
        df_merge_hash = df_desired.merge(
            dim_key[["loj_idloja", "hash_atributos"]],
            on="loj_idloja",
            how="left",
            suffixes=("", "_atual"),
        )

        df_novas = df_merge_hash[df_merge_hash["hash_atributos_atual"].isna()].copy()
        df_mudou = df_merge_hash[
            df_merge_hash["hash_atributos_atual"].notna()
            & (df_merge_hash["hash_atributos"] != df_merge_hash["hash_atributos_atual"])
        ].copy()

        df_upsert = pd.concat([df_novas, df_mudou], ignore_index=True)
        df_upsert = sanitize_df(df_upsert)
        df_upsert = df_upsert.sort_values(by=["loj_idloja", "dt_carga_etl"], ascending=[True, False])
        df_upsert = df_upsert.drop_duplicates(subset=["loj_idloja"], keep="first")

        # ==========================================================
        # 5) EVENTOS (controle) — só alerta, não apaga nada
        # ==========================================================
        eventos = []

        hashes_existentes = set()
        try:
            df_exist = etl_pg.get_pandas_df(f"""
                SELECT md5(detalhes_diferencas::text) AS h
                FROM elt_controle.unidades_divergentes
                WHERE dt_carga >= (CURRENT_DATE - INTERVAL '90 days')
            """)
            hashes_existentes = set(df_exist["h"].dropna().tolist())
        except Exception:
            hashes_existentes = set()


        # 5.1 Auditoria SAURUS x DIM (SO_NO_SAURUS, SO_NO_DIM, DIF_CONTEUDO)
        df_div = merged[merged["status"].isin(["SO_NO_SAURUS", "DIF_CONTEUDO"])].copy()
        if not df_div.empty:
            df_div = sanitize_df(df_div)

            df_div["payload"] = df_div.apply(gerar_payload_auditoria_saurus_vs_dim, axis=1)
            df_div["detalhes_json"] = df_div["payload"].apply(json_dumps_canonico)

            # remove payloads nulos
            df_div = df_div[df_div["detalhes_json"].notna()].copy()
            df_div["detalhes_json"] = df_div["detalhes_json"].astype(str).str.strip()
            df_div = df_div[df_div["detalhes_json"] != ""].copy()

            # hash
            df_div["hash_evento"] = df_div["detalhes_json"].apply(md5_text)
            df_div = df_div[df_div["hash_evento"].notna()].copy()

            # ✅ só eventos novos (filtro vem ANTES do append)
            if hashes_existentes:
                df_div = df_div[~df_div["hash_evento"].isin(hashes_existentes)].copy()

            if not df_div.empty:
                eventos.append(df_div[["loj_idloja", "detalhes_json", "hash_evento"]])
  

        # 5.2 Evento explícito SUMIU_DO_SAURUS — só quando houve “transição” (mudança real)
        # 5.2 Evento explícito SUMIU_DO_SAURUS — só quando houve “transição” (mudança real)
        if ids_sumiram and not df_mudou.empty:
            ids_sumiu_mudou = set(df_mudou["loj_idloja"].dropna().astype(int).tolist()) & set(ids_sumiram)

            if ids_sumiu_mudou:
                payloads = [{
                    "tipo_evento": "AUDITORIA_DIM_VS_SAURUS",
                    "tipo_divergencia": "SUMIU_DO_SAURUS",
                    "loj_idloja": int(i),
                } for i in sorted(list(ids_sumiu_mudou))]

                df_sumiu_evt = pd.DataFrame({
                    "loj_idloja": [p["loj_idloja"] for p in payloads],
                    "detalhes_json": [json_dumps_canonico(p) for p in payloads],
                })

                df_sumiu_evt = sanitize_df(df_sumiu_evt)
                df_sumiu_evt = df_sumiu_evt[df_sumiu_evt["detalhes_json"].notna()].copy()
                df_sumiu_evt["detalhes_json"] = df_sumiu_evt["detalhes_json"].astype(str).str.strip()
                df_sumiu_evt = df_sumiu_evt[df_sumiu_evt["detalhes_json"] != ""].copy()

                df_sumiu_evt["hash_evento"] = df_sumiu_evt["detalhes_json"].apply(md5_text)
                df_sumiu_evt = df_sumiu_evt[df_sumiu_evt["hash_evento"].notna()].copy()

                # ✅ filtra ANTES do append
                if hashes_existentes:
                    df_sumiu_evt = df_sumiu_evt[~df_sumiu_evt["hash_evento"].isin(hashes_existentes)].copy()

                if not df_sumiu_evt.empty:
                    eventos.append(df_sumiu_evt[["loj_idloja", "detalhes_json", "hash_evento"]])

        # 5.3 HISTORICO_DIM_UNIDADES (before vs after) — somente para mudanças reais
        if not df_mudou.empty:
            ids_mudaram = df_mudou["loj_idloja"].dropna().astype(int).unique().tolist()

            # before: do snapshot atual (df_dim)
            df_before = df_dim[df_dim["loj_idloja"].isin(ids_mudaram)].copy()
            df_before = df_before.drop_duplicates(subset=["loj_idloja"])
            before_map = {int(r["loj_idloja"]): r.to_dict() for _, r in df_before.iterrows()}

            # after: do desired/upsert
            df_after = df_upsert[df_upsert["loj_idloja"].isin(ids_mudaram)].copy()
            df_after = df_after.drop_duplicates(subset=["loj_idloja"])
            after_map = {int(r["loj_idloja"]): r.to_dict() for _, r in df_after.iterrows()}

            rows_hist = []
            for i in ids_mudaram:
                if i in before_map and i in after_map:
                    payload = gerar_payload_historico_dim(before_map[i], after_map[i])
                    detalhes_json = json_dumps_canonico(payload)
                    h = md5_text(detalhes_json)
                    if h:
                        rows_hist.append({"loj_idloja": i, "detalhes_json": detalhes_json, "hash_evento": h})

            if rows_hist:
                df_hist = pd.DataFrame(rows_hist)
                df_hist = sanitize_df(df_hist)
                df_hist = df_hist.dropna(subset=["loj_idloja", "detalhes_json", "hash_evento"])

                # ✅ filtra ANTES do append
                if hashes_existentes:
                    df_hist = df_hist[~df_hist["hash_evento"].isin(hashes_existentes)].copy()

                if not df_hist.empty:
                    eventos.append(df_hist[["loj_idloja", "detalhes_json", "hash_evento"]])

        # consolida eventos
        if eventos:
            df_eventos = pd.concat(eventos, ignore_index=True)
            df_eventos = sanitize_df(df_eventos)
            df_eventos = df_eventos.dropna(subset=["loj_idloja", "hash_evento", "detalhes_json"])
            df_eventos = df_eventos.drop_duplicates(subset=["loj_idloja", "hash_evento"])
        else:
            df_eventos = pd.DataFrame(columns=["loj_idloja", "detalhes_json", "hash_evento"])

        # grava eventos no controle (dedup via ON CONFLICT da sua tabela)
        # grava eventos no controle (dedup via ON CONFLICT da sua tabela)
        # grava eventos no controle (dedup via ON CONFLICT da sua tabela)
        if not df_eventos.empty:
            records_control = []

            for r in df_eventos.itertuples(index=False):
                loj = getattr(r, "loj_idloja", None)
                det = getattr(r, "detalhes_json", None)

                # ----------------------------
                # 1) valida loj_idloja
                # ----------------------------
                if loj is None or loj is pd.NA:
                    continue

                # NaN / float NaN
                try:
                    if isinstance(loj, float) and math.isnan(loj):
                        continue
                except Exception:
                    pass
                try:
                    if isinstance(loj, (np.floating,)) and np.isnan(loj):
                        continue
                except Exception:
                    pass

                # numpy int -> python int
                if isinstance(loj, (np.integer,)):
                    loj = int(loj)

                # garante int final
                try:
                    loj = int(loj)
                except Exception:
                    continue

                # ----------------------------
                # 2) valida / normaliza det
                #    ✅ É AQUI que entra o "det"
                # ----------------------------
                if det is None or det is pd.NA:
                    continue

                if not isinstance(det, str):
                    try:
                        det = json.dumps(det, ensure_ascii=False, sort_keys=True)
                    except Exception:
                        continue

                det = det.strip()
                if det == "":
                    continue

                # ----------------------------
                # 3) append final
                # ----------------------------
                records_control.append((loj, det, dt_carga))

            if records_control:
                conn = etl_pg.get_conn()
                with conn.cursor() as cur:
                    execute_batch(
                        cur,
                        """
                        INSERT INTO elt_controle.unidades_divergentes
                            (loj_idloja, detalhes_diferencas, dt_carga)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (loj_idloja, md5(detalhes_diferencas::text)) DO NOTHING
                        """,
                        records_control,
                        page_size=2000,
                    )
                conn.commit()


        # ==========================================================
        # 6) UPSERT na DIM (snapshot) — sem SCD2, sem DELETE, sem duplicar
        # ==========================================================
        if df_upsert.empty:
            print("✅ Nenhuma mudança detectada. Dim_unidades permanece igual.")
            return

        DIM_COLS = [
            "loj_idloja",
            "loj_doc",
            "loj_ie",
            "loj_im",
            "loj_xnome",
            "loj_fant",
            "loj_contato",
            "loj_cep",
            "loj_xlgr",
            "loj_nro",
            "loj_xcpl",
            "loj_xbairro",
            "loj_cmun",
            "loj_xmun",
            "loj_uf",
            "loj_cpais",
            "loj_xpais",
            "loj_fone",
            "loj_cnae",
            "loj_crt",
            "loj_email",
            "loj_site",
            "loj_infadic",
            "sys_dinsert",
            "sys_dupdate",
            "loj_indstatus",
            "sys_idinsert",
            "sys_idupdate",
            "hash_atributos",
            "dt_inicio_vigencia",
            "dt_fim_vigencia",
            "is_current",
            "dt_carga_etl",
            "loj_idloja_canonico",
        ]

        for c in DIM_COLS:
            if c not in df_upsert.columns:
                df_upsert[c] = None

        df_upsert = df_upsert[DIM_COLS]
        df_upsert = sanitize_df(df_upsert)

        # conversões leves para psycopg2
        def to_py(v):
            # nulos
            if v is None or v is pd.NA:
                return None

            # NaN
            try:
                if isinstance(v, float) and math.isnan(v):
                    return None
            except Exception:
                pass
            try:
                if isinstance(v, (np.floating,)) and np.isnan(v):
                    return None
            except Exception:
                pass

            # timestamps
            if isinstance(v, pd.Timestamp):
                return v.to_pydatetime()

            # numpy -> python
            if isinstance(v, (np.integer,)):
                return int(v)
            if isinstance(v, (np.floating,)):
                return float(v)
            if isinstance(v, (np.bool_,)):
                return bool(v)

            # date/datetime ok
            if isinstance(v, (datetime, date)):
                return v

            return v

        rows = []
        for r in df_upsert.itertuples(index=False, name=None):
            rows.append(tuple(to_py(x) for x in r))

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
                sys_dinsert = EXCLUDED.sys_dinsert,
                sys_dupdate = EXCLUDED.sys_dupdate,
                loj_indstatus = EXCLUDED.loj_indstatus,
                sys_idinsert = EXCLUDED.sys_idinsert,
                sys_idupdate = EXCLUDED.sys_idupdate,
                hash_atributos = EXCLUDED.hash_atributos,
                dt_inicio_vigencia = EXCLUDED.dt_inicio_vigencia,
                dt_fim_vigencia = EXCLUDED.dt_fim_vigencia,
                is_current = EXCLUDED.is_current,
                dt_carga_etl = EXCLUDED.dt_carga_etl,
                loj_idloja_canonico = EXCLUDED.loj_idloja_canonico;
        """

        conn = etl_pg.get_conn()
        with conn.cursor() as cur:
            execute_batch(cur, upsert_sql, rows, page_size=2000)
        conn.commit()

        print(f"✅ UPSERT concluído: {len(rows)} registros (novos + alterados). Sem duplicar loj_idloja, sem delete.")

    reconciliar_unidades_snapshot_com_alertas()
