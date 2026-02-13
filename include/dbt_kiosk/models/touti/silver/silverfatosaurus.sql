{{ config(
    materialized='incremental',
    unique_key='rel_idprod',
    incremental_strategy='delete+insert'
) }}

{# =========================
   Parâmetros do modelo
   ========================= #}
{% set full_start   = var('full_start', '2000-01-01') %}
{% set full_end     = var('full_end', none) %}               {# none = hoje #}
{% set mode         = var('mode', 'daily') %}                {# daily | full #}
{% set cutover_date = var('cutover_date', '2026-02-01') %}   {# troca de regra #}

with
-- IDs que disparam normalização (kits-pai / SKUs base)
kit_pai as (
  select * from (values
    (227::bigint),(259),(264),(504),(597),(626),(642)
  ) v(rel_idproduto_kit_pai)
),

-- ==========================
-- RANGE ANTIGO (até 31/01/2026)
-- ==========================
kit_range_old as (
  select * from (values
    (  0.0::numeric,  39.9::numeric, 253::bigint, 30::int), -- AMOSTRA
    ( 39.9::numeric,  80.0::numeric, 235::bigint, 10::int), -- KIT 01
    ( 80.0::numeric, 110.0::numeric, 216::bigint, 10::int), -- KIT 02
    (110.0::numeric, 160.0::numeric, 218::bigint, 10::int), -- KIT 03
    (160.0::numeric, 210.0::numeric, 220::bigint, 10::int), -- KIT 04
    (210.0::numeric, 260.0::numeric, 221::bigint, 10::int), -- KIT 05
    (260.0::numeric, 310.0::numeric, 223::bigint, 10::int), -- KIT 06
    (310.0::numeric, 350.0::numeric, 224::bigint, 10::int), -- KIT 07
    (350.0::numeric, 400.0::numeric, 225::bigint, 10::int), -- KIT 08
    (400.0::numeric, 420.0::numeric, 226::bigint, 10::int), -- KIT 09

    -- especial: KIT 10 dentro de 320..400 ganha prioridade e "rouba" de KIT08
    (320.0::numeric, 400.0::numeric, 227::bigint, 20::int),

    (420.0::numeric, 9999999::numeric, 99999::bigint, 30::int) -- acima teto => 99999
  ) v(inferior_excl, superior_incl, rel_idproduto_norm, prioridade)
),

-- ==========================
-- RANGE NOVO (a partir de 01/02/2026)
-- ==========================
kit_range_new as (
  select * from (values
    (  0.0::numeric,   39.9::numeric, 253::bigint, 30::int), -- amostra
    ( 39.9::numeric,   79.9::numeric, 235::bigint, 10::int), -- kit 1
    ( 79.9::numeric,  109.9::numeric, 216::bigint, 10::int), -- kit 2

    -- base kit 3
    (109.9::numeric,  174.9::numeric, 218::bigint, 10::int), -- kit 3
    -- kit 4 e 5 (faixas específicas)
    (174.9::numeric,  224.0::numeric, 220::bigint, 10::int), -- kit 4
    (224.0::numeric,  272.0::numeric, 221::bigint, 10::int), -- kit 5

    -- base kit 6
    (272.0::numeric,  308.0::numeric, 223::bigint, 10::int), -- kit 6
    -- kit 7/8 (faixas)
    (308.0::numeric,  356.0::numeric, 224::bigint, 10::int), -- kit 7
    (356.0::numeric,  389.0::numeric, 225::bigint, 10::int), -- kit 8

    -- kit 10 com prioridade maior
    (389.0::numeric,  411.0::numeric, 227::bigint, 20::int), -- kit 10
    -- kit 9 depois
    (411.0::numeric,  460.0::numeric, 226::bigint, 10::int), -- kit 9

    (460.0::numeric, 9999999::numeric, 99999::bigint, 30::int)
  ) v(inferior_excl, superior_incl, rel_idproduto_norm, prioridade)
),

-- Fator do kit (quantidade)
kit_fator as (
  select * from (values
    (235::bigint,  1::int),
    (216::bigint,  2::int),
    (218::bigint,  3::int),
    (220::bigint,  4::int),
    (221::bigint,  5::int),
    (223::bigint,  6::int),
    (224::bigint,  7::int),
    (225::bigint,  8::int),
    (226::bigint,  9::int),
    (227::bigint, 10::int)
  ) v(rel_idproduto_norm, fator_qtd)
),

base as (
  select
    rel_idprod,
    rel_idmov,
    rel_idsessao,
    rel_idcaixa,
    rel_idloja,
    rel_idcadastro,
    rel_idvendedor,
    rel_nnf,
    rel_dhemi::date as rel_dhemi,
    sum_vtotal,
    rel_qcom,
    rel_idproduto,
    rel_tpmov,
    rel_indstatusprod,
    rel_indstatusmov,
    rel_indfinprod,
    sys_dupdate
  from {{ ref('stg_relfatos') }}
  where sum_vtotal > 0

    {# ====== CARGA HISTÓRICA (FULL) ====== #}
    {% if mode == 'full' %}
      and rel_dhemi >= '{{ full_start }}'::date
      {% if full_end %}
        and rel_dhemi <  '{{ full_end }}'::date
      {% else %}
        and rel_dhemi <  current_date
      {% endif %}

    {# ====== ROTINA DIÁRIA (DAILY) ====== #}
    {% else %}
      and rel_dhemi >= current_date - interval '60 days'
      and rel_dhemi <  current_date

      {% if is_incremental() %}
        and sys_dupdate >= (
              select coalesce(max(sys_dupdate), timestamp '1900-01-01')
              from {{ this }}
        ) - interval '7 days'
      {% endif %}
    {% endif %}

    -- filtros de negócio
    and rel_indstatusprod = 0
    and rel_indstatusmov  = 2
    and rel_indfinprod    = 1
    and rel_tpmov in (20, 40, 70)
),

marcado as (
  select
    b.*,
    (kp.rel_idproduto_kit_pai is not null) as is_kit_pai
  from base b
  left join kit_pai kp
    on kp.rel_idproduto_kit_pai = b.rel_idproduto
),

classificado as (
  select
    m.*,
    case
      when m.is_kit_pai then
        coalesce(
          r.rel_idproduto_norm,
          case
            when m.sum_vtotal < 39.99 then 253
            when m.sum_vtotal > 9999999 then 99999
            else m.rel_idproduto
          end
        )
      else m.rel_idproduto
    end as rel_idproduto_norm
  from marcado m

  left join lateral (
    select kr.rel_idproduto_norm
    from (
      select * from kit_range_new where m.rel_dhemi >= '{{ cutover_date }}'::date
      union all
      select * from kit_range_old where m.rel_dhemi <  '{{ cutover_date }}'::date
    ) kr
    where m.sum_vtotal >  kr.inferior_excl
      and m.sum_vtotal <= kr.superior_incl
    order by kr.prioridade desc, kr.superior_incl asc
    limit 1
  ) r on m.is_kit_pai
)

select
  c.rel_idprod,
  c.rel_idmov,
  c.rel_idsessao,
  c.rel_idcaixa,
  c.rel_idloja,
  c.rel_idcadastro,
  c.rel_idvendedor,
  c.rel_idproduto_norm as rel_idproduto,
  c.rel_tpmov,
  c.rel_indstatusprod,
  c.rel_indstatusmov,
  c.rel_indfinprod,
  c.rel_nnf,
  c.rel_dhemi,
  c.sum_vtotal,
  c.sys_dupdate,

  case
    when c.rel_idproduto_norm = 99999 then floor(c.sum_vtotal / 38)
    when c.rel_idproduto_norm = 630   then floor(c.sum_vtotal / 125)
    when kf.fator_qtd is not null and c.rel_qcom <> kf.fator_qtd
      then (kf.fator_qtd * c.rel_qcom)
    else c.rel_qcom
  end as rel_qcom
from classificado c
left join kit_fator kf
  on kf.rel_idproduto_norm = c.rel_idproduto_norm

