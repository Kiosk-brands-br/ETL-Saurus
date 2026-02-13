{{ config(
    materialized='incremental',
    schema='elt_silver',
    alias='silver_fato_yes',
    incremental_strategy='delete+insert',
    unique_key='sk_merge',
    on_schema_change='append_new_columns',
    tags=['yes'],
    enabled=true,
    post_hook="
      insert into elt_controle.etl_watermarks_silver (
        pipeline_name,
        source_pipeline_name,
        last_watermark_in,
        last_watermark_out,
        updated_at
      )
      values (
        'yes__silver__silver_fato_yes',
        'yes__bronze__relfatos',
        (
          select coalesce(last_watermark, '1900-01-01'::timestamp)
          from elt_controle.elt_watermarks
          where pipeline_name='yes__bronze__relfatos'
        ),
        (
          select coalesce(last_watermark, '1900-01-01'::timestamp)
          from elt_controle.elt_watermarks
          where pipeline_name='yes__bronze__relfatos'
        ),
        now()
      )
      on conflict (pipeline_name) do update
      set
        source_pipeline_name = excluded.source_pipeline_name,
        last_watermark_in    = excluded.last_watermark_in,
        last_watermark_out   = excluded.last_watermark_out,
        updated_at           = excluded.updated_at;
    "
) }}

{% if flags.FULL_REFRESH %}
  {{ exceptions.raise_compiler_error("NÃO use --full-refresh neste model (bootstrap já foi feito).") }}
{% endif %}

{# ==========================================================
   Watermark da Bronze (fonte do incremental)
   - TABELA CORRETA: elt_controle.elt_watermarks
   ========================================================== #}
{% set wm_query %}
  select coalesce(last_watermark, '1900-01-01'::timestamp) as wm
  from elt_controle.elt_watermarks
  where pipeline_name = 'yes__bronze__relfatos'
{% endset %}

{% set res = run_query(wm_query) %}
{% if execute %}
  {% set wm_val = res.columns[0].values()[0] %}
{% else %}
  {% set wm_val = none %}
{% endif %}

{% if wm_val is none %}
  {% set wm = '1900-01-01 00:00:00' %}
{% else %}
  {# garante string válida pro timestamp '...' #}
  {% set wm = wm_val|string %}
{% endif %}

with base as (
    select
        rel_idprod::text       as rel_idprod,
        rel_idmov::text        as rel_idmov,
        rel_idsessao::text     as rel_idsessao,
        rel_idcaixa::int       as rel_idcaixa,
        rel_idloja::bigint     as rel_idloja,
        rel_tpmov::int         as rel_tpmov,
        rel_idcadastro::int    as rel_idcadastro,
        rel_idvendedor::int    as rel_idvendedor,
        rel_idproduto::bigint  as rel_idproduto,
        rel_nnf::int           as rel_nnf,
        rel_dhemi::timestamp   as rel_dhemi,
        sum_vtotal::numeric    as sum_vtotal,
        rel_qcom::numeric      as rel_qcom,

        0::smallint            as is_legado,
        now()                  as loaded_at,

        md5(concat_ws('|',
          'K',
          coalesce(rel_idprod::text,   '∅'),
          coalesce(rel_idmov::text,    '∅'),
          coalesce(rel_idloja::text,   '∅'),
          coalesce(rel_idproduto::text,'∅')
        )) as sk_merge,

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

        sys_dupdate::timestamp as sys_dupdate

    from {{ source('elt_bronze', 'relfatos_raw') }}
    where
        rel_indstatusprod = 0
        and rel_indstatusmov  = 2
        and rel_indfinprod    = 1
        and rel_tpmov in (20, 40, 70)
        and coalesce(sum_vtotal, 0) > 0
        and length(rel_idmov::text) > 15
        and brand = 'YES'
        and source_system = 'saurus'

        {% if is_incremental() %}
          -- ✅ safe window: watermark bronze - 7 dias
          and sys_dupdate >= (timestamp '{{ wm }}' - interval '7 days')
        {% endif %}
),

dedup as (
    select *
    from (
        select
            b.*,
            row_number() over (
              partition by sk_merge
              order by sys_dupdate desc nulls last, rel_dhemi desc
            ) as rn
        from base b
    ) x
    where rn = 1
)

select
  rel_idprod, rel_idmov, rel_idsessao, rel_idcaixa, rel_idloja, rel_tpmov,
  rel_idcadastro, rel_idvendedor, rel_idproduto, rel_nnf, rel_dhemi,
  sum_vtotal, rel_qcom, is_legado, sk_merge, sk_fato, loaded_at
from dedup
