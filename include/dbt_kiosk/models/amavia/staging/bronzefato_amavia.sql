{{ config(
    materialized='view',
    schema='elt_bronze',
    tags=['amavia'],
    enabled=(target.name == 'amavia')
) }}

select
    rel_idprod,
    rel_idmov,
    rel_idsessao,
    rel_idcaixa,
    rel_idloja,
    rel_tpmov,
    rel_idcadastro,
    rel_idvendedor,
    rel_idproduto,
    rel_nnf,
    rel_dhemi,
    sum_vtotal,
    rel_qcom
from {{ source('elt_bronze', 'relfatos_raw') }}
where
    rel_indstatusprod = 0
    and rel_indstatusmov  = 2
    and rel_indfinprod    = 1
    and rel_tpmov in (20, 31, 40, 70)
    and coalesce(sum_vtotal, 0) > 0
