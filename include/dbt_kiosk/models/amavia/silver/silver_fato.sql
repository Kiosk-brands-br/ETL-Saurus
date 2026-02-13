{{ config(
    materialized='view',
    schema='elt_silver',
    alias='silver_fato',
    tags=['amavia'],
    enabled=(target.name == 'amavia')
) }}

select *
from {{ ref('silver_fato_amavia') }}
where rel_dhemi::date between current_date - interval '60 days'
                         and current_date - interval '1 day'
  and length(rel_idmov::text) > 15
  and is_legado = 0