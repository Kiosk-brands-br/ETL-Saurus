{{ config(
    materialized='view',
    schema='elt_silver',
    alias='silver_fato',
    tags=['yes'],
    enabled=(target.name == 'yes')
) }}

select *
from {{ ref('silver_fato_yes') }}
where rel_dhemi >= current_date - interval '60 days'
  and rel_dhemi <  current_date
