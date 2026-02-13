{{ config(materialized='view') }}

select *
from {{ ref('silverfatosaurus') }}
where rel_dhemi >= current_date - interval '60 days'
  and rel_dhemi <  current_date
