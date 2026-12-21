select
    prospect_id,
    kind        as ask_kind,
    creation_ts
from {{ source('hub_ops', 'customer_prospect_asks') }}
where 1=1 
    and kind = 4
