select 
    dialer_ring_id,
    prospect_id::varchar as prospect_id
from {{ source('rpt', 'map_dialer_ring_prospect') }}
where 1=1 
    and dialer_ring_id is not null 
    and prospect_id is not null 
group by 1, 2 
