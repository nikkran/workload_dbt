select 
    post_id,
    prospect_id::varchar as prospect_id
from {{ source('rpt', 'map_dialer_txt_prospect') }}
where 1=1 
    and post_id is not null
    and prospect_id is not null
group by 1, 2 
