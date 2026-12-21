select distinct     -- the source repeats some posts (identical rows)
    post_id,
    origin_owner_ref,
    origin_label,
    event_raw_ts::timestamp    as dispatched_ts
from {{ source('dialer', 'txt_event_log') }}
where 1=1 
    and flow = 'Out' 
    and event_raw_ts::date >= {{ workload_source_from() }}