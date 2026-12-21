select
    pk                          as ring_id,
    acct_id,
    origin_name,
    event_raw_ts::timestamp        as begin_ts,
    ring_finish_raw::timestamp    as finish_ts
from {{ source('dialer', 'ring_log') }}
where 1=1 
    and coalesce(owner_kind, '') <> 'sharedDevice' 
    and coalesce(origin_name, '') <> 'Dialer Events' 
    and event_raw_ts::date >= {{ workload_source_from() }}
    and (
          (flow = 'outgoing' and dest_num_kind <> 1
           and LENGTH(REGEXP_REPLACE(dest_num, '[^0-9]', '')) BETWEEN 7 AND 15)
       or (flow = 'incoming'  and origin_num_kind <> 1
           and outcome = 'Ring connected' and dur_sec >= 10
           and LENGTH(REGEXP_REPLACE(origin_num, '[^0-9]', '')) BETWEEN 7 AND 15)
    )
