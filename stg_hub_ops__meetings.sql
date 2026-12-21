select
    pk                  as meeting_id,
    prospect_id,
    creator_id,
    creation_ts,
    begins_ts,
    state_cd,
    writeoff_reason
from {{ source('hub_ops', 'meetings') }}
where 1=1 
    and ((state_cd = 2 
          and begins_ts::date >= {{ workload_source_from() }})
         or creation_ts::date >= {{ workload_source_from() }})
