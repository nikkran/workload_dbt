select
    pk                      as prospect_id,
    engagement_id,
    angle_id,
    advisor_id,
    creator_id,
    creation_ts,
    shown_by,
    is_shown,
    shown_ts
from {{ source('hub_ops', 'prospects') }}
where 1=1 
    and ((creation_ts::date >= {{ workload_source_from() }})
         or (is_shown = true AND shown_ts::date >= {{ workload_source_from() }}))
