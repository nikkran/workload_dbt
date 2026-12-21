select
    prospect_id,
    creation_ts
from {{ source('hub_ops', 'vetting_replies') }}
where 1=1 
    and creation_ts::date >= {{ workload_source_from() }}