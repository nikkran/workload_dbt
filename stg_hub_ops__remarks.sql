select
    obj_ref_id,
    obj_kind,
    creator_id,
    creation_ts
from {{ source('hub_ops', 'remarks') }}
where 1=1 
    and creation_ts::date >= {{ workload_source_from() }}