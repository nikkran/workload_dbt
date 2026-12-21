select
    pk          as engagement_id,
    creation_ts,
    archived_ts
from {{ source('hub_ops', 'engagements') }}
where 1=1
