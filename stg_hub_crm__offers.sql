select
    pk          as offer_id,
    advisor_id,
    creator_id,
    creation_ts
from {{ source('hub_crm', 'offers') }}
where 1=1 
    and creation_ts::date >= {{ workload_source_from() }}
