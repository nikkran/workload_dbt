with profile as (      -- only engagements present in account management are in scope
    select distinct engagement_id
    from {{ ref('stg_rpt__book_engagements') }}
)

select
    p.engagement_id,
    p.creation_ts                            as engagement_created_utc
from {{ ref('stg_hub_ops__engagements') }} p
join profile pr on pr.engagement_id = p.engagement_id
where p.creation_ts >= '{{ var('workload_engagement_start_date') }}'
--   and p.archived_ts is null           -- hidden engagements are out of scope
