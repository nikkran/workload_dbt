select
    l.prospect_id::varchar      as prospect_id,
    l.engagement_id,
    l.angle_id
from {{ ref('stg_hub_ops__prospects') }} l
join {{ ref('int_engagements') }} p on p.engagement_id = l.engagement_id
