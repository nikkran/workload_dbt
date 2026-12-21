-- Each offer is matched to ONE prospect of an in-scope engagement:
--   candidates : prospects of the same advisor, created by the SAME staffer who created the offer,
--                created before the offer
--   1st choice : the prospect whose PRESENTATION is closest in time to the offer (presented prospects first)
--   2nd choice : (not presented / tie) the prospect CREATED closest before the offer

with ranked as (
    select
        a.offer_id,
        emp.mail,
        a.creation_ts                                                    as at_utc,
        l.prospect_id::varchar                                              as prospect_id,
        case when l.shown_ts is not null
             then 'closest presentation' else 'closest prospect creation' end as pick_rule,
        row_number() over (
            partition by a.offer_id
            order by case when l.shown_ts is not null then 0 else 1 end,
                     abs(datediff(minute, l.shown_ts, a.creation_ts)),
                     datediff(minute, l.creation_ts, a.creation_ts)
        )                                                               as rn
    from {{ ref('stg_hub_crm__offers') }} a
    join {{ ref('stg_hub_hr__staffers') }} emp on emp.staffer_id = a.creator_id
    join {{ ref('stg_hub_ops__prospects') }} l
        on  l.advisor_id  = a.advisor_id
        and l.creator_id = a.creator_id
        and l.creation_ts <= a.creation_ts
    join {{ ref('int_engagements') }} p on p.engagement_id = l.engagement_id
    where a.creation_ts >= {{ workload_window_from() }}
)

select
    mail::varchar(256)             as mail,
    at_utc::timestamp               as at_utc,
    at_utc::date                    as evt_day,
    'offer'::varchar(32)     as action_kind,
    prospect_id::varchar(64)            as prospect_id,
    1.0::float8                     as share_wt,
    offer_id,
    pick_rule::varchar(32)         as pick_rule
from ranked
where rn = 1
