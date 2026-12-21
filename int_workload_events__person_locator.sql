-- Person locator lookups mapped to a PROSPECT (same columns as the other workload_events models).
--
-- One event per person request (the user's lookup), from BOTH sources, counted once:
--   person_asks : the lookup itself, with its person_id (only kept for the last ~3 months)
--   provider_calls     : the provider rings behind a lookup (0..n per person_ask_id), full history
-- Full outer join on person_ask_id: matched requests count once, requests found in only one
-- of the two tables are kept too. Provider rings of the same lookup collapse into one event.
--
-- Mapping: person (person_asks.person_id, else person_links / person_links_backup)
--   -> Social handle -> Hub advisor -> closest-in-time prospect of that advisor, on an in-scope engagement,
--      created by the SAME user who made the request.
-- Unmapped requests are kept with a null prospect_id (dropped downstream by the join to int_prospect_engagements).

with cr as (
    select
        person_ask_id::varchar(64)     as pl_ask_id,
        person_ask_id,
        acct_id,
        person_id,
        asked_ts_utc                    as at_utc
    from {{ ref('stg_person_locator__person_asks') }}
    -- 1-day buffer: the API rings of a lookup follow it within minutes; the buffer lets a ring
    -- inside the window find its lookup when the lookup itself is just before the window
    where asked_ts_utc >= dateadd(day, -1, {{ workload_window_from() }})
),

api as (            -- one row per lookup; a ring without a person_ask_id is its own lookup
    select
        coalesce(person_ask_id::varchar, 'api-' || provider_call_id::varchar)::varchar(64) as pl_ask_id,
        max(person_ask_id)             as person_ask_id,
        max(acct_id)                        as acct_id,
        min(asked_ts_utc)               as at_utc,
        count(*)                            as n_provider_calls
    from {{ ref('stg_person_locator__provider_calls') }}
    where asked_ts_utc >= dateadd(day, -1, {{ workload_window_from() }})
    group by 1
),

requests as (
    select
        coalesce(cr.pl_ask_id, api.pl_ask_id)              as pl_ask_id,
        coalesce(cr.person_ask_id, api.person_ask_id)    as person_ask_id,
        coalesce(cr.acct_id, api.acct_id)                          as acct_id,
        cr.person_id,
        coalesce(cr.at_utc, api.at_utc)                            as at_utc,
        case when cr.pl_ask_id is null  then 'provider_calls'
             when api.pl_ask_id is null then 'person_asks'
             else 'both' end                                        as ask_origin,
        coalesce(api.n_provider_calls, 0)                            as n_provider_calls
    from cr
    full outer join api on api.pl_ask_id = cr.pl_ask_id
),

requests_in_window as (
    select r.*, u.mail
    from requests r
    left join {{ ref('stg_person_locator__accounts') }} u on u.acct_id = r.acct_id
    where r.at_utc >= {{ workload_window_from() }}
),

person_links as (            -- one person per person request
    select latest_person_ask_id, max(person_id) as person_id
    from {{ ref('stg_person_locator__person_links') }}
    group by 1
),

person_links_backup as (
    select latest_person_ask_id, max(person_id) as person_id
    from {{ ref('stg_person_locator__person_links_backup') }}
    group by 1
),

request_person as (
    select
        r.pl_ask_id,
        coalesce(r.person_id, cd.person_id, cdr.person_id) as person_id
    from requests_in_window r
    left join person_links cd           on cd.latest_person_ask_id  = r.person_ask_id
    left join person_links_backup cdr on cdr.latest_person_ask_id = r.person_ask_id
),

request_advisor as (
    select rc.pl_ask_id, es.advisor_id
    from request_person rc
    join {{ ref('stg_person_locator__persons') }} c on c.person_id = rc.person_id
    join {{ ref('int_advisor_social_handles') }} es
        on es.sn_handle = {{ social_handle('c.social_profile_link') }}
    group by 1, 2
),

direct as (                         -- ONE prospect per request: closest prospect of the advisor(s) created by the same user
    select pl_ask_id, prospect_id
    from (
        select
            r.pl_ask_id,
            l.prospect_id::varchar as prospect_id,
            row_number() over (
                partition by r.pl_ask_id
                order by abs(datediff(minute, r.at_utc, l.creation_ts)), l.prospect_id
            ) as rn
        from requests_in_window r
        join request_advisor re                           on re.pl_ask_id = r.pl_ask_id
        join {{ ref('stg_hub_ops__prospects') }} l    on l.advisor_id = re.advisor_id
        join {{ ref('int_engagements') }} p                 on p.engagement_id = l.engagement_id
        join {{ ref('stg_hub_hr__staffers') }} emp on emp.staffer_id = l.creator_id
        where emp.mail = r.mail
    ) x
    where rn = 1
)

select
    r.mail::varchar(256)                   as mail,
    r.at_utc::timestamp                     as at_utc,
    r.at_utc::date                          as evt_day,
    'person_locator_request'::varchar(32)   as action_kind,
    d.prospect_id::varchar(64)                  as prospect_id,
    1.0::float8                             as share_wt,
    r.pl_ask_id,
    r.ask_origin::varchar(32)           as ask_origin,
    r.n_provider_calls
from requests_in_window r
left join direct d on d.pl_ask_id = r.pl_ask_id
