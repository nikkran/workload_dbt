-- One row per ring tick x mapped prospect: a tick at the ring start and one per started minute
-- (hh:mm:01) until the ring ends, so a long ring occupies every 15-minute block it spans.
-- A ring mapped to N prospects gives each prospect weight 1/N.

with rings as (
    select 
        c.ring_id,
        lower(coalesce(u.mail, nm.mail))  as mail,
        c.begin_ts                        as start_utc,
        c.finish_ts                          as end_utc
    from {{ ref('stg_dialer__ring_log') }} c
    left join {{ ref('stg_dialer__accounts') }} u
        on c.acct_id is not null and u.acct_id = c.acct_id
    left join {{ ref('stg_rpt__dialer_missing_staffers') }} zcm
        on c.acct_id is null and zcm.dialer_origin_name = c.origin_name
    left join {{ ref('int_staffer_name_map') }} nm
        on c.acct_id is null and nm.full_nm = lower(coalesce(zcm.resolved_name, c.origin_name))
    -- 1-day buffer: rings that started the day before can still tick inside the window
    where c.begin_ts >= dateadd(day, -1, {{ workload_window_from() }})
    group by 1, 2, 3, 4 
),

numbers as (
    {{ numbers_0_999() }}
),

ring_ticks as (
    select ring_id, mail, start_utc as at_utc
    from rings

    union all

    select
        c.ring_id,
        c.mail,
        dateadd(second, 1, dateadd(minute, n.n, date_trunc('minute', c.start_utc)))
    from rings c
    join numbers n
        on  n.n between 1 and datediff(minute, date_trunc('minute', c.start_utc), c.end_utc)
        and dateadd(second, 1, dateadd(minute, n.n, date_trunc('minute', c.start_utc))) <= c.end_utc
    where c.end_utc is not null
),

ring_prospects as (     -- weight over ALL prospects of the ring
    select
        dialer_ring_id,
        prospect_id,
        1.0 / count(*) over (partition by dialer_ring_id) as share_wt
    from {{ ref('stg_rpt__dialer_ring_prospects') }}
    where dialer_ring_id in (select ring_id from rings)
)

select
    t.mail::varchar(256)           as mail,
    t.at_utc::timestamp             as at_utc,
    t.at_utc::date                  as evt_day,
    'ring'::varchar(32)             as action_kind,
    m.prospect_id::varchar(64)          as prospect_id,
    m.share_wt::float8                as share_wt
from ring_ticks t
left join ring_prospects m on m.dialer_ring_id = t.ring_id
where t.at_utc >= {{ workload_window_from() }}
