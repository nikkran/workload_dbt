-- Hub activity, one row per action, weight 1:
--   prospect_created, presented, meeting_created, mail_dispatched, vetting_reply, remark_created

with staffers as (
    select staffer_id, mail from {{ ref('stg_hub_hr__staffers') }}
),

prospects as (
    select * from {{ ref('stg_hub_ops__prospects') }}
),

events as (
    select emp.mail, l.creation_ts as at_utc, 'prospect_created' as action_kind, l.prospect_id::varchar as prospect_id
    from prospects l
    join staffers emp on emp.staffer_id = l.creator_id
    where l.creation_ts >= {{ workload_window_from() }}

    union all
    select emp.mail, l.shown_ts, 'presented', l.prospect_id::varchar
    from prospects l
    join staffers emp on emp.staffer_id = l.shown_by
    where l.is_shown = true
      and l.shown_ts >= {{ workload_window_from() }}

    union all
    select emp.mail, c.begins_ts, 'meeting_starts', c.prospect_id::varchar
    from {{ ref('stg_hub_ops__meetings') }} c
    join staffers emp on emp.staffer_id = c.creator_id
    where c.begins_ts >= {{ workload_window_from() }}

    union all
    select emp.mail, c.creation_ts, 'meeting_created', c.prospect_id::varchar
    from {{ ref('stg_hub_ops__meetings') }} c
    join staffers emp on emp.staffer_id = c.creator_id
    where c.creation_ts >= {{ workload_window_from() }}

    union all
    select o.sender_mail, o.dispatched_ts, 'mail_dispatched', o.target_ref_id::varchar
    from {{ ref('stg_hub_ops__outgoing_communications') }} o
    where o.dispatched_ts >= {{ workload_window_from() }}

    union all
    -- vetting replies are credited to the prospect owner
    select emp.mail, sa.creation_ts, 'vetting_reply', l.prospect_id::varchar
    from {{ ref('stg_hub_ops__vetting_replies') }} sa
    join prospects l       on l.prospect_id = sa.prospect_id
    join staffers emp on emp.staffer_id = l.creator_id
    where sa.creation_ts >= {{ workload_window_from() }}

    union all
    select emp.mail, n.creation_ts, 'remark_created', n.obj_ref_id::varchar
    from {{ ref('stg_hub_ops__remarks') }} n
    join staffers emp on emp.staffer_id = n.creator_id
    where n.obj_kind = 'prospect'         -- obj_ref_id is a prospect id only for prospect remarks
      and n.creation_ts >= {{ workload_window_from() }}
)

select
    mail::varchar(256)             as mail,
    at_utc::timestamp               as at_utc,
    at_utc::date                    as evt_day,
    action_kind::varchar(32)      as action_kind,
    prospect_id::varchar(64)            as prospect_id,
    1.0::float8                     as share_wt
from events
