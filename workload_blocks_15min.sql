{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='block_date',
    on_schema_change='append_new_columns',
    dist='engagement_id',
    sort=['block_date', 'engagement_id']
) }}
-- Workload per 15-minute block x agent x engagement x angle (UTC).
--
-- Each agent's 15 minutes are split across ALL in-scope engagement x angle pairs they touched
-- in that block (angle comes from the prospect, person locator requests included),
-- proportionally to their (weighted) activities, so workload_hours sums to 0.25 per agent x block
-- before filtering. Rows are then kept for every block overlapping or after engagement creation,
-- with no upper limit: all workload on the engagement counts.
--
-- steps / n_steps list what the agent did on that engagement x angle in the block,
-- e.g. 'ring_minutes:15, txt_sent:2, prospect_created:1'. steps_detail lists each action with its
-- HQ time (Europe/Lisbon), e.g. '10:02:13 prospect_created, 10:05:44 txt_sent, 10:06:30-10:14:01 ring'.
--
-- Incremental: delete+insert on block_date over the workload window (last workload_reprocess_days days).
-- Blocks never straddle midnight, so replacing whole days is exact.

with prospect_events as (
    select mail, at_utc, action_kind, prospect_id, share_wt from {{ ref('int_workload_events__dialer_rings') }}
    where at_utc >= {{ workload_window_from() }}
    union all
    select mail, at_utc, action_kind, prospect_id, share_wt from {{ ref('int_workload_events__dialer_txt') }}
    where at_utc >= {{ workload_window_from() }}
    union all
    select mail, at_utc, action_kind, prospect_id, share_wt from {{ ref('int_workload_events__hub') }}
    where at_utc >= {{ workload_window_from() }}
    union all
    select mail, at_utc, action_kind, prospect_id, share_wt from {{ ref('int_workload_events__offers') }}
    where at_utc >= {{ workload_window_from() }}
    union all
    select mail, at_utc, action_kind, prospect_id, share_wt from {{ ref('int_workload_events__person_locator') }}
    where at_utc >= {{ workload_window_from() }}
),

engagement_events as (
    select ev.mail, ev.at_utc, ev.action_kind, lp.engagement_id, lp.angle_id, ev.share_wt
    from prospect_events ev
    join {{ ref('int_prospect_engagements') }} lp on lp.prospect_id = ev.prospect_id
    where ev.mail is not null
),

flagged as (        -- keep events of people not found in HRIS, but flag them
    select
        pe.*,
        case when e.mail is null then 0 else 1 end as hris_hit,
        coalesce(e.zone_name, 'Europe/Lisbon')             as zone_name          -- not in HRIS: Lisbon, like unmapped sites
    from engagement_events pe
    left join {{ ref('int_hris_staffer_months') }} e
        on  e.mail = pe.mail
        and e.period_month = date_trunc('month', pe.at_utc)::date
),

block_engagement_action as (     -- one row per block x agent x engagement x angle x activity type
    select
        mail,
        engagement_id,
        angle_id,
        {{ block_15min('at_utc') }}      as block_utc,
        action_kind,
        max(hris_hit)                as hris_hit,
        max(zone_name)                         as zone_name,              -- one zone_name per email x month, a block never spans two months
        sum(share_wt)                     as activities,
        -- number of steps of this type: a ring / TXT mapped to several prospects of the same
        -- engagement x angle fans out into one row per prospect, so count it once (distinct
        -- timestamp; for rings that is one per ring minute). Other events are one row per action.
        case when action_kind in ('ring', 'txt_sent') then count(distinct at_utc)
             else count(*) end          as n_steps
    from flagged
    group by 1, 2, 3, 4, 5
),

block_engagement as (
    select
        mail,
        engagement_id,
        angle_id,
        block_utc,
        max(hris_hit)                as hris_hit,
        max(zone_name)                         as zone_name,
        sum(activities)                 as activities,
        sum(n_steps)                  as n_steps,
        listagg(
            case when action_kind = 'ring' then 'ring_minutes' else action_kind end || ':' || n_steps,
            ', '
        ) within group (order by n_steps desc, action_kind)::varchar(1024) as steps
    from block_engagement_action
    group by 1, 2, 3, 4
),

-- ---- one row per individual action, for the timestamped list (steps_detail) ----------------

ring_ticks as (     -- a ring mapped to several prospects of the engagement x angle fans out: keep each tick once
    select distinct mail, engagement_id, angle_id, {{ block_15min('at_utc') }} as block_utc, at_utc
    from flagged
    where action_kind = 'ring'
),

ring_ticks_numbered as (    -- ticks are <= ~1 min apart within a ring: a longer gap starts a new ring
    select
        *,
        sum(case when prev_ts is null or datediff(second, prev_ts, at_utc) > 61 then 1 else 0 end) over (
            partition by mail, engagement_id, angle_id, block_utc
            order by at_utc rows unbounded preceding
        ) as ring_n
    from (
        select
            *,
            lag(at_utc) over (partition by mail, engagement_id, angle_id, block_utc order by at_utc) as prev_ts
        from ring_ticks
    ) t
),

single_actions as (
    select mail, engagement_id, angle_id, {{ block_15min('at_utc') }} as block_utc,
           action_kind, at_utc as start_utc, at_utc as end_utc
    from flagged
    where action_kind not in ('ring', 'txt_sent')

    union all
    select distinct mail, engagement_id, angle_id, {{ block_15min('at_utc') }},
           action_kind, at_utc, at_utc
    from flagged
    where action_kind = 'txt_sent'          -- same fan-out as rings: one row per post

    union all
    select mail, engagement_id, angle_id, block_utc,
           'ring', min(at_utc), max(at_utc)    -- one row per ring (its part inside the block)
    from ring_ticks_numbered
    group by mail, engagement_id, angle_id, block_utc, ring_n
),

block_engagement_detail as (
    select
        mail,
        engagement_id,
        angle_id,
        block_utc,
        listagg(
            to_char(convert_timezone('Europe/Lisbon', start_utc), 'HH24:MI:SS')
            || case when action_kind = 'ring'
                    then '-' || to_char(convert_timezone('Europe/Lisbon', end_utc), 'HH24:MI:SS')
                    else '' end
            || ' ' || action_kind,
            ', '
        ) within group (order by start_utc, action_kind)::varchar(65535) as steps_detail
    from single_actions
    group by 1, 2, 3, 4
),

block_alloc as (     -- split each agent's quarter-hour across every engagement x angle touched (before filtering)
    select
        *,
        0.25 * activities / sum(activities) over (partition by mail, block_utc) as workload_hours
    from block_engagement
),

final as (
    select
        sa.block_utc::date                                               as block_date,
        sa.block_utc,
        convert_timezone(sa.zone_name, sa.block_utc)                            as block_local,
        convert_timezone(sa.zone_name, sa.block_utc)::date                      as block_date_local,
        convert_timezone('Europe/Lisbon', sa.block_utc)                  as block_hq,
        sa.zone_name                                                          as agent_tz,
        sa.mail                                                        as agent_email,
        sa.hris_hit                                                  as in_hris,
        sa.engagement_id,
        sa.angle_id,
        p.engagement_created_utc,
        sa.workload_hours,
        sa.n_steps,
        sa.steps,
        d.steps_detail
    from block_alloc sa
    join {{ ref('int_engagements') }} p on p.engagement_id = sa.engagement_id
    left join block_engagement_detail d
        on  d.mail      = sa.mail
        and d.engagement_id = sa.engagement_id
        and d.block_utc   = sa.block_utc
        and (d.angle_id = sa.angle_id or (d.angle_id is null and sa.angle_id is null))
    where dateadd(minute, 15, sa.block_utc) > p.engagement_created_utc     -- block overlaps or follows creation
)

select
    *,
    getdate() as refreshed_at
from final
