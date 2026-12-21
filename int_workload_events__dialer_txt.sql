-- One row per outgoing TXT x mapped prospect. A post mapped to N prospects gives each prospect weight 1/N.

with txt as (
    select
        s.post_id,
        lower(coalesce(u.mail, nm.mail))  as mail,
        s.dispatched_ts                           as at_utc
    from {{ ref('stg_dialer__txt_posts') }} s
    left join {{ ref('stg_dialer__accounts') }} u
        on s.origin_owner_ref is not null and u.acct_id = s.origin_owner_ref
    left join {{ ref('stg_rpt__dialer_missing_staffers') }} zcm
        on s.origin_owner_ref is null and zcm.dialer_origin_name = s.origin_label
    left join {{ ref('int_staffer_name_map') }} nm
        on s.origin_owner_ref is null and nm.full_nm = lower(coalesce(zcm.resolved_name, s.origin_label))
    where s.dispatched_ts >= {{ workload_window_from() }}
),

txt_prospects as (      -- weight over ALL prospects of the post
    select
        post_id,
        prospect_id,
        1.0 / count(*) over (partition by post_id) as share_wt
    from {{ ref('stg_rpt__dialer_txt_prospects') }}
    where post_id in (select post_id from txt)
)

select
    s.mail::varchar(256)           as mail,
    s.at_utc::timestamp             as at_utc,
    s.at_utc::date                  as evt_day,
    'txt_sent'::varchar(32)         as action_kind,
    m.prospect_id::varchar(64)          as prospect_id,
    m.share_wt::float8                as share_wt
from txt s
left join txt_prospects m on m.post_id = s.post_id
