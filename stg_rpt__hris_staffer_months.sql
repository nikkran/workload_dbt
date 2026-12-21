select
    lower(mail)                        as mail,
    lower(full_nm)                     as full_nm,
    date_trunc('month', snap_dt)::date     as period_month,
    office
from {{ source('rpt', 'hris_staff_monthly_snapshot') }}
where 1=1 
    -- and fte_share >= 0.9 
    and snap_dt::date >= {{ workload_hris_from_month() }}
