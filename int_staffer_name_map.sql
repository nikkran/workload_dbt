select
    full_nm,
    max(mail) as mail
from {{ ref('stg_rpt__hris_staffer_months') }}
where period_month >= {{ workload_hris_from_month() }}
group by 1
