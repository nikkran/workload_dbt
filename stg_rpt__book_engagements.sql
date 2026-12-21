-- Engagements in account management: the last 2 calendar years (recent) plus the 2-7 years before (archive).
-- The two tables don't overlap, so together they cover every engagement since 2019.
select
    engagement_id
from {{ source('rpt', 'book_snapshot_recent') }}
where 1=1
    and slice_name = 'Forecast'
--   and product_kind = 'Advisor Session'
--   and service_kind   = 'Advisor Sessions'

union all

select
    engagement_id
from {{ source('rpt', 'book_snapshot_archive') }}
where 1=1
    and slice_name = 'Forecast'
--   and product_kind = 'Advisor Session'
--   and service_kind   = 'Advisor Sessions'
