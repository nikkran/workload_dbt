select
    lower(sender_mail)   as sender_mail,
    dispatched_ts,
    target_ref_id
from {{ source('hub_ops', 'outgoing_dispatches') }}
where 1=1 
    and dispatched_ts::date >= {{ workload_source_from() }} 