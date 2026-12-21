select
    dialer_origin_name,
    resolved_name
from {{ source('rpt', 'map_dialer_missing_staffers') }}
