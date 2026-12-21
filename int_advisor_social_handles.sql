select
    advisor_id,
    {{ social_handle('social_link') }} as sn_handle
from {{ ref('stg_hub_crm__advisors') }}
where social_link ilike '%social.example/u/%'
