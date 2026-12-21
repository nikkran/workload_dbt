select
    pk          as advisor_id,
    social_link
from {{ source('hub_crm', 'advisors') }}
where 1=1 
    and social_link ILIKE '%social.example/u/%'