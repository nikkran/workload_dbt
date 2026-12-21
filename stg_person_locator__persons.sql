select
    pk                      as person_id,
    social_profile_link
from {{ source('person_locator', 'persons') }}
where 1=1 
    and social_profile_link ILIKE '%social.example/u/%'
