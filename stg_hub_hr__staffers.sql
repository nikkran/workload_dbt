select
    pk              as staffer_id,
    lower(mail)    as mail
from {{ source('hub_hr', 'staffers') }}
