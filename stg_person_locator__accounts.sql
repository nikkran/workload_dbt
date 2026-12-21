select
    pk              as acct_id,
    lower(mail)    as mail
from {{ source('person_locator', 'accounts') }}
