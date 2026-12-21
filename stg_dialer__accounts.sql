select
    pk              as acct_id,
    lower(mail)    as mail
from {{ source('dialer', 'accounts') }}
