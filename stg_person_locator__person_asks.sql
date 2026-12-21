select
    pk                                                      as person_ask_id,
    acct_id,
    person_id,
    state_cd,
    creation_ts                                              as creation_ts_local,
    convert_timezone('Europe/Lisbon', 'UTC', creation_ts)    as asked_ts_utc
from {{ source('person_locator', 'person_asks') }}
where 1=1
    and creation_ts::date >= {{ workload_source_from() }}
