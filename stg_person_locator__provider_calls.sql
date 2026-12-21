select
    pk                                                      as provider_call_id,
    acct_id,
    person_ask_id,
    creation_ts                                              as creation_ts_local,
    convert_timezone('Europe/Lisbon', 'UTC', creation_ts)    as asked_ts_utc
from {{ source('person_locator', 'provider_calls') }}
where 1=1 
    and creation_ts::date >= {{ workload_source_from() }}