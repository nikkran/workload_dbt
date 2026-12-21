select
    person_id,
    latest_person_ask_id
from {{ source('person_locator', 'person_links_backup') }}
