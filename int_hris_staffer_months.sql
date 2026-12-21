with site_tz AS (
    SELECT 'Site A' AS office, 'Europe/Lisbon' AS zone_name
    UNION ALL SELECT 'Site B', 'Europe/Lisbon'
    UNION ALL SELECT 'Site C', 'Europe/Madrid'
    UNION ALL SELECT 'Site D', 'America/Chicago'
    UNION ALL SELECT 'Site E', 'America/Denver'
    UNION ALL SELECT 'Site F', 'America/Phoenix'
    UNION ALL SELECT 'Site H', 'America/Lima'
    UNION ALL SELECT 'Site G', 'Asia/Singapore'
) 

select 
    a.mail,
    a.period_month, 
    max(COALESCE(s.zone_name, 'Europe/Lisbon'))  AS zone_name     -- max: always ONE row per email x month (no fan-out downstream)
from {{ ref('stg_rpt__hris_staffer_months') }} as a
LEFT JOIN site_tz s
    ON s.office = a.office
where period_month >= {{ workload_hris_from_month() }}
group by 1, 2
