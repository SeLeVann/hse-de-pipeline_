-- Ключ детального слоя (event_date, client_id) уникален.
select event_date, client_id, count(*) as rows
from {{ ref('dm_client_day') }}
group by 1, 2
having count(*) > 1
