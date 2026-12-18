-- Ключ витрины (event_date, segment) уникален.
select event_date, segment, count(*) as rows
from {{ ref('dm_segment_day') }}
group by 1, 2
having count(*) > 1
