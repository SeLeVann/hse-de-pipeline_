-- Агрегат (день × сегмент) совпадает с деталями (клиент × день).
with detail as (
    select event_date, segment,
           sum(txn_cnt) as txn_cnt,
           sum(settled_amount_mxn) as settled_amount_mxn,
           count(distinct client_id) filter (where is_active) as active_clients
    from {{ ref('dm_client_day') }}
    group by 1, 2
)
select *
from detail d
full join {{ ref('dm_segment_day') }} s using (event_date, segment)
where d.txn_cnt is distinct from s.txn_cnt
   or d.settled_amount_mxn is distinct from s.settled_amount_mxn
   or d.active_clients is distinct from s.active_clients
