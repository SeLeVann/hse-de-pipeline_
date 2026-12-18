-- Содержательная сверка: показатели витрины по дням совпадают с независимым
-- расчётом прямо по ODS (без dm_client_day). Возвращает расходящиеся дни.
with ods as (
    select
        event_date,
        count(*)                                                       as txn_cnt,
        count(*) filter (where status = 'settled')                     as settled_cnt,
        coalesce(sum(amount_mxn) filter (where status = 'settled'), 0) as settled_amount_mxn,
        count(*) filter (where status = 'reversed')                    as reversed_cnt,
        count(distinct client_id) filter (where status <> 'reversed')  as active_clients
    from {{ ref('ods_transactions') }}
    group by 1
),
dm as (
    select
        event_date,
        sum(txn_cnt)            as txn_cnt,
        sum(settled_cnt)        as settled_cnt,
        sum(settled_amount_mxn) as settled_amount_mxn,
        sum(reversed_cnt)       as reversed_cnt,
        sum(active_clients)     as active_clients
    from {{ ref('dm_segment_day') }}
    group by 1
)
select coalesce(o.event_date, d.event_date) as event_date, o.*, d.*
from ods o
full join dm d on d.event_date = o.event_date
where o.event_date is null or d.event_date is null
   or o.txn_cnt <> d.txn_cnt
   or o.settled_cnt <> d.settled_cnt
   or o.settled_amount_mxn <> d.settled_amount_mxn
   or o.reversed_cnt <> d.reversed_cnt
   or o.active_clients <> d.active_clients
