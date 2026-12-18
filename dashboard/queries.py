"""SQL карточек дашборда. Те же запросы используются для сверки BI с SQL
(scripts/bi_reconcile.py), поэтому значения на экране и в сверке считаются
одинаково. Параметры: d1, d2 — границы периода (включительно), segments — список.

Правила агрегации по семантике:
* суммы и количества — sum по строкам витрины;
* средний чек и доля отмен — отношение сумм за период, а не среднее дневных значений;
* уникальные активные клиенты за период — count(distinct) по детальному слою
  dm_client_day (дневные active_clients по дням складывать нельзя).
"""

FILTER = "event_date between %(d1)s and %(d2)s and segment = any(%(segments)s)"

BOUNDS = "select min(event_date), max(event_date) from dm.dm_segment_day"

KPI = f"""
select
    coalesce(sum(settled_amount_mxn), 0)                                   as turnover_mxn,
    coalesce(sum(txn_cnt), 0)                                              as txn_cnt,
    round(sum(settled_amount_mxn) / nullif(sum(settled_cnt), 0), 2)        as avg_check_mxn,
    round(100.0 * sum(reversed_cnt) / nullif(sum(txn_cnt), 0), 2)          as reversed_pct
from dm.dm_segment_day
where {FILTER}
"""

ACTIVE_CLIENTS = f"""
select count(distinct client_id) as active_clients
from dm.dm_client_day
where is_active and {FILTER}
"""

TREND = f"""
select event_date, segment, settled_amount_mxn, txn_cnt, active_clients
from dm.dm_segment_day
where {FILTER}
order by event_date, segment
"""

BY_SEGMENT = f"""
with s as (
    select segment,
           sum(settled_amount_mxn) as turnover_mxn,
           sum(txn_cnt)            as txn_cnt,
           sum(settled_cnt)        as settled_cnt,
           sum(reversed_cnt)       as reversed_cnt
    from dm.dm_segment_day
    where {FILTER}
    group by segment
),
c as (
    select segment, count(distinct client_id) as active_clients
    from dm.dm_client_day
    where is_active and {FILTER}
    group by segment
)
select s.segment,
       s.turnover_mxn,
       s.txn_cnt,
       c.active_clients,
       round(s.turnover_mxn / nullif(s.settled_cnt, 0), 2)          as avg_check_mxn,
       round(100.0 * s.reversed_cnt / nullif(s.txn_cnt, 0), 2)      as reversed_pct,
       round(s.turnover_mxn / nullif(c.active_clients, 0), 2)       as turnover_per_client_mxn
from s
left join c using (segment)
order by s.turnover_mxn desc
"""
