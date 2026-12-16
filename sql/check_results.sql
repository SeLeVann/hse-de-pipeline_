-- name: 1. Размеры слоёв и уникальность ключа ODS
select 'stg.transactions_raw' as object, count(*) as rows, null::bigint as distinct_key from stg.transactions_raw
union all select 'stg.clients_raw', count(*), null from stg.clients_raw
union all select 'ods.ods_transactions', count(*), count(distinct txn_id) from ods.ods_transactions
union all select 'ods.clients_scd2', count(*), count(distinct dbt_scd_id) from ods.clients_scd2
union all select 'ods.ods_clients_current', count(*), count(distinct client_id) from ods.ods_clients_current;

-- name: 2. STG накапливает пакеты, ODS — только успешно обработанные
select s.batch_id,
       count(*)                                                    as stg_rows,
       (select count(*) from ods.ods_transactions o where o.source_batch_id = s.batch_id) as ods_rows_from_batch,
       exists (select 1 from meta.load_log l where l.batch_id = s.batch_id and l.layer = 'ods') as processed
from stg.transactions_raw s
group by s.batch_id
order by s.batch_id;

-- name: 3. Инкремент: операция из пакета 1 обновлена статусом из следующего пакета
select o.txn_id, s.batch_id as stg_batch, s.status as stg_status, s.updated_at as stg_updated_at,
       o.status as ods_status, o.updated_at as ods_updated_at, o.source_batch_id
from ods.ods_transactions o
join stg.transactions_raw s on s.txn_id = o.txn_id
where o.txn_id in (
    select txn_id from ods.ods_transactions
    where source_batch_id > '2026-12-01' and status = 'reversed'
      and txn_id in (select txn_id from stg.transactions_raw where batch_id = '2026-12-01')
    order by txn_id limit 2)
order by o.txn_id, s.batch_id;

-- name: 4. Опоздавшие записи: операция впервые пришла позже дня события
select first_batch_id, count(*) filter (where is_late_arrival) as late_arrivals, count(*) as txns
from ods.ods_transactions group by 1 order by 1;

-- name: 5. Точные дубли в STG схлопнуты в ODS
select batch_id, count(*) as stg_rows, count(distinct (txn_id, status, updated_at)) as distinct_versions
from stg.transactions_raw where batch_id <= '2026-12-03' group by 1 order by 1;

-- name: 6. SCD2: история клиента с изменениями
select client_id, segment, city, tariff, status, updated_at, dbt_valid_from, dbt_valid_to,
       (dbt_valid_to is null) as is_current
from ods.clients_scd2
where client_id in (select client_id from ods.clients_scd2 group by 1 having count(*) > 1 order by 1 limit 2)
order by client_id, dbt_valid_from;

-- name: 7. SCD2: распределение числа версий на клиента
select versions, count(*) as clients
from (select client_id, count(*) as versions from ods.clients_scd2 group by 1) v
group by 1 order by 1;

-- name: 8. Проверки качества: последний результат по каждому пакету
select distinct on (batch_id, check_name) batch_id, check_name, severity, violations
from meta.dq_results
where violations > 0
order by batch_id, check_name, checked_at desc;

-- name: 9. Журнал загрузок (хранение прогресса), последние записи ODS по пакетам
select distinct on (batch_id, table_name) batch_id, table_name, row_count, run_id
from meta.load_log where layer = 'ods' and table_name in ('ods.ods_transactions', 'ods.clients_scd2')
order by batch_id, table_name, loaded_at desc;
