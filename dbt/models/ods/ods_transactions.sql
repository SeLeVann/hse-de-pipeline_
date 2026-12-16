{#
  ODS операций: одна строка на txn_id в последнем известном состоянии.

  Инкремент: при обычном запуске берём из STG только строки текущего пакета
  (var batch_id), схлопываем дубли и несколько версий внутри пакета (последняя
  по updated_at), затем оставляем только те строки, которые новее уже лежащих
  в ODS. Применение — delete+insert по ключу txn_id: изменённые операции
  заменяются, новые добавляются, остальные не трогаются.

  * повтор того же пакета даёт тот же результат (те же updated_at не новее);
  * опоздавшие операции (впервые пришли в пакете позже дня события) добавляются,
    флаг is_late_arrival; first_batch_id сохраняется при последующих обновлениях;
  * удалений в источнике нет: отмена приходит как status = 'reversed'.

  --full-refresh пересобирает таблицу из всех успешно обработанных пакетов STG
  по тем же правилам (см. макрос processed_batches) — результат совпадает с инкрементом.
#}
{{ config(
    materialized='incremental',
    unique_key='txn_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail',
    indexes=[{'columns': ['client_id']}, {'columns': ['event_date']}]
) }}

with src as (
    select *
    from {{ source('stg', 'transactions_raw') }}
    {% if is_incremental() %}
    where batch_id = '{{ var("batch_id") }}'::date
    {% else %}
    where batch_id <= '{{ var("batch_id") }}'::date
      and {{ processed_batches() }}
    {% endif %}
),

typed as (
    select
        trim(txn_id)                  as txn_id,
        trim(client_id)               as client_id,
        amount::numeric(14, 2)        as amount_mxn,
        upper(currency)               as currency,
        mcc::int                      as mcc,
        lower(status)                 as status,
        event_ts::timestamp           as event_ts,
        updated_at::timestamp         as updated_at,
        batch_id                      as source_batch_id,
        loaded_at
    from src
),

latest_in_batch as (
    select distinct on (txn_id)
        *,
        -- в каком пакете операция появилась впервые (для --full-refresh по всем пакетам)
        min(source_batch_id) over (partition by txn_id) as first_batch_id
    from typed
    order by txn_id, updated_at desc, source_batch_id desc, loaded_at desc
)

{% if is_incremental() %}
, newer_than_ods as (
    select n.txn_id, n.client_id, n.amount_mxn, n.currency, n.mcc, n.status,
           n.event_ts, n.updated_at, n.source_batch_id, n.loaded_at,
           -- для уже известной операции сохраняем пакет первого появления
           coalesce(o.first_batch_id, n.first_batch_id) as first_batch_id
    from latest_in_batch n
    left join {{ this }} o on o.txn_id = n.txn_id
    where o.txn_id is null or n.updated_at > o.updated_at
       or (n.updated_at = o.updated_at and n.source_batch_id = o.source_batch_id)
)
{% endif %}

select
    txn_id,
    client_id,
    amount_mxn,
    currency,
    mcc,
    status,
    event_ts,
    event_ts::date                          as event_date,
    updated_at,
    source_batch_id,
    first_batch_id,
    (event_ts::date < first_batch_id)       as is_late_arrival,
    now()                                   as ods_loaded_at
from {% if is_incremental() %}newer_than_ods{% else %}latest_in_batch{% endif %}
