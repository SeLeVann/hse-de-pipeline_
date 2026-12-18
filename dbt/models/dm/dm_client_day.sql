{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='event_date',
        on_schema_change='fail',
        indexes=[
            {'columns': ['event_date', 'segment']},
            {'columns': ['client_id']},
        ],
    )
}}
{#
  Детальный слой витрины: клиент × день операции.

  * Гранулярность: одна строка на (event_date, client_id), если в этот день у
    клиента была хотя бы одна операция в любом статусе.
  * Статус операции — последний известный (как в ODS). Поэтому показатели
    прошлого дня меняются, когда приходят смены статуса, и день пересчитывается.
  * Сегмент/город/тариф — версия клиента из SCD2, действовавшая на конец дня
    операции (point-in-time). Если клиент заведён позже дня операции (опоздавшая
    операция нового клиента), берётся его первая версия.
  * Обновление: инкремент по дням. Обычный запуск удаляет и пересчитывает только
    дни из dm_affected_dates(); --full-refresh пересобирает все дни.
#}

with txn as (
    select client_id, event_date, status, amount_mxn
    from {{ ref('ods_transactions') }}
    {% if is_incremental() %}
    where event_date in ({{ dm_affected_dates() }})
    {% endif %}
),

client_day as (
    select
        event_date,
        client_id,
        count(*)                                                         as txn_cnt,
        count(*) filter (where status = 'settled')                       as settled_cnt,
        coalesce(sum(amount_mxn) filter (where status = 'settled'), 0)   as settled_amount_mxn,
        count(*) filter (where status = 'authorized')                    as authorized_cnt,
        coalesce(sum(amount_mxn) filter (where status = 'authorized'), 0) as authorized_amount_mxn,
        count(*) filter (where status = 'reversed')                      as reversed_cnt,
        coalesce(sum(amount_mxn) filter (where status = 'reversed'), 0)  as reversed_amount_mxn
    from txn
    group by event_date, client_id
)

select
    d.event_date,
    d.client_id,
    v.segment,
    v.city,
    v.tariff,
    d.txn_cnt,
    d.settled_cnt,
    d.settled_amount_mxn,
    d.authorized_cnt,
    d.authorized_amount_mxn,
    d.reversed_cnt,
    d.reversed_amount_mxn,
    -- активный клиент: хотя бы одна неотменённая операция за день
    (d.txn_cnt > d.reversed_cnt)  as is_active,
    now()                         as dm_loaded_at
from client_day d
left join lateral (
    select s.segment, s.city, s.tariff
    from {{ ref('clients_scd2') }} s
    where s.client_id = d.client_id
    order by
        (s.dbt_valid_from < d.event_date + 1) desc,                              -- сначала версии, начавшиеся к концу дня
        case when s.dbt_valid_from < d.event_date + 1 then s.dbt_valid_from end desc, -- из них последняя
        s.dbt_valid_from                                                          -- иначе первая версия клиента
    limit 1
) v on true
