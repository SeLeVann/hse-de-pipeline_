-- depends_on: {{ ref('ods_transactions') }}
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='event_date',
        on_schema_change='fail',
    )
}}
{#
  Витрина для дашборда: день × сегмент клиента.

  * Гранулярность и ключ: (event_date, segment).
  * Аддитивные показатели (количества и суммы) можно суммировать по дням и
    сегментам. active_clients суммируется по сегментам одного дня (клиент в день
    относится ровно к одному сегменту), но НЕ по дням — уникальных клиентов за
    период считать по dm_client_day.
  * avg_check_mxn и reversed_share — справочные значения строки; за период
    и группу их надо пересчитывать как отношение сумм, а не усреднять.
  * Обновление: те же дни, что в dm_client_day (delete+insert по event_date).
#}

select
    event_date,
    segment,
    sum(txn_cnt)                                      as txn_cnt,
    sum(settled_cnt)                                  as settled_cnt,
    sum(settled_amount_mxn)                           as settled_amount_mxn,
    sum(authorized_cnt)                               as authorized_cnt,
    sum(authorized_amount_mxn)                        as authorized_amount_mxn,
    sum(reversed_cnt)                                 as reversed_cnt,
    sum(reversed_amount_mxn)                          as reversed_amount_mxn,
    count(*) filter (where is_active)                 as active_clients,
    round(sum(settled_amount_mxn) / nullif(sum(settled_cnt), 0), 2)       as avg_check_mxn,
    round(sum(reversed_cnt)::numeric / nullif(sum(txn_cnt), 0), 4)        as reversed_share,
    now()                                             as dm_loaded_at
from {{ ref('dm_client_day') }}
{% if is_incremental() %}
where event_date in ({{ dm_affected_dates() }})
{% endif %}
group by event_date, segment
