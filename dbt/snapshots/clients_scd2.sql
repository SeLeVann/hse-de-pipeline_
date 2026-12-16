{#
  SCD2 клиентов. Источник — последняя известная версия каждого клиента среди
  пакетов, загруженных не позже текущего batch_id. Новая версия появляется,
  только когда у клиента растёт updated_at (strategy=timestamp): повтор того же
  пакета не создаёт лишних версий. Границы истории задаёт updated_at источника
  (бизнес-время изменения), а не время загрузки. Удалений в источнике нет:
  закрытие клиента приходит как status = 'blocked'.
#}
{% snapshot clients_scd2 %}
{{ config(
    target_schema='ods',
    unique_key='client_id',
    strategy='timestamp',
    updated_at='updated_at'
) }}

select distinct on (client_id)
    trim(client_id)              as client_id,
    lower(segment)               as segment,
    city,
    lower(tariff)                as tariff,
    lower(status)                as status,
    updated_at::timestamp        as updated_at,
    batch_id                     as source_batch_id
from {{ source('stg', 'clients_raw') }}
where batch_id <= '{{ var("batch_id") }}'::date
  and {{ processed_batches() }}
order by client_id, updated_at::timestamp desc, loaded_at desc

{% endsnapshot %}
