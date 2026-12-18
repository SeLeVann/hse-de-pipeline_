{#
  Дни (event_date), которые нужно пересчитать в витрине после пакета var('batch_id').

  Пакет меняет ODS тремя способами, и все они видны по ODS после его обработки:
    * новые операции дня пакета и опоздавшие операции прошлых дней
      -> строки с first_batch_id = пакет;
    * смена статуса операций прошлых дней (authorized -> settled/reversed)
      -> строки с source_batch_id = пакет (версия из этого пакета);
    * изменения клиентов (сегмент) приходят с updated_at в день пакета и влияют
      на дни не раньше дня пакета -> день пакета пересчитывается всегда.
  День пересчитывается целиком из текущего состояния ODS, поэтому повтор пакета
  или пересчёт лишнего дня не искажает итог.
#}
{% macro dm_affected_dates() -%}
    select event_date
    from {{ ref('ods_transactions') }}
    where source_batch_id = '{{ var("batch_id") }}'::date
       or first_batch_id = '{{ var("batch_id") }}'::date
    union
    select '{{ var("batch_id") }}'::date
{%- endmacro %}
