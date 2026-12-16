{#
  Условие отбора пакетов STG: текущий пакет запуска или пакеты, которые уже
  полностью прошли пайплайн (есть запись layer='ods' в meta.load_log).
  Так пакет, упавший на проверках качества, остаётся в STG для разбора, но не
  попадает в ODS/SCD2 ни при инкременте, ни при --full-refresh.
#}
{% macro processed_batches(column='batch_id') -%}
    (
        {{ column }} = '{{ var("batch_id") }}'::date
        or {{ column }} in (
            select batch_id from {{ source('meta', 'load_log') }} where layer = 'ods'
        )
    )
{%- endmacro %}
