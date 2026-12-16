{{ config(materialized='view') }}
-- Актуальная версия каждого клиента из SCD2-истории (dbt_valid_to is null).
select
    client_id,
    segment,
    city,
    tariff,
    status,
    updated_at,
    dbt_valid_from as valid_from
from {{ ref('clients_scd2') }}
where dbt_valid_to is null
