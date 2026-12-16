-- SCD2: у каждого клиента не более одной актуальной версии.
select client_id, count(*) as current_versions
from {{ ref('clients_scd2') }}
where dbt_valid_to is null
group by client_id
having count(*) > 1
