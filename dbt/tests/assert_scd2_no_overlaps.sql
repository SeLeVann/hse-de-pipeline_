-- SCD2: интервалы действия версий одного клиента не пересекаются.
select a.client_id, a.dbt_valid_from, b.dbt_valid_from as overlapping_from
from {{ ref('clients_scd2') }} a
join {{ ref('clients_scd2') }} b
  on a.client_id = b.client_id
 and a.dbt_scd_id <> b.dbt_scd_id
 and a.dbt_valid_from < coalesce(b.dbt_valid_to, 'infinity'::timestamp)
 and b.dbt_valid_from < coalesce(a.dbt_valid_to, 'infinity'::timestamp)
