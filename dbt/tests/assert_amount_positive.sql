-- Сумма операции должна быть строго больше нуля.
select txn_id, amount_mxn
from {{ ref('ods_transactions') }}
where amount_mxn <= 0
