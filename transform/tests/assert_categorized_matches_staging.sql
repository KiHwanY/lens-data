-- 분류하면서 거래가 사라지거나 늘거나 금액이 달라지지 않았는지 확인한다.
select coalesce(staging.transaction_id, categorized.transaction_id) as transaction_id
from {{ ref('stg_card__transactions') }} as staging
full outer join {{ ref('int_card__transactions_categorized') }} as categorized
    on staging.transaction_id = categorized.transaction_id
where
    staging.transaction_id is null
    or categorized.transaction_id is null
    or staging.spend_krw is distinct from categorized.spend_krw
