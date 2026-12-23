-- 원화 금액이 있는 거래를 추정하면 실제와 추정이 섞인다.
select transaction_id
from {{ ref('int_card__transactions_converted') }}
where spend_krw is not null and (estimated_krw is not null or estimate_rate_date is not null)
