-- 지출 금액이 비어도 되는 것은 원화 금액이 없는 외화 거래뿐이다.
select transaction_id
from {{ ref('stg_card__transactions') }}
where
    spend_krw is null
    and (amount_krw is not null or foreign_amount is null or currency is null)
