-- 맞는 규칙이 없는 거래가 있으면 경고한다. 가맹점명은 로그에 남지 않도록 고르지 않는다.
-- 목록은 `uv run python -m ingestion unclassified` 로 본다.
{{ config(severity='warn') }}

select transaction_id
from {{ ref('int_card__transactions_categorized') }}
where category = '미분류'
