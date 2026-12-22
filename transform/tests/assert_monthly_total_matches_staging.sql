-- mart로 집계하면서 금액이 사라지거나 늘어나지 않았는지 확인한다.
-- 부모가 둘이면 Dagster가 어느 모델의 check인지 정하지 못하므로 적어 준다.
{{ config(meta={'dagster': {'ref': {'name': 'fct_card_spending_monthly'}}}) }}

with mart as (
    select coalesce(sum(spend_krw), 0) as total from {{ ref('fct_card_spending_monthly') }}
),

staging as (
    select coalesce(sum(spend_krw), 0) as total from {{ ref('stg_card__transactions') }}
)

select mart.total as mart_total, staging.total as staging_total
from mart cross join staging
where mart.total <> staging.total
