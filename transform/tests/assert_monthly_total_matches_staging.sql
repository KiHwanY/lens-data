-- mart로 집계하면서 금액이 사라지거나 늘어나지 않았는지 확인한다.
with mart as (
    select coalesce(sum(spend_krw), 0) as total from {{ ref('fct_card_spending_monthly') }}
),

staging as (
    select coalesce(sum(spend_krw), 0) as total from {{ ref('stg_card__transactions') }}
)

select mart.total as mart_total, staging.total as staging_total
from mart cross join staging
where mart.total <> staging.total
