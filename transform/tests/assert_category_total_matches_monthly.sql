-- 카테고리별 지출을 더하면 월별 지출과 같아야 한다.
with by_category as (
    select
        spend_month,
        _source,
        sum(spend_krw) as spend_krw,
        sum(unconverted_count) as unconverted_count
    from {{ ref('fct_card_spending_by_category_monthly') }}
    group by 1, 2
)

select
    coalesce(monthly.spend_month, by_category.spend_month) as spend_month,
    coalesce(monthly._source, by_category._source) as _source
from {{ ref('fct_card_spending_monthly') }} as monthly
full outer join by_category
    on monthly.spend_month = by_category.spend_month and monthly._source = by_category._source
where
    monthly.spend_krw is distinct from by_category.spend_krw
    or monthly.unconverted_count is distinct from by_category.unconverted_count
