-- 일별 지출을 달로 더하면 월별 지출과 같아야 한다. 주간 리포트가 일별 표를 쓴다.
-- 부모가 둘이면 Dagster가 어느 모델의 check인지 정하지 못하므로 적어 준다.
{{ config(meta={'dagster': {'ref': {'name': 'fct_card_spending_daily'}}}) }}

with daily as (
    select
        cast(date_trunc('month', transacted_date) as date) as spend_month,
        _source,
        sum(spend_krw) as spend_krw,
        sum(unconverted_count) as unconverted_count,
        sum(estimated_krw) as estimated_krw,
        sum(unestimated_count) as unestimated_count
    from {{ ref('fct_card_spending_daily') }}
    group by 1, 2
)

select
    coalesce(monthly.spend_month, daily.spend_month) as spend_month,
    coalesce(monthly._source, daily._source) as _source
from {{ ref('fct_card_spending_monthly') }} as monthly
full outer join daily
    on monthly.spend_month = daily.spend_month and monthly._source = daily._source
where
    monthly.spend_krw is distinct from daily.spend_krw
    or monthly.unconverted_count is distinct from daily.unconverted_count
    or monthly.estimated_krw is distinct from daily.estimated_krw
    or monthly.unestimated_count is distinct from daily.unestimated_count
