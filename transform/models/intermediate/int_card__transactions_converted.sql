with transactions as (

    select
        categorized.transaction_id,
        categorized.transacted_date,
        categorized.category,
        categorized.spend_krw,
        staging.record_type,
        staging.foreign_amount,
        upper(trim(staging.currency)) as currency,
        categorized._source,
        categorized._loaded_at
    from {{ ref('int_card__transactions_categorized') }} as categorized
    inner join {{ ref('stg_card__transactions') }} as staging
        on categorized.transaction_id = staging.transaction_id

),

with_rate as (

    -- 거래일이거나 그 앞의 가장 가까운 환율. 주말과 휴일은 이전 영업일 값이 된다.
    select
        transactions.*,
        rates.rate_date,
        rates.krw_per_unit,
        transactions.spend_krw is null
        and rates.rate_date >= transactions.transacted_date - 7 as is_estimated
    from transactions
    asof left join {{ ref('stg_fx__rates_daily') }} as rates
        on
            transactions.currency = rates.currency
            and transactions.transacted_date >= rates.rate_date

)

select
    transaction_id,
    transacted_date,
    category,
    spend_krw,
    case
        when is_estimated and record_type = 'refund'
            then cast(round(-abs(foreign_amount) * krw_per_unit) as bigint)
        when is_estimated then cast(round(foreign_amount * krw_per_unit) as bigint)
    end as estimated_krw,
    case when is_estimated then rate_date end as estimate_rate_date,
    _source,
    _loaded_at
from with_rate
