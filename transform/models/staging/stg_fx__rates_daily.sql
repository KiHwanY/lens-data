with rates as (

    select * from {{ source('raw', 'fx_rates_daily') }}

),

won as (

    select rate_date, units_per_eur as krw_per_eur, _source, _loaded_at
    from rates
    where currency = 'KRW'

)

-- 원본은 모두 1유로당 값이라 원화로 교차 계산한다.
select
    rates.rate_date,
    rates.currency,
    cast(won.krw_per_eur as double) / cast(rates.units_per_eur as double) as krw_per_unit,
    rates._source,
    rates._loaded_at
from rates
inner join won on rates.rate_date = won.rate_date

union all

select
    rate_date,
    'EUR' as currency,
    cast(krw_per_eur as double) as krw_per_unit,
    _source,
    _loaded_at
from won
