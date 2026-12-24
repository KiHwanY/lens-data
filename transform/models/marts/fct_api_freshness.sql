select
    _source,
    max(weather_date) as last_date,
    max(_loaded_at) as _loaded_at
from {{ ref('stg_weather__daily') }}
group by _source

union all

select
    _source,
    max(rate_date) as last_date,
    max(_loaded_at) as _loaded_at
from {{ ref('stg_fx__rates_daily') }}
group by _source
