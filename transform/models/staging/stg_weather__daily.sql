select
    weather_date,
    temperature_mean_c,
    temperature_max_c,
    temperature_min_c,
    precipitation_mm,
    snowfall_cm,
    _source,
    _loaded_at
from {{ source('raw', 'weather_daily') }}
