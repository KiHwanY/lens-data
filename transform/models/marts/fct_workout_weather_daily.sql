with workouts as (

    select
        workout_date,
        count(*) as session_count,
        sum(duration_seconds) as duration_seconds,
        sum(distance_m) as distance_m
    from {{ ref('int_workout__sessions') }}
    where not is_duplicate
    group by workout_date

),

days as (

    -- 쉰 날도 있어야 비 오는 날과 비교할 수 있다. 마지막 운동일 뒤는 쉰 것인지 아직
    -- 내보내지 않은 것인지 알 수 없어 만들지 않는다.
    select cast(unnest(generate_series(min(workout_date), max(workout_date), interval 1 day)) as date)
        as workout_date
    from workouts

),

source as (

    select any_value(_source) as _source, max(_loaded_at) as _loaded_at
    from {{ ref('int_workout__sessions') }}

)

select
    days.workout_date,
    coalesce(workouts.session_count, 0) as session_count,
    cast(coalesce(workouts.duration_seconds, 0) as bigint) as duration_seconds,
    -- 쉰 날은 0, 운동했지만 거리를 모르면 NULL
    cast(case when workouts.workout_date is null then 0 else workouts.distance_m end as bigint)
        as distance_m,
    weather.temperature_mean_c,
    weather.precipitation_mm,
    weather.precipitation_mm >= 1.0 as is_wet,
    source._source,
    weather._source as _weather_source,
    greatest(source._loaded_at, weather._loaded_at) as _loaded_at
from days
cross join source
left join workouts on days.workout_date = workouts.workout_date
left join {{ ref('stg_weather__daily') }} as weather on days.workout_date = weather.weather_date
