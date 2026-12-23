-- 날씨를 붙이면서 운동이 사라지거나 늘지 않았는지 확인한다.
-- 부모가 둘이면 Dagster가 어느 모델의 check인지 정하지 못하므로 적어 준다.
{{ config(meta={'dagster': {'ref': {'name': 'fct_workout_weather_daily'}}}) }}

with mart as (
    select
        coalesce(sum(session_count), 0) as sessions,
        coalesce(sum(duration_seconds), 0) as seconds,
        coalesce(sum(distance_m), 0) as meters
    from {{ ref('fct_workout_weather_daily') }}
),

expected as (
    select
        coalesce(sum(session_count), 0) as sessions,
        coalesce(sum(duration_seconds), 0) as seconds,
        coalesce(sum(distance_m), 0) as meters
    from {{ ref('fct_workout_daily') }}
)

select mart.sessions, expected.sessions as expected_sessions
from mart cross join expected
where
    mart.sessions <> expected.sessions
    or mart.seconds <> expected.seconds
    or mart.meters <> expected.meters
