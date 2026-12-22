-- 집계하면서 운동이 사라지거나 중복 기록이 더해지지 않았는지 확인한다.
-- 부모가 둘이면 Dagster가 어느 모델의 check인지 정하지 못하므로 적어 준다.
{{ config(meta={'dagster': {'ref': {'name': 'fct_workout_daily'}}}) }}

with mart as (
    select
        coalesce(sum(session_count), 0) as sessions,
        coalesce(sum(duration_seconds), 0) as seconds,
        coalesce(sum(distance_m), 0) as meters,
        coalesce(sum(duplicate_count), 0) as duplicates
    from {{ ref('fct_workout_daily') }}
),

expected as (
    select
        count(*) filter (where not is_duplicate) as sessions,
        coalesce(sum(duration_seconds) filter (where not is_duplicate), 0) as seconds,
        coalesce(sum(distance_m) filter (where not is_duplicate), 0) as meters,
        count(*) filter (where is_duplicate) as duplicates
    from {{ ref('int_workout__sessions') }}
)

select mart.sessions, expected.sessions as expected_sessions
from mart cross join expected
where
    mart.sessions <> expected.sessions
    or mart.seconds <> expected.seconds
    or mart.meters <> expected.meters
    or mart.duplicates <> expected.duplicates
