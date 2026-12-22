with sessions as (

    select * from {{ ref('stg_workout__sessions') }}

),

duplicates as (

    -- 다른 기기나 앱이 같은 운동을 기록했으면 더 나은 기록 하나만 센다.
    -- 짧은 쪽의 절반 이상이 겹쳐야 같은 운동으로 본다.
    select distinct worse.session_id
    from sessions as worse
    inner join sessions as better
        on
            worse.recorder_key <> better.recorder_key
            and worse.activity = better.activity
            and worse.started_at < better.ended_at
            and better.started_at < worse.ended_at
    where
        2 * (
            least(epoch_us(worse.ended_at), epoch_us(better.ended_at))
            - greatest(epoch_us(worse.started_at), epoch_us(better.started_at))
        ) >= least(
            epoch_us(worse.ended_at) - epoch_us(worse.started_at),
            epoch_us(better.ended_at) - epoch_us(better.started_at)
        )
        -- 거리가 있는 것, 운동 시간이 긴 것, 먼저 시작한 것 순으로 낫다.
        and (
            better.distance_m is null,
            -better.duration_seconds,
            epoch_us(better.started_at),
            better.session_id
        ) < (
            worse.distance_m is null,
            -worse.duration_seconds,
            epoch_us(worse.started_at),
            worse.session_id
        )

)

select
    sessions.session_id,
    sessions.workout_date,
    sessions.activity,
    sessions.duration_seconds,
    sessions.distance_m,
    duplicates.session_id is not null as is_duplicate,
    sessions._source,
    sessions._loaded_at
from sessions
left join duplicates on sessions.session_id = duplicates.session_id
