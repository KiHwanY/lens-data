select
    md5(
        concat_ws(
            '|', _source, recorder_key, epoch_us(started_at), epoch_us(ended_at), activity_type
        )
    ) as session_id,
    started_at,
    ended_at,
    cast(timezone('Asia/Seoul', started_at) as date) as workout_date,
    activity_type,
    case
        when activity_type = 'Running' then '달리기'
        when activity_type = 'Walking' then '걷기'
        when activity_type in ('Cycling', 'HandCycling') then '자전거'
        when activity_type = 'Swimming' then '수영'
        when activity_type = 'Hiking' then '등산'
        when
            activity_type in (
                'FunctionalStrengthTraining', 'TraditionalStrengthTraining', 'CoreTraining'
            )
            then '근력'
        else '기타'
    end as activity,
    duration_seconds,
    distance_m,
    recorder_key,
    _source,
    _loaded_at
from {{ source('raw', 'workout_sessions') }}
