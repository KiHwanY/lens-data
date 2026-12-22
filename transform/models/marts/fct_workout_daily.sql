select
    workout_date,
    _source,
    activity,
    count(*) filter (where not is_duplicate) as session_count,
    cast(coalesce(sum(duration_seconds) filter (where not is_duplicate), 0) as bigint)
        as duration_seconds,
    cast(sum(distance_m) filter (where not is_duplicate) as bigint) as distance_m,
    count(*) filter (where is_duplicate) as duplicate_count,
    max(_loaded_at) as _loaded_at
from {{ ref('int_workout__sessions') }}
group by 1, 2, 3
