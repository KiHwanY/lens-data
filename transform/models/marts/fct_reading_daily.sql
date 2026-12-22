select
    finished_on as finished_date,
    count(*) as books_finished,
    cast(coalesce(sum(pages), 0) as bigint) as pages_finished,
    count(*) filter (where pages is null) as pages_unknown_count,
    _source,
    max(_loaded_at) as _loaded_at
from {{ ref('stg_reading__books') }}
where is_finished
group by finished_on, _source
