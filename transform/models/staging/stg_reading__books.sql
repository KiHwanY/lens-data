select
    md5(concat_ws('|', _source, {{ match_key('title') }}, coalesce(cast(started_on as varchar), '')))
        as book_id,
    title,
    started_on,
    finished_on,
    finished_on is not null as is_finished,
    pages,
    _source,
    _loaded_at
from {{ source('raw', 'reading_books') }}
