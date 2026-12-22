with combined as (

    select
        match_type,
        {{ match_key('pattern') }} as pattern_key,
        category,
        _source,
        _loaded_at
    from {{ source('raw', 'card_category_rules') }}

    union all

    select
        'industry' as match_type,
        {{ match_key('industry') }} as pattern_key,
        category,
        'seed' as _source,
        cast(null as timestamptz) as _loaded_at
    from {{ ref('card_industry_rules') }}

)

select
    match_type,
    pattern_key,
    category,
    case
        when match_type = 'exact' then 1
        when match_type = 'contains' then 2
        when _source = 'personal' then 3
        else 4
    end as priority,
    _source,
    _loaded_at
from combined
