select
    cast(date_trunc('month', transacted_date) as date) as spend_month,
    _source,
    category,
    cast(coalesce(sum(spend_krw), 0) as bigint) as spend_krw,
    count(*) filter (where spend_krw is null) as unconverted_count,
    max(_loaded_at) as _loaded_at
from {{ ref('int_card__transactions_categorized') }}
group by 1, 2, 3
