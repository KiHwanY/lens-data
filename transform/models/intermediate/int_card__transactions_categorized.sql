with transactions as (

    select
        *,
        {{ match_key('merchant_name') }} as merchant_key,
        {{ match_key('merchant_category') }} as industry_key
    from {{ ref('stg_card__transactions') }}

),

rules as (

    select * from {{ ref('stg_card__category_rules') }}

),

matched as (

    -- 구체적인 규칙이 이긴다. contains끼리는 긴 규칙, 길이가 같으면 문자열 순서로 정한다.
    select
        transactions.transaction_id,
        rules.category,
        case rules.match_type
            when 'exact' then 'merchant_exact'
            when 'contains' then 'merchant_contains'
            else 'industry'
        end as category_basis
    from transactions
    inner join rules
        on case rules.match_type
            when 'exact' then transactions.merchant_key = rules.pattern_key
            when 'contains' then contains(transactions.merchant_key, rules.pattern_key)
            when 'industry' then transactions.industry_key = rules.pattern_key
        end
    qualify row_number() over (
        partition by transactions.transaction_id
        order by rules.priority, length(rules.pattern_key) desc, rules.pattern_key
    ) = 1

),

classified as (

    select
        transactions.*,
        coalesce(matched.category, '미분류') as own_category,
        coalesce(matched.category_basis, 'none') as own_basis
    from transactions
    left join matched on transactions.transaction_id = matched.transaction_id

),

refund_originals as (

    -- 별도 행으로 온 취소는 원거래의 카테고리에서 빠져야 한다.
    select
        refunds.transaction_id,
        purchases.own_category as category
    from classified as refunds
    inner join classified as purchases
        on
            refunds._source = purchases._source
            and refunds.approval_number = purchases.approval_number
            and refunds.transacted_date >= purchases.transacted_date
            and coalesce(abs(refunds.amount_krw) <= purchases.amount_krw, true)
    where
        refunds.record_type = 'refund'
        and purchases.record_type <> 'refund'
    qualify row_number() over (
        partition by refunds.transaction_id
        order by purchases.transacted_at desc, purchases.transaction_id
    ) = 1

)

select
    classified.transaction_id,
    classified.transacted_date,
    classified.merchant_name,
    classified.merchant_category,
    classified.spend_krw,
    coalesce(refund_originals.category, classified.own_category) as category,
    case
        when refund_originals.transaction_id is not null then 'original_purchase'
        else classified.own_basis
    end as category_basis,
    classified._source,
    classified._loaded_at
from classified
left join refund_originals on classified.transaction_id = refund_originals.transaction_id
