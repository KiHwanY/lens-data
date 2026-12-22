with source as (

    select * from {{ source('raw', 'card_transactions') }}

),

keyed as (

    -- 중복 판별 키. 승인번호가 있으면 날짜와 승인번호, 없으면 거래 내용으로 판별한다.
    -- 취소 전후의 같은 거래가 짝지어지도록 purchase와 cancelled_purchase는 같은 종류로 본다.
    select
        *,
        cast(timezone('Asia/Seoul', transacted_at) as date) as transacted_date,
        record_type = 'refund' as is_refund,
        record_type = 'cancelled_purchase' as is_cancelled,
        coalesce(cancelled_amount_krw, 0) as cancelled_rank,
        case
            when approval_number is null then epoch_us(transacted_at)
        end as key_at,
        case when approval_number is null then merchant_name end as key_merchant,
        case when approval_number is null then card_label end as key_card,
        case
            when approval_number is null or record_type = 'refund' then amount_krw
        end as key_amount,
        -- 금액까지 비교해야 하는데 원화 금액이 없으면 외화 금액으로 구별한다.
        case
            when (approval_number is null or record_type = 'refund') and amount_krw is null
                then foreign_amount
        end as key_foreign,
        case
            when (approval_number is null or record_type = 'refund') and amount_krw is null
                then currency
        end as key_currency
    from source

),

numbered as (

    -- 한 파일 안의 똑같은 거래 2건은 순번이 달라 둘 다 남는다.
    -- 승인번호가 겹친 서로 다른 거래끼리 짝지어지지 않도록, 다시 받아도 변하지 않는 값을
    -- 먼저 비교한다. 취소 상태를 앞에 두면 한 건만 취소됐을 때 순번이 밀린다.
    select
        *,
        row_number() over (
            partition by
                _source_file_hash, _source, is_refund, transacted_date, approval_number,
                key_at, key_merchant, key_card, key_amount, key_foreign, key_currency
            order by
                transacted_at, merchant_name, card_label, amount_krw nulls last,
                is_cancelled desc, cancelled_rank desc, _source_row_number
        ) as occurrence,
        max(transacted_at) over (partition by _source_file_hash) as file_last_at
    from keyed

),

deduplicated as (

    -- 수집 순서와 무관한 기준만 쓴다. 취소된 상태가 항상 이긴다.
    select
        *,
        coalesce(
            min(amount_krw) over same_transaction <> max(amount_krw) over same_transaction,
            false
        ) as has_amount_conflict
    from numbered
    window same_transaction as (
        partition by
            _source, is_refund, transacted_date, approval_number,
            key_at, key_merchant, key_card, key_amount, key_foreign, key_currency, occurrence
    )
    qualify row_number() over (
        partition by
            _source, is_refund, transacted_date, approval_number,
            key_at, key_merchant, key_card, key_amount, key_foreign, key_currency, occurrence
        order by
            is_cancelled desc, cancelled_rank desc, (amount_krw is not null) desc,
            file_last_at desc, _source_file_hash, _source_row_number
    ) = 1

)

select
    md5(concat_ws(
        chr(31),
        _source,
        cast(is_refund as varchar),
        cast(transacted_date as varchar),
        coalesce(approval_number, chr(30)),
        coalesce(cast(key_at as varchar), chr(30)),
        coalesce(key_merchant, chr(30)),
        coalesce(key_card, chr(30)),
        coalesce(cast(key_amount as varchar), chr(30)),
        coalesce(cast(key_foreign as varchar), chr(30)),
        coalesce(key_currency, chr(30)),
        cast(occurrence as varchar)
    )) as transaction_id,
    transacted_at,
    transacted_date,
    has_time,
    {{ mask_numbers('merchant_name', 7) }} as merchant_name,
    record_type,
    amount_krw,
    cancelled_amount_krw,
    case record_type
        when 'purchase' then amount_krw - cancelled_rank
        when 'cancelled_purchase' then 0
        when 'refund' then -abs(amount_krw)
    end as spend_krw,
    has_amount_conflict,
    approval_number,
    installment_months,
    {{ mask_numbers('card_label', 4) }} as card_label,
    merchant_category,
    foreign_amount,
    currency,
    _source,
    _source_file,
    _source_file_hash,
    _source_row_number,
    _loaded_at
from deduplicated
