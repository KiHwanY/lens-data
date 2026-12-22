-- 같은 거래의 금액이 파일마다 다르면 경고한다. 어느 금액이 맞는지는 자동으로 알 수 없다.
{{ config(severity='warn') }}

select _source_file_hash, _source_row_number
from {{ ref('stg_card__transactions') }}
where has_amount_conflict
