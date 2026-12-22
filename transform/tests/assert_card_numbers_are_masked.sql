-- 가려지지 않은 번호가 staging에 남아 있으면 실패한다. 값은 고르지 않고 위치만 돌려준다.
-- 마스킹과 같은 규칙을 되풀이하지 않도록, 글자가 아닌 것을 모두 없애고 이어진 숫자를 센다.
select _source_file_hash, _source_row_number
from {{ ref('stg_card__transactions') }}
where
    regexp_matches(regexp_replace(card_label, '[^\p{L}\p{Nd}*]', '', 'g'), '\p{Nd}{4,}')
    or regexp_matches(regexp_replace(merchant_name, '[^\p{L}\p{Nd}*]', '', 'g'), '\p{Nd}{7,}')
