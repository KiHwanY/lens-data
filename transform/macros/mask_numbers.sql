{#-
    숫자나 * 로 시작하고 끝나며 사이에 글자가 없는 min_length 자 이상의 구간을 **** 로 바꾼다.
    구분자를 나열하지 않아 점, 괄호, 특수 공백으로 나뉜 번호도 가려진다.
-#}
{% macro mask_numbers(column, min_length) -%}
    regexp_replace(
        {{ column }},
        '[\p{Nd}*][^\p{L}]{ {{- min_length - 2 -}} ,}[\p{Nd}*]',
        '****',
        'g'
    )
{%- endmacro %}
