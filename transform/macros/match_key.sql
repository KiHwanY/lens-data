{#-
    분류 규칙과 비교할 때 쓰는 문자열. NFC, 전각 ASCII → 반각, 소문자, 공백 제거.
    ingestion/category_rules.py 의 match_key 와 결과가 같아야 한다 (pytest로 확인).
-#}
{% macro match_key(column) -%}
    regexp_replace(
        lower(translate(
            nfc_normalize({{ column }}),
            '！＂＃＄％＆＇（）＊＋，－．／０１２３４５６７８９：；＜＝＞？＠ＡＢＣＤＥＦＧＨＩＪＫＬＭＮＯＰＱＲＳＴＵＶＷＸＹＺ［＼］＾＿｀ａｂｃｄｅｆｇｈｉｊｋｌｍｎｏｐｑｒｓｔｕｖｗｘｙｚ｛｜｝～',
            '!"#$%&''()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\]^_`abcdefghijklmnopqrstuvwxyz{|}~'
        )),
        '[\s\p{Z}]+',
        '',
        'g'
    )
{%- endmacro %}
