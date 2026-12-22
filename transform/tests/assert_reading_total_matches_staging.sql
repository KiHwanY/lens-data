-- 집계하면서 다 읽은 책이 사라지거나 늘지 않았는지 확인한다.
-- 부모가 둘이면 Dagster가 어느 모델의 check인지 정하지 못하므로 적어 준다.
{{ config(meta={'dagster': {'ref': {'name': 'fct_reading_daily'}}}) }}

with mart as (
    select
        coalesce(sum(books_finished), 0) as books,
        coalesce(sum(pages_finished), 0) as pages
    from {{ ref('fct_reading_daily') }}
),

expected as (
    select count(*) as books, coalesce(sum(pages), 0) as pages
    from {{ ref('stg_reading__books') }}
    where finished_on is not null
)

select mart.books, expected.books as expected_books
from mart cross join expected
where mart.books <> expected.books or mart.pages <> expected.pages
