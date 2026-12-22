-- dbt 연결 확인용 빈 모델. 1단계에서 실제 staging 모델이 생기면 삭제한다.
select
    cast(null as timestamptz) as transacted_at,
    cast(null as bigint) as amount_krw,
    cast(null as varchar) as _source,
    cast(null as varchar) as _source_file_hash,
    cast(null as bigint) as _source_row_number,
    cast(null as timestamptz) as _loaded_at
where false
