"""미분류 거래의 가맹점 목록. 사용자가 자기 데이터를 보려고 직접 실행하는 명령에서만 쓴다."""

from dataclasses import dataclass
from datetime import date

import duckdb

from ingestion import warehouse
from ingestion.errors import IngestError

_QUERY = """
SELECT
    merchant_name,
    merchant_category,
    count(*),
    coalesce(sum(spend_krw), 0)::BIGINT AS spend_krw,
    count(*) FILTER (WHERE spend_krw IS NULL),
    max(transacted_date)
FROM intermediate.int_card__transactions_categorized
WHERE category = '미분류'
GROUP BY merchant_name, merchant_category
ORDER BY abs(sum(spend_krw)) DESC NULLS LAST, count(*) DESC, merchant_name, merchant_category
"""


@dataclass(frozen=True)
class UnclassifiedMerchant:
    merchant_name: str
    industry: str | None
    count: int
    spend_krw: int
    unconverted: int
    last_date: date


def find_unclassified() -> list[UnclassifiedMerchant]:
    try:
        if not warehouse.warehouse_path().is_file():
            raise IngestError("DB가 없음. 수집과 dbt build를 먼저 실행해야 함")
        con = warehouse.connect(read_only=True)
    except ValueError as error:
        raise IngestError(str(error)) from None
    except (duckdb.Error, OSError):
        raise IngestError("DB를 열 수 없음. 다른 프로그램이 사용 중일 수 있음") from None
    try:
        return [UnclassifiedMerchant(*row) for row in con.execute(_QUERY).fetchall()]
    except (duckdb.CatalogException, duckdb.BinderException):
        raise IngestError("분류 결과가 없음. dbt build를 먼저 실행해야 함") from None
    except duckdb.Error as error:
        raise IngestError(f"DB 조회 실패 ({type(error).__name__})") from None
    finally:
        con.close()
