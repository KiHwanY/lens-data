"""카드 파일 읽기와 변환 규칙. 임시 폴더의 가짜 파일만 쓴다."""

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from ingestion.card_files import CardFile, read_card_file
from ingestion.card_mapping import load_mapping
from ingestion.card_transform import transform
from ingestion.errors import IngestError

KST = ZoneInfo("Asia/Seoul")
LOADED_AT = datetime(2026, 3, 1, 9, 0, tzinfo=KST)

BASE = """
cancel_style = "{style}"
[columns]
merchant_name = "가맹점"
amount_krw = "금액"
foreign_amount = "현지금액"
currency = "통화"
installment_months = "할부"
{extra}
[transacted_at]
columns = ["날짜"]
format = "%Y-%m-%d"
has_time = false
"""
STATUS = '[status_values]\napproved = ["정상"]\ncancelled = ["취소"]\n'
HEADER = "날짜,가맹점,금액,현지금액,통화,할부"

Parse = Callable[..., pl.DataFrame]


@pytest.fixture
def parse(tmp_path: Path) -> Parse:
    def run(
        body: str, *, style: str = "signed", extra: str = "", tail: str = "", header: str = HEADER
    ) -> pl.DataFrame:
        mapping_path = tmp_path / "fake.toml"
        mapping_path.write_text(BASE.format(style=style, extra=extra) + tail, encoding="utf-8")
        path = tmp_path / "2026-01.csv"
        path.write_text(f"{header}\n{body}\n", encoding="utf-8")
        mapping = load_mapping(mapping_path)
        return transform(read_card_file(CardFile("fake", path), mapping), mapping, LOADED_AT)

    return run


@pytest.mark.parametrize(
    ("text", "expected"),
    [("1500", 1500), ('"1,500"', 1500), ("₩1500", 1500), ('"￦1,500원"', 1500), ("-1500", -1500)],
)
def test_amount_formats(parse: Parse, text: str, expected: int) -> None:
    assert parse(f"2026-01-05,가짜마트,{text},,,")["amount_krw"].to_list() == [expected]


@pytest.mark.parametrize(
    "text", ["15.5", '"1,50"', "(1500)", "△1500", "1500원정", "１５００", "9" * 16]
)
def test_bad_amounts_fail_without_showing_value(parse: Parse, text: str) -> None:
    with pytest.raises(IngestError) as caught:
        parse(f"2026-01-05,가짜마트,{text},,,")
    assert caught.value.messages == ["fake/2026-01.csv: 2행 금액 - 원 단위 정수가 아님"]


@pytest.mark.parametrize(
    "text", ["2026-1-5", "2026/01/05", "2026-02-30", "26-01-05", "2026-01-05 "]
)
def test_dates_must_match_format_exactly(parse: Parse, text: str) -> None:
    if text.endswith(" "):  # 앞뒤 공백은 허용한다.
        assert parse(f"{text},가짜마트,1,,,").height == 1
        return
    with pytest.raises(IngestError, match="2행 날짜 - 날짜 형식이 매핑과 다름"):
        parse(f"{text},가짜마트,1,,,")


def test_date_without_time_is_midnight_kst(parse: Parse) -> None:
    frame = parse("2026-01-05,가짜마트,1,,,")
    assert frame["transacted_at"].to_list() == [datetime(2026, 1, 5, tzinfo=KST)]
    assert frame["has_time"].to_list() == [False]


@pytest.mark.parametrize(
    ("text", "expected"), [("", None), ("일시불", 0), ("3", 3), ("03", 3), ("12개월", 12)]
)
def test_installments(parse: Parse, text: str, expected: int | None) -> None:
    frame = parse(f"2026-01-05,가짜마트,1,,,{text}")
    assert frame["installment_months"].to_list() == [expected]


def test_foreign_amount_without_won_is_kept_as_null(parse: Parse) -> None:
    frame = parse('2026-01-05,FAKE,,"1,234.567",USD,')
    assert frame["amount_krw"].to_list() == [None]
    assert frame["foreign_amount"].to_list() == [Decimal("1234.567")]
    assert frame["record_type"].to_list() == ["purchase"]
    assert parse("2026-01-05,FAKE,,-5.00,USD,")["record_type"].to_list() == ["refund"]


def test_zero_won_on_foreign_purchase_means_not_converted(parse: Parse) -> None:
    assert parse("2026-01-05,FAKE,0,80.00,USD,")["amount_krw"].to_list() == [None]
    assert parse("2026-01-05,FAKE,0,0.00,USD,")["amount_krw"].to_list() == [0]
    assert parse("2026-01-05,가짜마트,0,,,")["amount_krw"].to_list() == [0]
    with pytest.raises(IngestError, match="2행 통화 - 값이 비어 있음"):
        parse("2026-01-05,FAKE,0,80.00,,")


@pytest.mark.parametrize(
    ("row", "column"),
    [
        (",가짜마트,1,,,", "날짜"),
        ("2026-01-05,,1,,,", "가맹점"),
        ("2026-01-05,가짜마트,,,,", "금액"),
        ("2026-01-05,가짜마트,,5.00,,", "금액"),
        ("2026-01-05,가짜마트,1,1.2345,USD,", "현지금액"),
        ("2026-01-05,가짜마트,1,,,세달", "할부"),
    ],
)
def test_missing_or_bad_values_point_to_column(parse: Parse, row: str, column: str) -> None:
    with pytest.raises(IngestError) as caught:
        parse(row)
    assert len(caught.value.messages) == 1
    assert caught.value.messages[0].startswith(f"fake/2026-01.csv: 2행 {column} - ")


def test_preamble_notes_and_blank_lines_keep_real_line_numbers(parse: Parse) -> None:
    header = f"가짜 안내문\n\n{HEADER}"
    frame = parse(
        "2026-01-05,가짜마트,1,,,\n\n문의는 가짜센터\n2026-01-06,가짜마트,2,,,", header=header
    )
    assert frame["_source_row_number"].to_list() == [4, 7]


def test_wrong_cell_count_and_duplicate_header_fail(parse: Parse) -> None:
    with pytest.raises(IngestError, match="2행 - 칸 수가 헤더와 다름"):
        parse("2026-01-05,가짜마트,1,,,,")
    with pytest.raises(IngestError, match="두 개 이상 있음: 금액"):
        parse("2026-01-05,가짜마트,1,,,,2", header=f"{HEADER},금액")


@pytest.mark.parametrize("style", ["separate", "flag"])
def test_negative_purchase_is_rejected_when_style_does_not_use_sign(
    parse: Parse, style: str
) -> None:
    with pytest.raises(IngestError, match="2행 금액 - 이 취소 방식에서 나올 수 없는 음수 금액"):
        parse(
            "2026-01-05,가짜마트,-1,,,,정상",
            style=style,
            extra='status = "상태"',
            tail=STATUS,
            header=f"{HEADER},상태",
        )


@pytest.mark.parametrize(("won", "cancelled"), [("0", "0"), ("", "0"), ("0", ""), ("", "")])
def test_cancelled_foreign_purchase_without_won_is_accepted(
    parse: Parse, won: str, cancelled: str
) -> None:
    frame = parse(
        f"2026-01-05,FAKE,{won},10.00,USD,,취소,{cancelled}",
        style="flag",
        extra='status = "상태"\ncancelled_amount = "취소금액"',
        tail=STATUS,
        header=f"{HEADER},상태,취소금액",
    )
    assert frame["record_type"].to_list() == ["cancelled_purchase"]
    assert frame["amount_krw"].to_list() == [None]


@pytest.mark.parametrize(
    ("status", "cancelled", "ok"),
    [
        ("정상", "", True),
        ("정상", "0", True),
        ("정상", "5", False),
        ("부분", "5", True),
        ("부분", "", False),
        ("부분", "10", False),
        ("취소", "", True),
        ("취소", "10", True),
        ("취소", "5", False),
    ],
)
def test_cancelled_amount_must_agree_with_status(
    parse: Parse, status: str, cancelled: str, ok: bool
) -> None:
    def run() -> pl.DataFrame:
        return parse(
            f"2026-01-05,가짜마트,10,,,,{status},{cancelled}",
            style="flag",
            extra='status = "상태"\ncancelled_amount = "취소금액"',
            tail=STATUS + 'partial = ["부분"]\n',
            header=f"{HEADER},상태,취소금액",
        )

    if ok:
        expected = 5 if status == "부분" else None
        assert run()["cancelled_amount_krw"].to_list() == [expected]
    else:
        with pytest.raises(IngestError, match="2행 취소금액"):
            run()


def test_only_one_day_ahead_is_allowed(parse: Parse, monkeypatch: pytest.MonkeyPatch) -> None:
    # UTC로는 2월 28일이지만 KST로는 3월 1일이다.
    monkeypatch.setitem(globals(), "LOADED_AT", datetime(2026, 2, 28, 15, 0, tzinfo=UTC))
    assert parse("2026-03-02,가짜마트,1500,,,").height == 1
    with pytest.raises(IngestError) as caught:
        parse("2026-03-02,가짜마트,1500,,,\n2026-03-03,비밀가게,1500,,,")
    assert caught.value.messages == ["fake/2026-01.csv: 3행 날짜 - 미래 날짜"]
