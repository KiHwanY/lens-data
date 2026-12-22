"""카드사 매핑 검사."""

from pathlib import Path

import pytest

from ingestion.card_mapping import load_mapping
from ingestion.errors import IngestError

MAPPINGS = Path(__file__).parent / "fixtures" / "card_mappings"

VALID = """
cancel_style = "flag"
[columns]
merchant_name = "가맹점"
amount_krw = "금액"
status = "상태"
[transacted_at]
columns = ["일시"]
format = "%Y-%m-%d %H:%M"
has_time = true
[status_values]
approved = ["정상"]
cancelled = ["취소"]
"""


def test_fixture_mappings_are_valid() -> None:
    styles = {path.stem: load_mapping(path).cancel_style for path in MAPPINGS.glob("*.toml")}
    assert styles == {"fake_a": "separate", "fake_b": "flag", "fake_c": "signed"}


def test_file_columns_are_unique_and_include_skip_rule_columns() -> None:
    mapping = load_mapping(MAPPINGS / "fake_a.toml")
    assert mapping.file_columns[:2] == ("이용일자", "이용시각")
    assert len(mapping.file_columns) == len(set(mapping.file_columns)) == 11


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        ('"flag"', '"guess"', "cancel_style"),
        ('merchant_name = "가맹점"', "", "columns.merchant_name"),
        ('amount_krw = "금액"', 'amount_krw = "금액"\ncard_number = "카드번호"', "모르는 키"),
        ('amount_krw = "금액"', 'amount_krw = "금액"\ncurrency = "통화"', "함께"),
        ('status = "상태"', "", "columns.status"),
        ('"flag"', '"signed"', "status"),
        ('"flag"', '"separate"\nextra = 1', "모르는 키"),
        ('approved = ["정상"]', 'approved = ["정상"]\npartial = ["부분"]', "cancelled_amount"),
        ('approved = ["정상"]', 'approved = ["취소"]', "두 번"),
        ('approved = ["정상"]', "", "status_values.approved"),
        ("has_time = true", "has_time = false", "has_time"),
        ("%Y-%m-%d %H:%M", "%m-%d %H:%M", "연, 월, 일"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M%z", "시간대"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %H", "읽을 수 없음"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M %Q", "읽을 수 없음"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M%", "읽을 수 없음"),
        ("%Y-%m-%d %H:%M", "%Y-%m-%d %I:%M", "읽을 수 없음"),
        ('["일시"]', '["a", "b", "c"]', "1개 또는 2개"),
        ("[columns]", "[columns", "TOML"),
    ],
)
def test_invalid_mapping_is_rejected(tmp_path: Path, old: str, new: str, reason: str) -> None:
    assert old in VALID
    path = tmp_path / "bad.toml"
    path.write_text(VALID.replace(old, new, 1), encoding="utf-8")
    with pytest.raises(IngestError, match=reason):
        load_mapping(path)


def test_cancelled_amount_needs_flag_style(tmp_path: Path) -> None:
    path = tmp_path / "bad.toml"
    text = VALID.replace('"flag"', '"separate"').replace(
        'status = "상태"', 'status = "상태"\ncancelled_amount = "취소금액"'
    )
    path.write_text(text, encoding="utf-8")
    with pytest.raises(IngestError, match="flag 방식"):
        load_mapping(path)
