"""개인 분류 규칙 읽기와 적재. 지어낸 가맹점만 쓴다."""

import unicodedata
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pytest
from jinja2 import Environment

from ingestion import warehouse
from ingestion.category_rules import (
    CATEGORIES_SEED,
    load_rules,
    match_key,
    replace_rules,
)
from ingestion.errors import IngestError
from ingestion.raw_tables import CARD_CATEGORY_RULES

KST = ZoneInfo("Asia/Seoul")
HEADER = "match_type,pattern,category"
MACRO = warehouse.REPO_ROOT / "transform" / "macros" / "match_key.sql"


def write_rules(raw: Path, content: str | bytes, name: str = "card.csv") -> Path:
    path = raw / "category_rules" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content if isinstance(content, bytes) else content.encode())
    return raw


@pytest.mark.parametrize("make_folder", [True, False])
def test_missing_file_means_no_rules(tmp_path: Path, make_folder: bool) -> None:
    if make_folder:
        (tmp_path / "category_rules").mkdir()
        (tmp_path / "category_rules" / ".DS_Store").touch()
    assert load_rules(tmp_path) is None


def test_reads_rules_in_any_column_order_and_encoding(tmp_path: Path) -> None:
    text = (
        "category,match_type,pattern\n\n카페·간식,contains, 가짜커피 \n외식,exact,가짜식당 ****\n"
    )
    for encoding in ("utf-8", "utf-8-sig", "cp949"):
        file = load_rules(write_rules(tmp_path, text.encode(encoding)))
        assert file is not None
        assert [(r.line, r.match_type, r.pattern, r.category) for r in file.rules] == [
            (3, "contains", "가짜커피", "카페·간식"),
            (4, "exact", "가짜식당 ****", "외식"),
        ]


def test_header_only_file_is_allowed(tmp_path: Path) -> None:
    file = load_rules(write_rules(tmp_path, HEADER + "\n"))
    assert file is not None
    assert file.rules == ()


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("contains,가짜마트,비밀가게", "2행 category - 카테고리 목록에 없음"),
        ("contains,비밀가게,미분류", "2행 category - 카테고리 목록에 없음"),
        ("contains,비밀가게,기타\ncontains,비밀 가게,기타", "3행 pattern - 2행과 겹침"),
        ("exact,ＦＡＫＥ,기타\nexact,fake,쇼핑", "3행 pattern - 2행과 겹침"),
        ("비밀가게,가짜마트,기타", "2행 match_type - exact, contains, industry 중 하나"),
        ("contains,,기타", "2행 pattern - 비어 있음"),
        ("contains,비밀가게", "2행 - 칸 수가 헤더와 다름"),
        ("contains,****,기타", "2행 pattern - contains에는 글자나 숫자가 2자 이상"),
        ("contains,가,기타", "2행 pattern - contains에는 글자나 숫자가 2자 이상"),
        ("exact,비밀가게 02-7777777,기타", "2행 pattern - 가려지는 번호가 있어"),
        ('exact,"비밀가게,기타', "CSV 형식이 잘못됨"),
    ],
)
def test_bad_rules_are_located_without_values(tmp_path: Path, body: str, expected: str) -> None:
    with pytest.raises(IngestError) as caught:
        load_rules(write_rules(tmp_path, f"{HEADER}\n{body}\n"))
    text = str(caught.value)
    assert expected in text
    assert not [value for value in ("비밀", "7777777", "FAKE", "ＦＡＫＥ") if value in text]
    assert ("쓸 수 있는 카테고리: 외식" in text) == ("카테고리 목록에 없음" in text)


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b"", "빈 파일"),
        ("contains,비밀가게,기타\n", "첫 줄은 match_type,pattern,category"),
        (f"{HEADER},비밀가게\n", "첫 줄은 match_type,pattern,category"),
        (f"{HEADER}\n".encode("utf-16"), "글자를 읽을 수 없음"),
    ],
)
def test_unreadable_rule_files_fail(tmp_path: Path, content: str | bytes, expected: str) -> None:
    with pytest.raises(IngestError, match=expected) as caught:
        load_rules(write_rules(tmp_path, content))
    assert "비밀가게" not in str(caught.value)


def test_misnamed_file_is_not_ignored(tmp_path: Path) -> None:
    write_rules(tmp_path, HEADER, name="비밀가게.csv")
    with pytest.raises(IngestError, match="이름순 1번째 항목") as caught:
        load_rules(tmp_path)
    assert "비밀가게" not in str(caught.value)


def test_long_error_lists_are_cut(tmp_path: Path) -> None:
    body = "".join(f"contains,가짜{n:02},없음\n" for n in range(23))
    with pytest.raises(IngestError) as caught:
        load_rules(write_rules(tmp_path, f"{HEADER}\n{body}"))
    assert str(caught.value).count("목록에 없음") == 20
    assert "그 밖에 오류 3건" in str(caught.value)


def test_match_key_is_the_same_in_python_and_dbt() -> None:
    assert match_key("ＦＡＫＥ　Hotel\u00a0") == "fakehotel"
    module = Environment().from_string(MACRO.read_text(encoding="utf-8")).module
    sql = str(module.match_key("text"))  # type: ignore[attr-defined]
    # 글자마다, 그리고 분해된 한글과 여러 글자가 이어진 경우를 비교한다.
    texts = [
        f"가{chr(code)}b"
        for code in range(0x20, 0x10000)
        if unicodedata.category(chr(code)) not in ("Cs", "Cn", "Co")
    ]
    texts += [
        unicodedata.normalize("NFD", "가짜 커피"),
        "가짜\t식당\n****",
        "ΟΔΟΣ",
        "I\u0307STANBUL",
    ]
    con = duckdb.connect()
    con.execute("CREATE TABLE t (n INTEGER, text VARCHAR)")
    con.execute("INSERT INTO t SELECT unnest(?), unnest(?)", [list(range(len(texts))), texts])
    actual = [row[0] for row in con.execute(f"SELECT {sql} FROM t ORDER BY n").fetchall()]
    different = [
        hex(ord(text[1])) for text, key in zip(texts, actual, strict=True) if match_key(text) != key
    ]
    assert different == []


def test_replacing_rules_mirrors_the_file(tmp_path: Path) -> None:
    con = duckdb.connect()
    con.execute("CREATE SCHEMA raw")
    con.execute(CARD_CATEGORY_RULES)
    first, second = (datetime(2026, 1, day, tzinfo=KST) for day in (1, 2))
    everything = (
        "SELECT pattern, _loaded_at = TIMESTAMPTZ '2026-01-01 00:00:00+09' "
        "FROM raw.card_category_rules ORDER BY _source_row_number"
    )

    rules = load_rules(write_rules(tmp_path, f"{HEADER}\nexact,가짜마트,기타\n"))
    replace_rules(con, rules, first)
    replace_rules(con, rules, second)
    assert con.execute(everything).fetchall() == [("가짜마트", True)]

    changed = load_rules(write_rules(tmp_path, f"{HEADER}\nexact,가짜서점,기타\n"))
    replace_rules(con, changed, second)
    assert con.execute(everything).fetchall() == [("가짜서점", False)]

    replace_rules(con, None, second)
    assert con.execute(everything).fetchall() == []


def test_category_list_is_readable() -> None:
    assert CATEGORIES_SEED.is_file()
    assert "미분류" not in CATEGORIES_SEED.read_text(encoding="utf-8")
