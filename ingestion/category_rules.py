"""개인 분류 규칙. 가맹점명이 들어 있으므로 git에서 제외된 원본 폴더에서만 읽는다.

규칙의 내용은 출력하지 않고 위치와 이유만 알린다.
"""

import hashlib
import unicodedata
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb
import polars as pl

from ingestion import warehouse
from ingestion.card_files import decode_text, read_records, visible_entries
from ingestion.errors import IngestError

RULES_FOLDER = "category_rules"
RULES_FILE = "card.csv"
CATEGORIES_SEED = warehouse.REPO_ROOT / "transform" / "seeds" / "card_categories.csv"
COLUMNS = ("match_type", "pattern", "category")
MATCH_TYPES = ("exact", "contains", "industry")
MAX_ERRORS = 20

_LABEL = f"{RULES_FOLDER}/{RULES_FILE}"
_FULLWIDTH = {code: code - 0xFEE0 for code in range(0xFF01, 0xFF5F)}
# staging의 가맹점명 마스킹(mask_numbers, 7자 이상)과 같은 규칙
_MASKED_NUMBER = r"[\p{Nd}*][^\p{L}]{5,}[\p{Nd}*]"

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.card_category_rules (
    match_type VARCHAR NOT NULL CHECK (match_type IN ('exact', 'contains', 'industry')),
    pattern VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _source_row_number BIGINT NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""


@dataclass(frozen=True)
class Rule:
    line: int
    match_type: str
    pattern: str
    category: str


@dataclass(frozen=True)
class RuleFile:
    sha256: str
    rules: tuple[Rule, ...]


def match_key(text: str) -> str:
    """비교용 문자열. dbt 매크로 ``match_key`` 와 결과가 같아야 한다."""
    folded = unicodedata.normalize("NFC", text).translate(_FULLWIDTH)
    # DuckDB처럼 글자마다 한 글자로 바꾼다. str.lower()는 앞뒤 글자에 따라 결과가 달라진다.
    return "".join(
        char.lower()[0]
        for char in folded
        if char not in "\t\n\f\r" and not unicodedata.category(char).startswith("Z")
    )


def load_rules(raw_dir: Path, categories_path: Path = CATEGORIES_SEED) -> RuleFile | None:
    """규칙 파일을 검사해 읽는다. 파일이 없으면 ``None``."""
    entries = visible_entries(raw_dir / RULES_FOLDER)
    unknown = [
        f"{RULES_FOLDER} 폴더의 이름순 {index}번째 항목: {RULES_FILE} 파일만 둘 수 있음"
        for index, entry in enumerate(entries, start=1)
        if entry.name != RULES_FILE or not entry.is_file()
    ]
    if unknown:
        raise IngestError(unknown)
    if not entries:
        return None
    try:
        content = entries[0].read_bytes()
    except OSError:
        raise IngestError(f"{_LABEL}: 파일을 읽을 수 없음") from None
    records = [
        (line, cells)
        for line, cells in read_records(_LABEL, decode_text(_LABEL, content))
        if any(cells)
    ]
    if not records or sorted(records[0][1]) != sorted(COLUMNS):
        raise IngestError(f"{_LABEL}: 첫 줄은 {','.join(COLUMNS)} 이어야 함")
    return RuleFile(
        sha256=hashlib.sha256(content).hexdigest(),
        rules=_parse(records[0][1], records[1:], _allowed_categories(categories_path)),
    )


def _allowed_categories(path: Path) -> list[str]:
    try:
        records = read_records(path.name, path.read_text(encoding="utf-8"))
        at = records[0][1].index("category")
        return [cells[at] for _, cells in records[1:] if any(cells)]
    except (OSError, UnicodeDecodeError, IndexError, ValueError):
        raise IngestError(f"카테고리 목록({path.name})을 읽을 수 없음") from None


def _parse(
    header: list[str], records: list[tuple[int, list[str]]], categories: list[str]
) -> tuple[Rule, ...]:
    rules: list[Rule] = []
    errors: list[str] = []
    unknown_category = False
    seen: dict[tuple[str, str], int] = {}
    for line, cells in records:
        where = f"{_LABEL}: {line}행"
        if len(cells) != len(header):
            errors.append(f"{where} - 칸 수가 헤더와 다름")
            continue
        row = dict(zip(header, cells, strict=True))
        empty = [name for name in COLUMNS if not row[name]]
        if empty:
            errors.append(f"{where} {', '.join(empty)} - 비어 있음")
            continue
        rule = Rule(line, row["match_type"], row["pattern"], row["category"])
        if rule.category not in categories:
            unknown_category = True
            errors.append(f"{where} category - 카테고리 목록에 없음")
        if rule.match_type not in MATCH_TYPES:
            errors.append(f"{where} match_type - {', '.join(MATCH_TYPES)} 중 하나여야 함")
            continue
        key = match_key(rule.pattern)
        if problem := _pattern_problem(rule, key):
            errors.append(f"{where} pattern - {problem}")
        first = seen.setdefault((rule.match_type, key), line)
        if first != line:
            errors.append(f"{where} pattern - {first}행과 겹침 (대소문자와 공백은 구별하지 않음)")
        rules.append(rule)
    if errors:
        extra = len(errors) - MAX_ERRORS
        if extra > 0:
            errors = [*errors[:MAX_ERRORS], f"{_LABEL}: 그 밖에 오류 {extra}건"]
        if unknown_category:
            errors.append(f"쓸 수 있는 카테고리: {', '.join(categories)}")
        raise IngestError(errors)
    return tuple(rules)


def _pattern_problem(rule: Rule, key: str) -> str | None:
    if rule.match_type == "industry":
        return None
    if pl.Series([rule.pattern]).str.contains(_MASKED_NUMBER).item():
        return "가려지는 번호가 있어 일치할 수 없음. 번호 대신 목록에 보이는 ****를 써야 함"
    if rule.match_type == "contains" and sum(char.isalnum() for char in key) < 2:
        return "contains에는 글자나 숫자가 2자 이상 있어야 함"
    return None


def replace_rules(
    con: duckdb.DuckDBPyConnection, file: RuleFile | None, loaded_at: datetime
) -> None:
    """표를 규칙 파일과 같게 맞춘다. 내용이 같으면 적재 시각도 바꾸지 않는다."""
    rows: list[tuple[object, ...]] = (
        [
            (r.match_type, r.pattern, r.category, "personal", RULES_FILE, file.sha256, r.line)
            for r in file.rules
        ]
        if file
        else []
    )
    stored = con.execute(
        "SELECT * EXCLUDE (_loaded_at) FROM raw.card_category_rules ORDER BY _source_row_number"
    ).fetchall()
    if stored == rows:
        return
    _in_transaction(con, lambda: _rewrite(con, rows, loaded_at))


def _rewrite(
    con: duckdb.DuckDBPyConnection, rows: list[tuple[object, ...]], loaded_at: datetime
) -> None:
    con.execute("DELETE FROM raw.card_category_rules")
    if rows:
        con.executemany(
            "INSERT INTO raw.card_category_rules VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [(*row, loaded_at) for row in rows],
        )


def _in_transaction(con: duckdb.DuckDBPyConnection, work: Callable[[], None]) -> None:
    con.execute("BEGIN")
    try:
        work()
        con.execute("COMMIT")
    except duckdb.Error:
        with suppress(duckdb.Error):
            con.execute("ROLLBACK")
        raise
