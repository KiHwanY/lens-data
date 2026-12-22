"""독서 기록 수집. 손으로 고치는 파일 하나가 유일한 진실이고, raw 표는 그 사본이다.

책 제목은 관심사가 드러나는 값이므로 출력하지 않는다. 위치와 이유만 알린다.
"""

import hashlib
import re
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from ingestion import warehouse
from ingestion.category_rules import match_key
from ingestion.csv_files import decode_text, read_records, visible_entries
from ingestion.errors import IngestError
from ingestion.raw_tables import open_raw

READING_FOLDER = "reading"
BOOKS_FILE = "books.csv"
COLUMNS = ("제목", "시작일", "완독일", "쪽수")
MAX_ERRORS = 20
MAX_PAGES = 100_000

_LABEL = f"{READING_FOLDER}/{BOOKS_FILE}"
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_PAGES = re.compile(r"[0-9]{1,6}")


@dataclass(frozen=True)
class Book:
    line: int
    title: str
    started_on: date | None
    finished_on: date | None
    pages: int | None


@dataclass(frozen=True)
class BookFile:
    sha256: str
    books: list[Book]
    unread_columns: int


@dataclass(frozen=True)
class ReadingResult:
    rows: int
    unread_columns: int
    file_found: bool


def ingest_reading(raw_dir: Path) -> ReadingResult:
    now = datetime.now(ZoneInfo(warehouse.TIMEZONE))
    file = load_books(raw_dir, now.date())
    rows: list[tuple[object, ...]] = []
    if file is not None:
        origin = ("manual", BOOKS_FILE, file.sha256)
        rows = [
            (book.title, book.started_on, book.finished_on, book.pages, *origin, book.line)
            for book in file.books
        ]
    con = open_raw()
    try:
        warehouse.sync_table(con, "raw.reading_books", rows, now)
    except duckdb.Error as error:
        raise IngestError(f"DB 작업 실패 ({type(error).__name__})") from None
    finally:
        con.close()
    return ReadingResult(len(rows), file.unread_columns if file else 0, file is not None)


def load_books(raw_dir: Path, today: date) -> BookFile | None:
    """파일을 검사해 읽는다. 파일이 없으면 ``None``, 헤더만 있으면 0권이다."""
    entries = visible_entries(raw_dir / READING_FOLDER)
    unknown = [
        f"{READING_FOLDER} 폴더의 이름순 {index}번째 항목: {BOOKS_FILE} 파일만 둘 수 있음"
        for index, entry in enumerate(entries, start=1)
        if entry.name != BOOKS_FILE or not entry.is_file()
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
    header = records[0][1] if records else []
    if any(header.count(name) != 1 for name in COLUMNS):
        raise IngestError(f"{_LABEL}: 첫 줄에 {','.join(COLUMNS)} 열이 하나씩 있어야 함")
    return BookFile(
        sha256=hashlib.sha256(content).hexdigest(),
        books=_parse(header, records[1:], today),
        unread_columns=sum(1 for name in header if name and name not in COLUMNS),
    )


def _parse(header: list[str], records: list[tuple[int, list[str]]], today: date) -> list[Book]:
    books: list[Book] = []
    errors: list[str] = []
    seen: dict[tuple[str, date | None], int] = {}
    for line, cells in records:
        where = f"{_LABEL}: {line}행"
        if len(cells) != len(header):
            errors.append(f"{where} - 칸 수가 헤더와 다름")
            continue
        row = dict(zip(header, cells, strict=True))
        problems: list[str] = []
        if not row["제목"]:
            problems.append("제목 - 비어 있음")
        started_on = _date(row, "시작일", problems)
        finished_on = _date(row, "완독일", problems)
        if started_on and finished_on and finished_on < started_on:
            problems.append("완독일 - 시작일보다 빠름")
        if finished_on and finished_on > today:
            problems.append("완독일 - 오늘보다 늦음")
        pages = None
        if row["쪽수"]:
            if _PAGES.fullmatch(row["쪽수"]) and 1 <= int(row["쪽수"]) <= MAX_PAGES:
                pages = int(row["쪽수"])
            else:
                problems.append("쪽수 - 1 이상의 정수가 아님")
        if not problems:
            first = seen.setdefault((match_key(row["제목"]), started_on), line)
            if first != line:
                problems.append(f"제목 - {first}행과 제목, 시작일이 같음")
        errors.extend(f"{where} {problem}" for problem in problems)
        books.append(Book(line, row["제목"], started_on, finished_on, pages))
    if errors:
        extra = len(errors) - MAX_ERRORS
        raise IngestError(
            errors if extra <= 0 else [*errors[:MAX_ERRORS], f"{_LABEL}: 그 밖에 오류 {extra}건"]
        )
    return books


def _date(row: dict[str, str], name: str, problems: list[str]) -> date | None:
    text = row[name]
    if not text:
        return None
    try:
        if not _DATE.fullmatch(text):
            raise ValueError
        return date.fromisoformat(text)
    except ValueError:
        problems.append(f"{name} - 2026-01-31 형식의 날짜가 아님")
        return None
