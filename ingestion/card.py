"""카드 CSV 수집. 모든 파일이 올바를 때만 한 트랜잭션으로 적재한다."""

from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import polars as pl

from ingestion import category_rules, warehouse
from ingestion.card_files import (
    CardFile,
    CardTable,
    find_card_files,
    read_card_file,
    visible_entries,
)
from ingestion.card_mapping import CardMapping, load_mapping
from ingestion.card_transform import transform
from ingestion.category_rules import RuleFile
from ingestion.errors import DatabaseBusyError, IngestError, PartialIngestError

DEFAULT_RAW_DIR = warehouse.REPO_ROOT / "data" / "raw"
DEFAULT_MAPPING_DIR = warehouse.REPO_ROOT / "ingestion" / "cards"
MAX_ERRORS_PER_FILE = 20

KEY = ("_source_file_hash", "_source_row_number")
# 이름을 바꾼 사본도 같은 파일이므로 비교에서 뺀다.
_NOT_COMPARED = ("_source_file", "_loaded_at")

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw.card_transactions (
    transacted_at TIMESTAMPTZ NOT NULL,
    has_time BOOLEAN NOT NULL,
    merchant_name VARCHAR NOT NULL,
    record_type VARCHAR NOT NULL
        CHECK (record_type IN ('purchase', 'cancelled_purchase', 'refund')),
    amount_krw BIGINT,
    cancelled_amount_krw BIGINT,
    approval_number VARCHAR,
    installment_months INTEGER,
    card_label VARCHAR,
    merchant_category VARCHAR,
    foreign_amount DECIMAL(18, 3),
    currency VARCHAR,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR,
    _source_row_number BIGINT,
    _loaded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (_source_file_hash, _source_row_number),
    CHECK (amount_krw IS NOT NULL OR (foreign_amount IS NOT NULL AND currency IS NOT NULL))
)
"""


@dataclass(frozen=True)
class FileResult:
    label: str
    rows: int
    inserted: int
    skipped_lines: int
    unmapped_columns: int
    suspicious_lines: int
    duplicate_content: bool


@dataclass(frozen=True)
class IngestResult:
    files: list[FileResult]
    inserted: int
    unconverted: int
    missing_files: int
    unknown_folders: int
    # 규칙 파일이 없으면 None
    rules: int | None


def ingest_cards(raw_dir: Path, mapping_dir: Path) -> IngestResult:
    """원본 폴더 전체를 검사하고, 새 거래를 적재한 뒤 분류 규칙을 파일과 맞춘다."""
    mappings = _load_mappings(mapping_dir)
    files, errors = find_card_files(raw_dir, set(mappings))
    loaded_at = datetime.now(ZoneInfo(warehouse.TIMEZONE))
    tables: list[CardTable] = []
    frames: dict[str, pl.DataFrame] = {}
    first_source: dict[str, str] = {}
    for file in files:
        try:
            table = read_card_file(file, mappings[file.source])
            if first_source.setdefault(table.sha256, file.source) != file.source:
                raise IngestError(f"{file.label}: 같은 내용의 파일이 다른 카드사 폴더에도 있음")
            if table.sha256 not in frames:
                frames[table.sha256] = transform(table, mappings[file.source], loaded_at)
            tables.append(table)
        except IngestError as error:
            errors.extend(_limited(file, error.messages))
    rules = None
    try:
        rules = category_rules.load_rules(raw_dir)
    except IngestError as error:
        errors.extend(error.messages)
    if errors:
        raise IngestError(errors)
    stored = _store(tables, frames, rules, loaded_at)
    known = {"card", category_rules.RULES_FOLDER}
    unknown = sum(1 for entry in visible_entries(raw_dir) if entry.name not in known)
    return replace(stored, unknown_folders=unknown)


def _load_mappings(mapping_dir: Path) -> dict[str, CardMapping]:
    mappings: dict[str, CardMapping] = {}
    errors: list[str] = []
    for path in sorted(mapping_dir.glob("*.toml")):
        try:
            mappings[path.stem] = load_mapping(path)
        except IngestError as error:
            errors.extend(error.messages)
    if errors:
        raise IngestError(errors)
    return mappings


def _limited(file: CardFile, messages: list[str]) -> list[str]:
    extra = len(messages) - MAX_ERRORS_PER_FILE
    if extra <= 0:
        return messages
    return [*messages[:MAX_ERRORS_PER_FILE], f"{file.label}: 그 밖에 오류 {extra}건"]


def _store(
    tables: list[CardTable],
    frames: dict[str, pl.DataFrame],
    rules: RuleFile | None,
    loaded_at: datetime,
) -> IngestResult:
    incoming = pl.concat(frames.values())
    try:
        con = warehouse.connect()
    except ValueError as error:
        raise IngestError(str(error)) from None
    except (duckdb.Error, OSError):
        raise DatabaseBusyError("DB를 열 수 없음. 다른 프로그램이 사용 중일 수 있음") from None
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        con.execute(CREATE_TABLE)
        con.execute(category_rules.CREATE_TABLE)
        stored = con.sql("SELECT * FROM raw.card_transactions").pl()
        known = set(stored["_source_file_hash"].to_list())
        _reject_changed(tables, frames, stored)
        inserted = warehouse.load_idempotent(
            con, incoming, schema="raw", table="card_transactions", key=KEY
        )
        _apply_rules(con, rules, loaded_at)
    except duckdb.Error as error:
        raise IngestError(f"DB 작업 실패 ({type(error).__name__})") from None
    except warehouse.LoadError as error:
        raise IngestError(str(error)) from None
    finally:
        con.close()

    results: list[FileResult] = []
    seen: set[str] = set()
    for table in tables:
        repeated = table.sha256 in seen
        seen.add(table.sha256)
        results.append(
            FileResult(
                label=table.file.label,
                rows=len(table.rows),
                inserted=0 if repeated or table.sha256 in known else len(table.rows),
                skipped_lines=table.skipped_lines,
                unmapped_columns=table.unmapped_columns,
                suspicious_lines=table.suspicious_lines,
                duplicate_content=repeated,
            )
        )
    return IngestResult(
        files=results,
        inserted=inserted,
        unconverted=incoming["amount_krw"].null_count(),
        missing_files=len(known - set(frames)),
        unknown_folders=0,
        rules=None if rules is None else len(rules.rules),
    )


def _apply_rules(
    con: duckdb.DuckDBPyConnection, rules: RuleFile | None, loaded_at: datetime
) -> None:
    try:
        category_rules.replace_rules(con, rules, loaded_at)
    except duckdb.Error as error:
        raise PartialIngestError(
            "거래는 적재했지만 분류 규칙은 반영하지 못함 "
            f"({type(error).__name__}). 다시 실행해야 함"
        ) from None


def _reject_changed(
    tables: list[CardTable], frames: dict[str, pl.DataFrame], stored: pl.DataFrame
) -> None:
    """이미 적재한 파일의 해석이 달라졌으면 조용히 건너뛰지 않고 실패한다."""
    labels = {table.sha256: table.file.label for table in tables}
    changed = []
    for sha256, frame in frames.items():
        before = stored.filter(pl.col("_source_file_hash") == sha256)
        if before.is_empty():
            continue
        old, new = (
            item.drop(_NOT_COMPARED).select(sorted(set(frame.columns) - set(_NOT_COMPARED)))
            for item in (before.sort("_source_row_number"), frame.sort("_source_row_number"))
        )
        if not old.equals(new):
            changed.append(labels[sha256])
    if changed:
        raise IngestError(
            [
                *(f"{label}: 이미 적재된 내용과 해석 결과가 다름" for label in changed),
                "매핑이나 카드사 폴더가 바뀌었음. DB 파일을 지우고 처음부터 다시 만들어야 함",
            ]
        )
