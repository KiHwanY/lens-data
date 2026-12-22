"""카드 원본 파일을 찾고, 줄 번호가 붙은 문자열 행으로 읽는다.

원본은 읽기만 한다. 규칙에 맞지 않는 이름과 파일에서 읽은 헤더는 오류에 싣지 않는다.
"""

import csv
import hashlib
import io
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from ingestion.card_mapping import CardMapping, normalize
from ingestion.errors import IngestError

_SOURCE_NAME = re.compile(r"[a-z0-9_]+")
_FILE_NAME = re.compile(r"[0-9]{4}-[0-9]{2}(_[0-9]{4}-[0-9]{2})?(_[0-9]{1,2})?\.csv")
_EXCEL_SUFFIXES = {".xls", ".xlsx"}
_EXCEL_SIGNATURES = (b"PK\x03\x04", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")
_EXCEL_MESSAGE = "엑셀 파일은 지원하지 않음. CSV로 저장해서 넣어야 함"


@dataclass(frozen=True)
class CardFile:
    source: str
    path: Path

    @property
    def label(self) -> str:
        """출력해도 안전한 이름. 두 부분 모두 이름 규칙을 통과했다."""
        return f"{self.source}/{self.path.name}"


@dataclass(frozen=True)
class CardTable:
    file: CardFile
    sha256: str
    rows: Sequence[tuple[int, dict[str, str]]]
    skipped_lines: int
    unmapped_columns: int
    suspicious_lines: int


def find_card_files(raw_dir: Path, known_sources: set[str]) -> tuple[list[CardFile], list[str]]:
    """``raw_dir/card/<카드사>/`` 의 파일과, 규칙에 어긋난 항목의 오류를 돌려준다."""
    files: list[CardFile] = []
    errors: list[str] = []
    for index, entry in enumerate(visible_entries(raw_dir), start=1):
        if not entry.is_dir():
            errors.append(f"원본 폴더의 이름순 {index}번째 항목: card/<카드사>/ 아래에 있어야 함")
    for index, folder in enumerate(visible_entries(raw_dir / "card"), start=1):
        where = f"card 폴더의 이름순 {index}번째 항목"
        if not folder.is_dir():
            errors.append(f"{where}: 카드사 폴더 아래에 있어야 함")
        elif not _SOURCE_NAME.fullmatch(folder.name) or folder.name not in known_sources:
            errors.append(f"{where}: 같은 이름의 매핑 파일이 없음")
        else:
            _collect(folder, files, errors)
    if not files and not errors:
        errors.append("card/<카드사>/ 아래에 수집할 파일이 없음")
    return files, errors


def _collect(folder: Path, files: list[CardFile], errors: list[str]) -> None:
    for index, path in enumerate(visible_entries(folder), start=1):
        where = f"{folder.name} 폴더의 이름순 {index}번째 항목"
        if not path.is_file():
            errors.append(f"{where}: 파일이 아님. 하위 폴더는 쓰지 않음")
        elif path.suffix.lower() in _EXCEL_SUFFIXES:
            errors.append(f"{where}: {_EXCEL_MESSAGE}")
        elif not _FILE_NAME.fullmatch(path.name):
            errors.append(f"{where}: 파일 이름이 2026-01.csv 형식이 아님")
        else:
            files.append(CardFile(folder.name, path))


def visible_entries(folder: Path) -> list[Path]:
    if not folder.is_dir():
        return []
    try:
        return sorted(entry for entry in folder.iterdir() if not entry.name.startswith("."))
    except OSError:
        raise IngestError("원본 폴더를 읽을 수 없음") from None


def read_card_file(file: CardFile, mapping: CardMapping) -> CardTable:
    """파일을 읽어 매핑된 컬럼만 남긴다. 값은 아직 해석하지 않는다."""
    try:
        content = file.path.read_bytes()
    except OSError:
        raise IngestError(f"{file.label}: 파일을 읽을 수 없음") from None
    records = read_records(file.label, decode_text(file.label, content))

    needed = mapping.file_columns
    found = next((at for at, (_, cells) in enumerate(records) if set(needed) <= set(cells)), None)
    if found is None:
        raise IngestError(f"{file.label}: 필요한 컬럼을 찾지 못함: {', '.join(needed)}")
    header = records[found][1]
    for name in needed:
        if header.count(name) > 1:
            raise IngestError(f"{file.label}: 같은 이름의 컬럼이 두 개 이상 있음: {name}")
    index = {name: header.index(name) for name in needed}

    rows: list[tuple[int, dict[str, str]]] = []
    errors: list[str] = []
    # 헤더 앞의 안내문도 세어 알린다. 3칸 이상 채워진 줄은 다른 표의 거래일 수 있다.
    before = [sum(1 for cell in cells if cell) for _, cells in records[:found]]
    skipped = sum(1 for filled in before if filled)
    for line, cells in records[found + 1 :]:
        filled = sum(1 for cell in cells if cell)
        if filled == 0:
            continue
        if filled == 1 or _is_skipped(cells, index, mapping):
            skipped += 1
        elif len(cells) != len(header):
            errors.append(f"{file.label}: {line}행 - 칸 수가 헤더와 다름")
        else:
            rows.append((line, {name: cells[at] for name, at in index.items()}))
    if errors:
        raise IngestError(errors)
    if not rows:
        raise IngestError(f"{file.label}: 거래가 없음")
    return CardTable(
        file=file,
        sha256=hashlib.sha256(content).hexdigest(),
        rows=rows,
        skipped_lines=skipped,
        unmapped_columns=sum(1 for name in header if name and name not in index),
        suspicious_lines=sum(1 for filled in before if filled >= 3),
    )


def _is_skipped(cells: list[str], index: dict[str, int], mapping: CardMapping) -> bool:
    return any(
        index[column] < len(cells) and cells[index[column]] in values
        for column, values in mapping.skip_rows
    )


def decode_text(label: str, content: bytes) -> str:
    if not content.strip():
        raise IngestError(f"{label}: 빈 파일")
    if content.startswith(_EXCEL_SIGNATURES):
        raise IngestError(f"{label}: {_EXCEL_MESSAGE}")
    for encoding in ("utf-8-sig", "cp949"):
        try:
            return content.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise IngestError(f"{label}: 글자를 읽을 수 없음. UTF-8 또는 CP949로 저장해야 함")


def read_records(label: str, text: str) -> list[tuple[int, list[str]]]:
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    records: list[tuple[int, list[str]]] = []
    try:
        for cells in reader:
            records.append((reader.line_num, [normalize(cell) for cell in cells]))
    except csv.Error:
        raise IngestError(f"{label}: {reader.line_num}행 - CSV 형식이 잘못됨") from None
    return records
