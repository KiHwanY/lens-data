"""여러 소스가 함께 쓰는 원본 폴더와 CSV 읽기. 오류에 값과 파일 이름을 싣지 않는다."""

import csv
import io
import unicodedata
from pathlib import Path

from ingestion.errors import IngestError

_EXCEL_SIGNATURES = (b"PK\x03\x04", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")
EXCEL_MESSAGE = "엑셀 파일은 지원하지 않음. CSV로 저장해서 넣어야 함"


def normalize(text: str) -> str:
    """비교용으로 앞뒤 공백을 없애고 유니코드를 NFC로 맞춘다."""
    return unicodedata.normalize("NFC", text).strip()


def visible_entries(folder: Path) -> list[Path]:
    if not folder.is_dir():
        return []
    try:
        return sorted(entry for entry in folder.iterdir() if not entry.name.startswith("."))
    except OSError:
        raise IngestError("원본 폴더를 읽을 수 없음") from None


def decode_text(label: str, content: bytes) -> str:
    if not content.strip():
        raise IngestError(f"{label}: 빈 파일")
    if content.startswith(_EXCEL_SIGNATURES):
        raise IngestError(f"{label}: {EXCEL_MESSAGE}")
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
