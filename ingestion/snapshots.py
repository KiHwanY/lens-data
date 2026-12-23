"""보관 파일. 폴더의 이름순 마지막 파일 하나가 그 소스의 지금 상태다.

새 파일을 더할 뿐, 있는 파일을 고치거나 지우지 않는다.
"""

import hashlib
import re
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb

from ingestion import warehouse
from ingestion.csv_files import visible_entries
from ingestion.errors import IngestError
from ingestion.raw_tables import open_raw

_NAME = re.compile(r"[0-9]{8}T[0-9]{6}Z\.[a-z]+")
_STAMP = "%Y%m%dT%H%M%SZ"


def latest(folder: Path, label: str) -> Path | None:
    """마지막 보관 파일. 없으면 ``None``. 모르는 항목이 있으면 순서를 믿을 수 없어 실패한다."""
    entries = visible_entries(folder)
    if not all(_NAME.fullmatch(entry.name) and entry.is_file() for entry in entries):
        raise IngestError(f"{label}: 보관 폴더에 프로그램이 만들지 않은 항목이 있음")
    return entries[-1] if entries else None


def read(path: Path, label: str) -> bytes:
    try:
        return path.read_bytes()
    except OSError:
        raise IngestError(f"{label}: 마지막 보관 파일을 읽을 수 없음") from None


def load[T](path: Path, parse: Callable[[bytes], T], label: str) -> T:
    """보관 파일을 해석한다. 새로 받은 응답이 틀린 것과 구별해 알린다."""
    try:
        return parse(read(path, label))
    except IngestError as error:
        raise IngestError(
            [
                f"{label}: 마지막 보관 파일이 손상됨. 그 파일을 치우고 다시 실행해야 함",
                *error.messages,
            ]
        ) from None


def store(
    table: str,
    rows: Sequence[tuple[object, ...]],
    *,
    source: str,
    folder: Path,
    current: Path | None,
    content: bytes | None,
    suffix: str,
    now: datetime,
    label: str,
) -> None:
    """새 내용이 있으면 보관하고, 표를 ``rows`` 와 맞춘다. ``rows`` 에는 출처 컬럼을 뺀다."""
    # DB를 먼저 연다. 잠겨 있으면 보관 파일도 남기지 않아, 재시도가 처음과 같은 결과를 알린다.
    con = open_raw()
    try:
        path = current if content is None else save(folder, content, suffix, now, label)
        origin: tuple[str, ...] = ()
        if path is not None:
            origin = (source, path.name, hashlib.sha256(read(path, label)).hexdigest())
        warehouse.sync_table(con, table, [(*row, *origin) for row in rows], now)
    except duckdb.Error as error:
        raise IngestError(f"DB 작업 실패 ({type(error).__name__})") from None
    finally:
        con.close()


def save(folder: Path, content: bytes, suffix: str, now: datetime, label: str) -> Path:
    """검사를 마친 내용을 새 파일로 남긴다. 이름은 항상 직전 파일보다 뒤다."""
    previous = latest(folder, label)
    stamp = now.astimezone(UTC).replace(microsecond=0)
    if previous is not None:
        # 시계가 뒤로 가도 새 파일이 마지막이어야 한다.
        try:
            before = datetime.strptime(previous.stem, _STAMP).replace(tzinfo=UTC)
        except ValueError:
            raise IngestError(f"{label}: 보관 파일의 이름이 시각이 아님") from None
        stamp = max(stamp, before + timedelta(seconds=1))
    target = folder / f"{stamp.strftime(_STAMP)}.{suffix}"
    temporary = folder / f".{target.name}.tmp"
    try:
        folder.mkdir(parents=True, exist_ok=True)
        try:
            temporary.write_bytes(content)
            temporary.rename(target)
        finally:
            temporary.unlink(missing_ok=True)
    except OSError:
        raise IngestError(f"{label}: 보관 파일을 쓸 수 없음") from None
    return target
