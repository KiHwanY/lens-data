"""보관 파일. 폴더의 이름순 마지막 파일 하나가 그 소스의 지금 상태다.

새 파일을 더할 뿐, 있는 파일을 고치거나 지우지 않는다.
"""

import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.csv_files import visible_entries
from ingestion.errors import IngestError

_NAME = re.compile(r"[0-9]{8}T[0-9]{6}Z\.[a-z]+")
_STAMP = "%Y%m%dT%H%M%SZ"


def latest(folder: Path, label: str) -> Path | None:
    """마지막 보관 파일. 없으면 ``None``. 모르는 항목이 있으면 순서를 믿을 수 없어 실패한다."""
    entries = visible_entries(folder)
    if not all(_NAME.fullmatch(entry.name) and entry.is_file() for entry in entries):
        raise IngestError(f"{label}: 보관 폴더에 프로그램이 만들지 않은 항목이 있음")
    return entries[-1] if entries else None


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
