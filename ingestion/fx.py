"""환율 수집. 유럽중앙은행의 전체 기간 파일을 그대로 보관하고, raw 표를 그 내용과 맞춘다.

요청에는 날짜도 통화도 없다. 내 거래를 보고 요청을 바꾸지 않는다.
"""

import io
import re
import zipfile
import zlib
from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from ingestion import http, snapshots, warehouse
from ingestion.csv_files import decode_text, read_records
from ingestion.errors import IngestError

LABEL = "환율"
SNAPSHOT_FOLDER = Path("fx") / "ecb"
URL = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip"
START = date(2020, 1, 1)

_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_CURRENCY = re.compile(r"[A-Z]{3}")
_RATE = re.compile(r"[0-9]{1,11}(\.[0-9]+)?")
_MISSING = ("N/A", "")

type Rate = tuple[date, str, Decimal]


@dataclass(frozen=True)
class FxResult:
    rows: int
    saved: bool


def ingest_fx(raw_dir: Path) -> FxResult:
    now = datetime.now(ZoneInfo(warehouse.TIMEZONE))
    folder = raw_dir / SNAPSHOT_FOLDER
    path = snapshots.latest(folder, LABEL)
    rates = [] if path is None else snapshots.load(path, parse, LABEL)
    content = None
    if not http.is_offline():
        received = http.get(URL, LABEL)
        new = parse(received)
        if new[-1][0] > now.date():
            raise IngestError(f"{LABEL}: 받은 파일에 오늘보다 뒤의 날짜가 있음")
        # 옛 파일이나 일부만 온 파일이 지난 환율을 지우지 않게 한다.
        lost = {rate[:2] for rate in rates} - {rate[:2] for rate in new}
        if lost:
            raise IngestError(f"{LABEL}: 받은 파일에 보관했던 환율 {len(lost)}개가 없음")
        if new != rates:
            rates, content = new, received
    snapshots.store(
        "raw.fx_rates_daily",
        rates,
        source="ecb",
        folder=folder,
        current=path,
        content=content,
        suffix="zip",
        now=now,
        label=LABEL,
    )
    return FxResult(len(rates), content is not None)


def parse(content: bytes) -> list[Rate]:
    """시작일 이후의 (날짜, 통화, 1유로당 값). 값이 없는 칸은 뺀다."""
    records = [
        (line, cells) for line, cells in read_records(LABEL, _read_csv(content)) if any(cells)
    ]
    header = records[0][1] if records else [""]
    currencies = header[1:]
    # 줄 끝에 쉼표가 하나 더 있어 이름 없는 빈 열이 생긴다.
    named = [name for name in currencies if name]
    if (
        header[0] != "Date"
        or "KRW" not in named
        or len(set(named)) < len(named)
        or not all(_CURRENCY.fullmatch(name) for name in named)
    ):
        raise IngestError(f"{LABEL}: 첫 줄이 Date와 통화 코드가 아님")
    rates: list[Rate] = []
    seen: set[date] = set()
    for line, cells in records[1:]:
        if len(cells) != len(header):
            raise IngestError(f"{LABEL}: {line}행 - 칸 수가 헤더와 다름")
        day = _date(line, cells[0])
        if day in seen:
            raise IngestError(f"{LABEL}: {line}행 - 같은 날짜가 두 번 있음")
        seen.add(day)
        if day < START:
            continue
        for currency, text in zip(currencies, cells[1:], strict=True):
            if text in _MISSING:
                continue
            if not currency:
                raise IngestError(f"{LABEL}: {line}행 - 이름 없는 열에 값이 있음")
            rates.append((day, currency, _rate(line, text)))
    if not any(currency == "KRW" for _, currency, _ in rates):
        raise IngestError(f"{LABEL}: {START.year}년 이후의 원화 환율이 없음")
    return sorted(rates)


def _read_csv(content: bytes) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if len(members) != 1:
                raise IngestError(f"{LABEL}: 압축 파일 안의 CSV가 {len(members)}개. 하나여야 함")
            with archive.open(members[0]) as stream:
                body = stream.read(http.MAX_BYTES + 1)
    except (zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError, RuntimeError, OSError):
        raise IngestError(f"{LABEL}: zip 파일이 아니거나 손상됨") from None
    if len(body) > http.MAX_BYTES:
        raise IngestError(f"{LABEL}: 압축을 푼 크기가 너무 큼")
    return decode_text(LABEL, body)


def _date(line: int, text: str) -> date:
    try:
        if not _DATE.fullmatch(text):
            raise ValueError
        return date.fromisoformat(text)
    except ValueError:
        raise IngestError(f"{LABEL}: {line}행 - 날짜를 해석할 수 없음") from None


def _rate(line: int, text: str) -> Decimal:
    if _RATE.fullmatch(text):
        rate = Decimal(text).quantize(Decimal("0.000001"), ROUND_HALF_UP)
        if rate > 0:
            return rate
    raise IngestError(f"{LABEL}: {line}행 - 환율이 양수가 아님")
