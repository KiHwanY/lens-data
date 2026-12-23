"""날씨 수집. 고정된 시작일부터 어제까지를 통째로 받아 보관하고, raw 표를 그 내용과 맞춘다.

위치는 .env 에만 있다. 약 10km로 반올림해 보내고 출력하지 않는다.
"""

import json
import os
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from itertools import pairwise
from pathlib import Path
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from ingestion import http, snapshots, warehouse
from ingestion.errors import IngestError

LABEL = "날씨"
LOCATION_ENV = "LENS_WEATHER_LOCATION"
SNAPSHOT_FOLDER = Path("weather") / "open_meteo"
URL = "https://archive-api.open-meteo.com/v1/archive"
START = date(2020, 1, 1)
_SETTLING = timedelta(days=14)

# (응답의 항목, 단위, 허용하는 최솟값, 최댓값). 순서는 raw 표의 컬럼과 같다.
_ITEMS = (
    ("temperature_2m_mean", "°C", -100, 100),
    ("temperature_2m_max", "°C", -100, 100),
    ("temperature_2m_min", "°C", -100, 100),
    ("precipitation_sum", "mm", 0, 3000),
    ("snowfall_sum", "cm", 0, 3000),
)
_LOCATION = re.compile(r"\s*(-?[0-9]{1,2}(?:\.[0-9]+)?)\s*,\s*(-?[0-9]{1,3}(?:\.[0-9]+)?)\s*")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

type _Value = Decimal | None
type Day = tuple[date, _Value, _Value, _Value, _Value, _Value]


@dataclass(frozen=True)
class WeatherResult:
    rows: int
    saved: bool
    location_set: bool


def is_configured() -> bool:
    return bool(os.environ.get(LOCATION_ENV, "").strip())


def ingest_weather(raw_dir: Path) -> WeatherResult:
    now = datetime.now(ZoneInfo(warehouse.TIMEZONE))
    folder = raw_dir / SNAPSHOT_FOLDER
    path = snapshots.latest(folder, LABEL)
    days = [] if path is None else snapshots.load(path, parse, LABEL)
    content = None
    if is_configured() and not http.is_offline():
        yesterday = now.date() - timedelta(days=1)
        received = http.get(_request_url(yesterday), LABEL)
        new = parse(received)
        if (new[0][0], new[-1][0]) != (START, yesterday):
            raise IngestError(f"{LABEL}: 응답의 기간이 요청과 다름")
        if new != days:
            days, content = new, received
    snapshots.store(
        "raw.weather_daily",
        days,
        source="open_meteo",
        folder=folder,
        current=path,
        content=content,
        suffix="json",
        now=now,
        label=LABEL,
    )
    return WeatherResult(len(days), content is not None, is_configured())


def _request_url(yesterday: date) -> str:
    latitude, longitude = _rounded_location()
    query = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": START.isoformat(),
        "end_date": yesterday.isoformat(),
        "daily": ",".join(name for name, *_ in _ITEMS),
        "timezone": warehouse.TIMEZONE,
    }
    return f"{URL}?{urlencode(query, safe=',/')}"


def _rounded_location() -> tuple[str, str]:
    found = _LOCATION.fullmatch(os.environ.get(LOCATION_ENV, ""))
    if found is None or abs(Decimal(found[1])) > 90 or abs(Decimal(found[2])) > 180:
        raise IngestError(f"{LOCATION_ENV} 는 '위도,경도' 형식의 숫자여야 함")
    # 0을 더해 -0.0 을 없앤다.
    latitude, longitude = (
        str(Decimal(text).quantize(Decimal("0.1"), ROUND_HALF_UP) + 0) for text in found.groups()
    )
    return latitude, longitude


def parse(content: bytes) -> list[Day]:
    """하루도 빠짐없이 이어진 날씨. 모양이 다르면 실패하고 값은 알리지 않는다."""
    try:
        data = json.loads(content, parse_float=Decimal, parse_int=Decimal, parse_constant=str)
        daily, units, timezone = data["daily"], data["daily_units"], data["timezone"]
        times = daily["time"]
        columns = [daily[name] for name, *_ in _ITEMS]
        found_units = [units[name] for name, *_ in _ITEMS]
    except (ValueError, KeyError, TypeError, RecursionError, ArithmeticError):
        raise IngestError(f"{LABEL}: 응답의 형식이 다름") from None
    if timezone != warehouse.TIMEZONE or found_units != [unit for _, unit, *_ in _ITEMS]:
        raise IngestError(f"{LABEL}: 응답의 시간대나 단위가 다름")
    if not all(isinstance(column, list) for column in (times, *columns)) or not times:
        raise IngestError(f"{LABEL}: 응답의 형식이 다름")
    if any(len(column) != len(times) for column in columns):
        raise IngestError(f"{LABEL}: 항목마다 날짜 수가 다름")
    dates = [_date(text) for text in times]
    if any(after - before != timedelta(days=1) for before, after in pairwise(dates)):
        raise IngestError(f"{LABEL}: 빠지거나 순서가 바뀐 날짜가 있음")
    mean, highest, lowest, rain, snow = (
        [_value(value, low, high) for value in column]
        for column, (_, _, low, high) in zip(columns, _ITEMS, strict=True)
    )
    # 최근 값은 늦게 채워진다. 그보다 앞이 비었으면 서버의 문제이므로 지난 값을 지우지 않는다.
    settled = [day for day in dates if day <= dates[-1] - _SETTLING]
    if any(None in column[: len(settled)] for column in (mean, highest, lowest, rain, snow)):
        raise IngestError(f"{LABEL}: 최근이 아닌 날짜에 빈 값이 있음")
    return list(zip(dates, mean, highest, lowest, rain, snow, strict=True))


def _date(text: object) -> date:
    try:
        if not isinstance(text, str) or not _DATE.fullmatch(text):
            raise ValueError
        return date.fromisoformat(text)
    except ValueError:
        raise IngestError(f"{LABEL}: 날짜를 해석할 수 없음") from None


def _value(value: object, low: int, high: int) -> Decimal | None:
    if value is None:
        return None
    if not isinstance(value, Decimal) or not low <= value <= high:
        raise IngestError(f"{LABEL}: 숫자가 아니거나 범위를 벗어난 값이 있음")
    return value.quantize(Decimal("0.01"), ROUND_HALF_UP)
