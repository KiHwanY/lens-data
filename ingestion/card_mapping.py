"""카드사 매핑(TOML)을 읽고 검사한다."""

import re
import tomllib
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, cast

import polars as pl

from ingestion.errors import IngestError

CancelStyle = Literal["separate", "flag", "signed"]

REQUIRED_COLUMNS = ("merchant_name", "amount_krw")
OPTIONAL_COLUMNS = (
    "approval_number",
    "status",
    "installment_months",
    "card_label",
    "merchant_category",
    "foreign_amount",
    "currency",
    "cancelled_amount",
)
_TOP_LEVEL_KEYS = {"cancel_style", "columns", "transacted_at", "status_values", "skip_rows"}
_STATES = ("approved", "partial", "cancelled")


@dataclass(frozen=True)
class CardMapping:
    """카드사 파일의 컬럼 이름과 값을 표준 이름에 연결한다."""

    source: str
    cancel_style: CancelStyle
    columns: Mapping[str, str]
    datetime_columns: tuple[str, ...]
    datetime_format: str
    has_time: bool
    status_values: Mapping[str, str]
    skip_rows: tuple[tuple[str, frozenset[str]], ...]

    @property
    def file_columns(self) -> tuple[str, ...]:
        """헤더에 반드시 있어야 하는 파일 컬럼 이름 (중복 없이 적힌 순서)."""
        names = [*self.datetime_columns, *self.columns.values(), *(c for c, _ in self.skip_rows)]
        return tuple(dict.fromkeys(names))


def normalize(text: str) -> str:
    """비교용으로 앞뒤 공백을 없애고 유니코드를 NFC로 맞춘다."""
    return unicodedata.normalize("NFC", text).strip()


def load_mapping(path: Path) -> CardMapping:
    """매핑 파일을 읽는다. 잘못된 매핑이면 ``IngestError`` 를 낸다."""
    label = f"매핑 {path.name}"
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        raise IngestError(f"{label}: TOML 파일로 읽을 수 없음") from None
    try:
        return _parse(path.stem, data)
    except _Invalid as error:
        raise IngestError(f"{label}: {error}") from None


class _Invalid(ValueError):
    pass


def _parse(source: str, data: dict[str, Any]) -> CardMapping:
    _reject_unknown(data, _TOP_LEVEL_KEYS, "최상위")
    style = data.get("cancel_style")
    if style not in ("separate", "flag", "signed"):
        raise _Invalid("cancel_style 은 separate, flag, signed 중 하나여야 함")

    raw_columns = _table(data, "columns")
    _reject_unknown(raw_columns, {*REQUIRED_COLUMNS, *OPTIONAL_COLUMNS}, "columns")
    columns = {key: _name(value, f"columns.{key}") for key, value in raw_columns.items()}
    for key in REQUIRED_COLUMNS:
        if key not in columns:
            raise _Invalid(f"columns.{key} 가 필요함")
    if ("foreign_amount" in columns) != ("currency" in columns):
        raise _Invalid("foreign_amount 와 currency 는 함께 적어야 함")
    if style == "signed" and "status" in columns:
        raise _Invalid("signed 방식은 부호로 판정하므로 status 를 적지 않음")
    if style != "signed" and "status" not in columns:
        raise _Invalid(f"{style} 방식에는 columns.status 가 필요함")
    if "cancelled_amount" in columns and style != "flag":
        raise _Invalid("cancelled_amount 는 flag 방식에서만 씀")

    when = _table(data, "transacted_at")
    _reject_unknown(when, {"columns", "format", "has_time"}, "transacted_at")
    datetime_columns = _names(when.get("columns"), "transacted_at.columns")
    if len(datetime_columns) not in (1, 2):
        raise _Invalid("transacted_at.columns 는 1개 또는 2개여야 함")
    has_time = when.get("has_time")
    if not isinstance(has_time, bool):
        raise _Invalid("transacted_at.has_time 은 true 또는 false 여야 함")

    return CardMapping(
        source=source,
        cancel_style=cast(CancelStyle, style),
        columns=columns,
        datetime_columns=datetime_columns,
        datetime_format=_datetime_format(when.get("format"), has_time),
        has_time=has_time,
        status_values=_status_values(data, columns),
        skip_rows=_skip_rows(data),
    )


def _datetime_format(value: Any, has_time: bool) -> str:
    text = _name(value, "transacted_at.format")
    # %-m 처럼 자리 채움 표시가 붙은 지정자도 같은 것으로 본다.
    directives = set(re.findall(r"%[-_0]?([A-Za-z])", text))
    if not (directives & {"Y", "y"} and "m" in directives and "d" in directives):
        raise _Invalid("transacted_at.format 에 연, 월, 일이 모두 있어야 함")
    if directives & {"z", "Z"}:
        raise _Invalid("transacted_at.format 에 시간대를 적지 않음. 항상 KST로 해석함")
    if has_time != bool(directives & {"H", "I"}):
        raise _Invalid("transacted_at 의 format 과 has_time 이 서로 맞지 않음")
    if not _format_works(text, has_time):
        raise _Invalid("transacted_at.format 으로 날짜를 읽을 수 없음")
    return text


def _format_works(fmt: str, has_time: bool) -> bool:
    """고정된 시각을 쓰고 다시 읽어 본다. 지원하지 않는 지정자를 미리 걸러낸다."""
    sample = datetime(2026, 11, 22, 13, 45) if has_time else datetime(2026, 11, 22)  # noqa: DTZ001
    column = pl.Series([sample])
    try:
        written = column.dt.strftime(fmt)
        if has_time:
            read = written.str.to_datetime(fmt, strict=False)
        else:
            read = written.str.to_date(fmt, strict=False).cast(pl.Datetime("us"))
    except pl.exceptions.PolarsError:
        return False
    return read.to_list() == [sample]


def _status_values(data: dict[str, Any], columns: Mapping[str, str]) -> dict[str, str]:
    if "status" not in columns:
        if "status_values" in data:
            raise _Invalid("status 를 매핑하지 않았으면 status_values 를 적지 않음")
        return {}
    table = _table(data, "status_values")
    _reject_unknown(table, set(_STATES), "status_values")
    for state in ("approved", "cancelled"):
        if state not in table:
            raise _Invalid(f"status_values.{state} 가 필요함")
    if "partial" in table and "cancelled_amount" not in columns:
        raise _Invalid("partial 은 columns.cancelled_amount 가 있을 때만 씀")
    result: dict[str, str] = {}
    for state, values in table.items():
        for value in _strings(values, f"status_values.{state}"):
            if value in result:
                raise _Invalid("status_values 에 같은 값이 두 번 있음")
            result[value] = state
    return result


def _skip_rows(data: dict[str, Any]) -> tuple[tuple[str, frozenset[str]], ...]:
    rules = data.get("skip_rows", [])
    if not isinstance(rules, list) or not all(isinstance(rule, dict) for rule in rules):
        raise _Invalid("skip_rows 는 [[skip_rows]] 로 적어야 함")
    result = []
    for rule in rules:
        _reject_unknown(rule, {"column", "equals"}, "skip_rows")
        values = _strings(rule.get("equals"), "skip_rows.equals")
        result.append((_name(rule.get("column"), "skip_rows.column"), frozenset(values)))
    return tuple(result)


def _table(data: dict[str, Any], key: str) -> dict[str, Any]:
    value = data.get(key)
    if not isinstance(value, dict):
        raise _Invalid(f"[{key}] 가 필요함")
    return value


def _reject_unknown(table: dict[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(table) - allowed)
    if unknown:
        raise _Invalid(f"{where} 에 모르는 키가 있음: {', '.join(unknown)}")


def _name(value: Any, where: str) -> str:
    if not isinstance(value, str) or not normalize(value):
        raise _Invalid(f"{where} 는 비어 있지 않은 문자열이어야 함")
    return normalize(value)


def _strings(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value or not all(isinstance(v, str) for v in value):
        raise _Invalid(f"{where} 는 문자열 목록이어야 함")
    return tuple(normalize(item) for item in value)


def _names(value: Any, where: str) -> tuple[str, ...]:
    return tuple(_name(item, where) for item in _strings(value, where))
