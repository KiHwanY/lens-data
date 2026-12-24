"""문자열 행을 표준 컬럼과 타입으로 바꾸고 검증한다."""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandera.polars as pa
import polars as pl
from pandera.errors import SchemaErrors

from ingestion.card_files import CardTable
from ingestion.card_mapping import OPTIONAL_COLUMNS, REQUIRED_COLUMNS, CardMapping
from ingestion.errors import IngestError

KST_DATETIME = pl.Datetime("us", "Asia/Seoul")
FOREIGN_AMOUNT = pl.Decimal(18, 3)
RECORD_TYPES = ["purchase", "cancelled_purchase", "refund"]

_INTEGER = r"^-?([0-9]{1,3}(,[0-9]{3})+|[0-9]{1,15})$"
_DECIMAL = r"^-?([0-9]{1,3}(,[0-9]{3})+|[0-9]{1,15})(\.[0-9]{1,3})?$"
_KST = ZoneInfo("Asia/Seoul")
_NOT_WON = "원 단위 정수가 아님"

SCHEMA = pa.DataFrameSchema(
    {
        "transacted_at": pa.Column(KST_DATETIME),
        "has_time": pa.Column(pl.Boolean),
        "merchant_name": pa.Column(pl.String, pa.Check.str_length(min_value=1)),
        "record_type": pa.Column(pl.String, pa.Check.isin(RECORD_TYPES)),
        "amount_krw": pa.Column(pl.Int64, nullable=True),
        "cancelled_amount_krw": pa.Column(pl.Int64, pa.Check.gt(0), nullable=True),
        "approval_number": pa.Column(pl.String, nullable=True),
        "installment_months": pa.Column(pl.Int32, pa.Check.ge(0), nullable=True),
        "card_label": pa.Column(pl.String, nullable=True),
        "merchant_category": pa.Column(pl.String, nullable=True),
        "foreign_amount": pa.Column(FOREIGN_AMOUNT, nullable=True),
        "currency": pa.Column(pl.String, nullable=True),
        "_source": pa.Column(pl.String),
        "_source_file": pa.Column(pl.String),
        "_source_file_hash": pa.Column(pl.String, pa.Check.str_length(64, 64)),
        "_source_row_number": pa.Column(pl.Int64, pa.Check.ge(1)),
        "_loaded_at": pa.Column(KST_DATETIME),
    },
    strict=True,
    ordered=True,
)


class _Problems:
    """줄 번호와 매핑의 컬럼 이름만 모은다. 같은 칸은 처음 이유만 남긴다."""

    def __init__(self) -> None:
        self._found: dict[tuple[int, str], str] = {}

    def add(self, frame: pl.DataFrame, bad: pl.Expr, column: str, reason: str) -> None:
        for line in frame.filter(bad.fill_null(False))["_line"].to_list():
            self._found.setdefault((line, column), reason)

    def messages(self, label: str) -> list[str]:
        return [
            f"{label}: {line}행 {column} - {reason}"
            for (line, column), reason in sorted(self._found.items())
        ]


def transform(table: CardTable, mapping: CardMapping, loaded_at: datetime) -> pl.DataFrame:
    """raw 표와 같은 모양의 데이터프레임을 만든다. 오류는 모아서 한 번에 낸다."""
    problems = _Problems()
    text = _text_frame(table, mapping)
    parsed = _parse_values(text, mapping, problems)
    # 시차를 생각해 하루는 봐준다. 미래 거래가 하나라도 있으면 자료가 멈춘 것을 알 수 없다.
    latest = loaded_at.astimezone(_KST).date() + timedelta(days=1)
    problems.add(
        parsed,
        pl.col("transacted_at").dt.date() > latest,
        ", ".join(mapping.datetime_columns),
        "미래 날짜",
    )
    typed = _classify(parsed, mapping, problems)
    messages = problems.messages(table.file.label)
    if messages:
        raise IngestError(messages)

    frame = typed.with_columns(
        pl.lit(mapping.has_time).alias("has_time"),
        pl.lit(table.file.source).alias("_source"),
        pl.lit(table.file.path.name).alias("_source_file"),
        pl.lit(table.sha256).alias("_source_file_hash"),
        pl.col("_line").alias("_source_row_number"),
        pl.lit(loaded_at).cast(KST_DATETIME).alias("_loaded_at"),
    ).select(list(SCHEMA.columns))
    try:
        SCHEMA.validate(frame, lazy=True)
    except SchemaErrors:
        # Pandera 오류에는 실패한 값이 들어갈 수 있다.
        raise IngestError(f"{table.file.label}: 변환 결과가 스키마와 맞지 않음") from None
    return frame


def _text_frame(table: CardTable, mapping: CardMapping) -> pl.DataFrame:
    """표준 이름의 문자열 컬럼. 매핑하지 않은 컬럼과 빈 값은 NULL이다."""
    names = (*REQUIRED_COLUMNS, *OPTIONAL_COLUMNS)
    data: dict[str, list[str | None]] = {
        name: [cells[mapping.columns[name]] or None for _, cells in table.rows]
        if name in mapping.columns
        else [None] * len(table.rows)
        for name in names
    }
    for at, column in enumerate(mapping.datetime_columns):
        data[f"_when_{at}"] = [cells[column] or None for _, cells in table.rows]
    schema: dict[str, pl.DataType | type[pl.DataType]] = dict.fromkeys(data, pl.String)
    lines = pl.Series("_line", [line for line, _ in table.rows], dtype=pl.Int64)
    return pl.DataFrame(data, schema=schema).with_columns(lines)


def _parse_values(text: pl.DataFrame, mapping: CardMapping, problems: _Problems) -> pl.DataFrame:
    columns = mapping.columns
    when_parts = [f"_when_{at}" for at in range(len(mapping.datetime_columns))]
    joined = pl.concat_str(when_parts, separator=" ")
    fmt = mapping.datetime_format
    if mapping.has_time:
        local = joined.str.to_datetime(fmt, time_unit="us", strict=False)
    else:
        local = joined.str.to_date(fmt, strict=False).cast(pl.Datetime("us"))
    # 되돌려 쓴 문자열이 같아야 한다. 자릿수가 다른 날짜를 받아들이지 않는다.
    local = pl.when(local.dt.strftime(fmt) == joined).then(local)

    parsed = text.with_columns(
        local.dt.replace_time_zone("Asia/Seoul", ambiguous="earliest", non_existent="null").alias(
            "transacted_at"
        ),
        # 해외 거래의 원화 0은 아직 환산되지 않은 것이다. 지출 0으로 확정하지 않는다.
        pl.when(~((_won("amount_krw") == 0) & (_foreign() != 0)).fill_null(False))
        .then(_won("amount_krw"))
        .alias("_amount"),
        _won("amount_krw").is_not_null().alias("_amount_ok"),
        _won("cancelled_amount").alias("_cancelled"),
        _foreign().alias("_foreign"),
        pl.when(pl.col("installment_months") == "일시불")
        .then(pl.lit("0"))
        .otherwise(pl.col("installment_months").str.extract(r"^([0-9]{1,2})(?:개월)?$", 1))
        .cast(pl.Int32, strict=False)
        .alias("_months"),
    )

    for part, column in zip(when_parts, mapping.datetime_columns, strict=True):
        problems.add(parsed, pl.col(part).is_null(), column, "값이 비어 있음")
    filled = pl.all_horizontal(pl.col(part).is_not_null() for part in when_parts)
    problems.add(
        parsed,
        filled & pl.col("transacted_at").is_null(),
        ", ".join(mapping.datetime_columns),
        "날짜 형식이 매핑과 다름",
    )
    problems.add(
        parsed, pl.col("merchant_name").is_null(), columns["merchant_name"], "값이 비어 있음"
    )
    for name, value, reason in (
        ("cancelled_amount", "_cancelled", _NOT_WON),
        ("foreign_amount", "_foreign", "소수 셋째 자리까지의 숫자가 아님"),
        ("installment_months", "_months", "할부 개월 수가 아님"),
    ):
        if name in columns:
            bad = pl.col(name).is_not_null() & pl.col(value).is_null()
            problems.add(parsed, bad, columns[name], reason)
    problems.add(
        parsed,
        pl.col("amount_krw").is_null()
        & (pl.col("foreign_amount").is_null() | pl.col("currency").is_null()),
        columns["amount_krw"],
        "값이 비어 있음",
    )
    problems.add(
        parsed,
        pl.col("amount_krw").is_not_null() & ~pl.col("_amount_ok"),
        columns["amount_krw"],
        _NOT_WON,
    )
    if "currency" in columns:
        problems.add(
            parsed,
            pl.col("_amount_ok") & pl.col("_amount").is_null() & pl.col("currency").is_null(),
            columns["currency"],
            "값이 비어 있음",
        )
    return parsed


def _foreign() -> pl.Expr:
    text = pl.col("foreign_amount")
    return (
        pl.when(text.str.contains(_DECIMAL))
        .then(text.str.replace_all(",", "", literal=True))
        .cast(FOREIGN_AMOUNT, strict=False)
    )


def _won(name: str) -> pl.Expr:
    # CP949의 원화 기호는 전각(U+FFE6)이다.
    cleaned = pl.col(name).str.replace(r"^[₩￦]", "").str.replace(r"원$", "").str.strip_chars()
    return (
        pl.when(cleaned.str.contains(_INTEGER))
        .then(cleaned.str.replace_all(",", "", literal=True))
        .cast(pl.Int64, strict=False)
    )


def _classify(parsed: pl.DataFrame, mapping: CardMapping, problems: _Problems) -> pl.DataFrame:
    """취소 방식에 따라 거래 종류를 정한다."""
    columns = mapping.columns
    signed_value = pl.coalesce(pl.col("_amount").cast(FOREIGN_AMOUNT), pl.col("_foreign"))
    negative = signed_value < 0
    if mapping.cancel_style == "signed":
        kind = pl.when(negative).then(pl.lit("refund")).otherwise(pl.lit("purchase"))
        frame = parsed.with_columns(pl.lit("approved").alias("_state"), kind.alias("record_type"))
    else:
        cancelled = "refund" if mapping.cancel_style == "separate" else "cancelled_purchase"
        frame = parsed.with_columns(
            pl.col("status")
            .fill_null("")
            .replace_strict(dict(mapping.status_values), default=None, return_dtype=pl.String)
            .alias("_state")
        ).with_columns(
            pl.when(pl.col("_state") == "cancelled")
            .then(pl.lit(cancelled))
            .otherwise(pl.lit("purchase"))
            .alias("record_type")
        )
        problems.add(
            frame, pl.col("_state").is_null(), columns["status"], "매핑에 정의하지 않은 상태값"
        )
        problems.add(
            frame,
            pl.col("_state").is_not_null() & negative & (pl.col("record_type") != "refund"),
            columns["amount_krw"],
            "이 취소 방식에서 나올 수 없는 음수 금액",
        )

    if "cancelled_amount" in columns:
        amount, cancelled_amount = pl.col("_amount"), pl.col("_cancelled")
        valid = (
            pl.when(pl.col("_state") == "partial")
            .then((cancelled_amount > 0) & (cancelled_amount < amount))
            .when(pl.col("_state") == "cancelled")
            # 환산되지 않은 해외 거래는 결제 금액이 NULL이고 취소 금액이 0으로 올 수 있다.
            .then(cancelled_amount.is_null() | (cancelled_amount == amount.fill_null(0)))
            .otherwise(cancelled_amount.is_null() | (cancelled_amount == 0))
        )
        problems.add(
            frame,
            pl.col("_state").is_not_null() & ~valid.fill_null(False),
            columns["cancelled_amount"],
            "취소 금액이 상태나 결제 금액과 맞지 않음",
        )
    return frame.select(
        "_line",
        "transacted_at",
        "merchant_name",
        "record_type",
        pl.col("_amount").alias("amount_krw"),
        pl.when(pl.col("_state") == "partial")
        .then(pl.col("_cancelled"))
        .alias("cancelled_amount_krw"),
        "approval_number",
        pl.col("_months").alias("installment_months"),
        "card_label",
        "merchant_category",
        pl.col("_foreign").alias("foreign_amount"),
        "currency",
    )
