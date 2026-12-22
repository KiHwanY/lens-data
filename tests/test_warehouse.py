"""Polars → DuckDB 적재 테스트. 가짜 픽스처와 임시 DB만 쓴다."""

import hashlib
import shutil
import time
import traceback
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import duckdb
import pandera.polars as pa
import polars as pl
import pytest
from pandera.errors import SchemaErrors

from ingestion import warehouse

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE = FIXTURES / "sample_transactions.csv"
INVALID = FIXTURES / "sample_transactions_invalid.csv"

KST = ZoneInfo("Asia/Seoul")
KST_DATETIME = pl.Datetime("us", "Asia/Seoul")
FIRST_LOAD = datetime(2026, 2, 1, 9, 0, tzinfo=KST)
SECOND_LOAD = datetime(2026, 2, 2, 9, 0, tzinfo=KST)
KEY = ("_source_file_hash", "_source_row_number")

SCHEMA = pa.DataFrameSchema(
    {
        "transacted_at": pa.Column(KST_DATETIME),
        "merchant_name": pa.Column(pl.String),
        "amount_krw": pa.Column(pl.Int64),
        "_source": pa.Column(pl.String, pa.Check.isin(["sample"])),
        "_source_file": pa.Column(pl.String),
        "_source_file_hash": pa.Column(pl.String, pa.Check.str_length(64, 64)),
        "_source_row_number": pa.Column(pl.Int64, pa.Check.ge(1)),
        "_loaded_at": pa.Column(KST_DATETIME),
    },
    strict=True,
)

EXPECTED_TYPES = {
    "transacted_at": "TIMESTAMP WITH TIME ZONE",
    "merchant_name": "VARCHAR",
    "amount_krw": "BIGINT",
    "_source": "VARCHAR",
    "_source_file": "VARCHAR",
    "_source_file_hash": "VARCHAR",
    "_source_row_number": "BIGINT",
    "_loaded_at": "TIMESTAMP WITH TIME ZONE",
}


class SampleFormatError(ValueError):
    """샘플 파일 형식 오류. 위치만 알리고 값은 담지 않는다."""


def read_sample(path: Path, loaded_at: datetime) -> pl.DataFrame:
    frame = pl.read_csv(path, infer_schema=False).select(
        pl.col("거래일시")
        .str.to_datetime("%Y-%m-%d %H:%M:%S", time_unit="us", strict=False)
        .dt.replace_time_zone("Asia/Seoul")
        .alias("transacted_at"),
        pl.col("가맹점").alias("merchant_name"),
        pl.col("금액").cast(pl.Int64, strict=False).alias("amount_krw"),
        pl.lit("sample").alias("_source"),
        pl.lit(path.name).alias("_source_file"),
        pl.lit(hashlib.sha256(path.read_bytes()).hexdigest()).alias("_source_file_hash"),
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).alias("_source_row_number"),
        pl.lit(loaded_at).cast(KST_DATETIME).alias("_loaded_at"),
    )
    try:
        SCHEMA.validate(frame, lazy=True)
    except SchemaErrors:
        # Pandera 오류에는 실패한 값이 들어갈 수 있어 위치만 다시 구한다.
        places = [
            f"{column} {row}행"
            for column in frame.columns
            for row in frame.filter(pl.col(column).is_null())["_source_row_number"]
        ]
        raise SampleFormatError(f"{path.name}: {', '.join(places) or '스키마 불일치'}") from None
    return frame


def load(con: duckdb.DuckDBPyConnection, frame: pl.DataFrame) -> int:
    return warehouse.load_idempotent(con, frame, schema="raw", table="sample_transactions", key=KEY)


def stored(con: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    frame: pl.DataFrame = con.sql(
        "SELECT * FROM raw.sample_transactions ORDER BY _source_row_number"
    ).pl()
    return frame


@pytest.fixture
def con(tmp_path: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    connection = warehouse.connect(tmp_path / "warehouse" / "test.duckdb")
    connection.execute("CREATE SCHEMA raw")
    connection.execute(
        """
        CREATE TABLE raw.sample_transactions (
            transacted_at TIMESTAMPTZ NOT NULL,
            merchant_name VARCHAR NOT NULL,
            amount_krw BIGINT NOT NULL,
            _source VARCHAR NOT NULL,
            _source_file VARCHAR NOT NULL,
            _source_file_hash VARCHAR,
            _source_row_number BIGINT,
            _loaded_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (_source_file_hash, _source_row_number)
        )
        """
    )
    yield connection
    connection.close()


def test_first_load_inserts_every_row(con: duckdb.DuckDBPyConnection) -> None:
    assert load(con, read_sample(SAMPLE, FIRST_LOAD)) == 5
    assert stored(con).height == 5


def test_reloading_same_file_changes_nothing(con: duckdb.DuckDBPyConnection) -> None:
    load(con, read_sample(SAMPLE, FIRST_LOAD))
    before = stored(con)

    assert load(con, read_sample(SAMPLE, SECOND_LOAD)) == 0

    assert stored(con).equals(before)
    assert before["_loaded_at"].unique().to_list() == [FIRST_LOAD]


def test_renamed_copy_is_not_loaded_again(con: duckdb.DuckDBPyConnection, tmp_path: Path) -> None:
    load(con, read_sample(SAMPLE, FIRST_LOAD))
    renamed = tmp_path / "renamed.csv"
    shutil.copyfile(SAMPLE, renamed)

    assert load(con, read_sample(renamed, SECOND_LOAD)) == 0
    assert stored(con).height == 5


def test_types_and_values_survive_round_trip(con: duckdb.DuckDBPyConnection) -> None:
    frame = read_sample(SAMPLE, FIRST_LOAD)
    load(con, frame)

    described = con.execute("DESCRIBE raw.sample_transactions").fetchall()
    assert {row[0]: row[1] for row in described} == EXPECTED_TYPES
    assert stored(con).equals(frame)
    assert stored(con)["amount_krw"].sum() == 22_700


@pytest.mark.parametrize("process_tz", ["UTC", "America/New_York", "Asia/Seoul"])
def test_dates_stay_in_kst_regardless_of_process_timezone(
    process_tz: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patch:
        patch.setenv("TZ", process_tz)
        time.tzset()
        connection = warehouse.connect(tmp_path / "tz.duckdb")
        try:
            frame = read_sample(SAMPLE, FIRST_LOAD)
            connection.register("sample", frame)
            row = connection.execute(
                "SELECT CAST(transacted_at AS DATE) FROM sample WHERE merchant_name = '없는편의점'"
            ).fetchone()
        finally:
            connection.close()
    time.tzset()

    assert row == (date(2026, 1, 7),)


def test_invalid_file_fails_without_partial_load_or_value_leak(
    con: duckdb.DuckDBPyConnection,
) -> None:
    with pytest.raises(SampleFormatError) as caught:
        load(con, read_sample(INVALID, FIRST_LOAD))

    message = str(caught.value)
    assert message == "sample_transactions_invalid.csv: amount_krw 2행"
    assert "금액아님" not in message
    assert stored(con).height == 0


def test_database_error_rolls_back_and_hides_values(con: duckdb.DuckDBPyConnection) -> None:
    frame = read_sample(SAMPLE, FIRST_LOAD).with_columns(
        pl.when(pl.col("_source_row_number") == 5)
        .then(None)
        .otherwise(pl.col("merchant_name"))
        .alias("merchant_name")
    )

    with pytest.raises(warehouse.LoadError) as caught:
        load(con, frame)

    assert str(caught.value) == "raw.sample_transactions 적재 실패 (ConstraintException)"
    assert stored(con).height == 0
    # 실패 뒤에도 같은 연결로 다시 적재할 수 있어야 한다.
    assert load(con, read_sample(SAMPLE, FIRST_LOAD)) == 5


class RacingConnection:
    """COMMIT 직전에 다른 커서가 같은 키를 먼저 커밋하게 하는 연결."""

    def __init__(self, con: duckdb.DuckDBPyConnection, frame: pl.DataFrame) -> None:
        self._con = con
        self._frame = frame

    def execute(self, query: str) -> duckdb.DuckDBPyConnection:
        if query == "COMMIT":
            rival = self._con.cursor()
            rival.register("rival", self._frame)
            rival.execute("INSERT INTO raw.sample_transactions BY NAME SELECT * FROM rival")
            rival.close()
        return self._con.execute(query)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


def test_commit_conflict_hides_values(con: duckdb.DuckDBPyConnection) -> None:
    frame = read_sample(SAMPLE, FIRST_LOAD)
    racing = cast(duckdb.DuckDBPyConnection, RacingConnection(con, frame))

    with pytest.raises(warehouse.LoadError) as caught:
        load(racing, frame)

    printed = "".join(traceback.format_exception(caught.value))
    assert frame["_source_file_hash"][0] not in printed
    # 먼저 커밋한 쪽의 5행만 남고, 같은 연결을 계속 쓸 수 있다.
    assert stored(con).height == 5
    assert load(con, frame) == 0


def test_null_key_is_rejected(con: duckdb.DuckDBPyConnection) -> None:
    frame = read_sample(SAMPLE, FIRST_LOAD).with_columns(
        pl.lit(None, dtype=pl.String).alias("_source_file_hash")
    )

    with pytest.raises(warehouse.LoadError, match="키에 NULL: _source_file_hash"):
        load(con, frame)

    assert stored(con).height == 0


def test_target_without_key_constraint_is_rejected(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE TABLE raw.no_key AS SELECT * FROM raw.sample_transactions")

    with pytest.raises(warehouse.LoadError):
        warehouse.load_idempotent(
            con, read_sample(SAMPLE, FIRST_LOAD), schema="raw", table="no_key", key=KEY
        )


def test_warehouse_path_uses_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(warehouse.DUCKDB_PATH_ENV, raising=False)
    root = Path(__file__).resolve().parent.parent
    assert warehouse.warehouse_path() == root / "data" / "warehouse" / "lens.duckdb"

    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "other.duckdb"))
    assert warehouse.warehouse_path() == tmp_path / "other.duckdb"


@pytest.mark.parametrize("value", ["", "relative/lens.duckdb"])
def test_warehouse_path_rejects_non_absolute(value: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, value)
    with pytest.raises(ValueError, match="절대 경로"):
        warehouse.warehouse_path()


def test_read_only_connection_rejects_writes(tmp_path: Path) -> None:
    path = tmp_path / "ro.duckdb"
    warehouse.connect(path).close()
    connection = warehouse.connect(path, read_only=True)
    try:
        with pytest.raises(duckdb.Error):
            connection.execute("CREATE TABLE t (i INTEGER)")
    finally:
        connection.close()
