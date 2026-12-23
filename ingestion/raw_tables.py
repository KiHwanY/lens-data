"""raw 표의 정의. 어느 소스를 수집하든 모든 표를 만들어 dbt가 빈 소스에서도 성공하게 한다."""

import duckdb

from ingestion import warehouse
from ingestion.errors import DatabaseBusyError, IngestError

CARD_TRANSACTIONS = """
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

CARD_CATEGORY_RULES = """
CREATE TABLE IF NOT EXISTS raw.card_category_rules (
    match_type VARCHAR NOT NULL CHECK (match_type IN ('exact', 'contains', 'industry')),
    pattern VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _source_row_number BIGINT NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""

WORKOUT_SESSIONS = """
CREATE TABLE IF NOT EXISTS raw.workout_sessions (
    activity_type VARCHAR NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ NOT NULL,
    duration_seconds INTEGER NOT NULL,
    distance_m INTEGER,
    recorder_key VARCHAR NOT NULL,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""

READING_BOOKS = """
CREATE TABLE IF NOT EXISTS raw.reading_books (
    title VARCHAR NOT NULL,
    started_on DATE,
    finished_on DATE,
    pages INTEGER,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _source_row_number BIGINT NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""

WEATHER_DAILY = """
CREATE TABLE IF NOT EXISTS raw.weather_daily (
    weather_date DATE NOT NULL,
    temperature_mean_c DECIMAL(6, 2),
    temperature_max_c DECIMAL(6, 2),
    temperature_min_c DECIMAL(6, 2),
    precipitation_mm DECIMAL(6, 2),
    snowfall_cm DECIMAL(6, 2),
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""

FX_RATES_DAILY = """
CREATE TABLE IF NOT EXISTS raw.fx_rates_daily (
    rate_date DATE NOT NULL,
    currency VARCHAR NOT NULL,
    units_per_eur DECIMAL(18, 6) NOT NULL,
    _source VARCHAR NOT NULL,
    _source_file VARCHAR NOT NULL,
    _source_file_hash VARCHAR NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL
)
"""

ALL_TABLES = (
    CARD_TRANSACTIONS,
    CARD_CATEGORY_RULES,
    WORKOUT_SESSIONS,
    READING_BOOKS,
    WEATHER_DAILY,
    FX_RATES_DAILY,
)


def open_raw() -> duckdb.DuckDBPyConnection:
    """쓰기로 DB를 열고 raw 표를 모두 준비한다."""
    try:
        con = warehouse.connect()
    except ValueError as error:
        raise IngestError(str(error)) from None
    except (duckdb.Error, OSError):
        raise DatabaseBusyError("DB를 열 수 없음. 다른 프로그램이 사용 중일 수 있음") from None
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        for statement in ALL_TABLES:
            con.execute(statement)
    except duckdb.Error as error:
        con.close()
        raise IngestError(f"DB 작업 실패 ({type(error).__name__})") from None
    return con
