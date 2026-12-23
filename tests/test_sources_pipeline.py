"""카드 외 소스의 수집부터 mart까지. 가짜 픽스처와 임시 DB만 쓴다."""

import os
import shutil
import subprocess
import sys
import zipfile
from datetime import date
from pathlib import Path

import pytest

from ingestion import warehouse
from ingestion.__main__ import main

REPO = warehouse.REPO_ROOT
FIXTURES = REPO / "tests" / "fixtures"
WORKOUTS = (
    "SELECT workout_date, activity, session_count, duration_seconds, distance_m, duplicate_count "
    "FROM marts.fct_workout_daily ORDER BY 1, 2"
)
BOOKS = (
    "SELECT finished_date, books_finished, pages_finished, pages_unknown_count "
    "FROM marts.fct_reading_daily ORDER BY 1"
)


@pytest.fixture
def raw(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "db" / "lens.duckdb"))
    monkeypatch.chdir(tmp_path)
    shutil.copytree(FIXTURES / "raw", tmp_path / "raw")
    monkeypatch.setenv("LENS_OFFLINE", "1")
    (tmp_path / "inbox").mkdir()
    return tmp_path / "raw"


def ingest(raw: Path) -> None:
    card = ["card", "--raw-dir", str(raw), "--mapping-dir", str(FIXTURES / "card_mappings")]
    assert main(card) == 0
    assert main(["workout", "--raw-dir", str(raw), "--inbox-dir", str(raw.parent / "inbox")]) == 0
    for source in ("reading", "weather", "fx"):
        assert main([source, "--raw-dir", str(raw)]) == 0


def build(work: Path) -> str:
    result = subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            *("--no-use-colors", "build"),
            *("--project-dir", str(REPO / "transform"), "--profiles-dir", str(REPO / "transform")),
        ],
        cwd=REPO,
        env={
            **os.environ,
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_LOG_PATH": str(work / "logs"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    return result.stdout


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def add_responses(raw: Path) -> None:
    (raw / "weather/open_meteo").mkdir(parents=True)
    (raw / "fx/ecb").mkdir(parents=True)
    shutil.copy(FIXTURES / "api/weather.json", raw / "weather/open_meteo" / "20261219T000000Z.json")
    with zipfile.ZipFile(raw / "fx/ecb/20261219T000000Z.zip", "w") as archive:
        archive.write(FIXTURES / "api/eurofxref-hist.csv", "eurofxref-hist.csv")


ESTIMATES = (
    "SELECT sum(spend_krw), sum(unconverted_count), sum(estimated_krw), sum(unestimated_count)"
)


def test_marts_match_hand_calculation_and_hide_values(raw: Path, tmp_path: Path) -> None:
    with zipfile.ZipFile(tmp_path / "inbox" / "export.zip", "w") as archive:
        archive.write(FIXTURES / "health" / "export.xml", "export.xml")
    add_responses(raw)
    ingest(raw)
    output = build(tmp_path)
    assert "PASS=145 WARN=0 ERROR=0 SKIP=0" in output
    # 손으로 더한 값 (docs/stages/stage-4.md)
    assert query(WORKOUTS) == [
        (date(2026, 1, 5), "근력", 1, 2_700, None, 0),
        (date(2026, 1, 5), "달리기", 1, 1_800, 5_000, 0),
        (date(2026, 1, 7), "달리기", 1, 2_520, 6_500, 1),
        (date(2026, 1, 10), "걷기", 1, 3_600, 4_200, 0),
        (date(2026, 2, 1), "자전거", 1, 5_430, 25_125, 0),
    ]
    assert query(BOOKS) == [(date(2026, 1, 10), 2, 320, 1), (date(2026, 2, 20), 1, 320, 0)]
    assert query(
        "SELECT count(*), sum(is_duplicate::INT) FROM intermediate.int_workout__sessions"
    ) == [(6, 1)]

    assert query(
        "SELECT is_wet, count(*), sum(session_count), sum(duration_seconds) "
        "FROM marts.fct_workout_weather_daily GROUP BY 1 ORDER BY 1 NULLS LAST"
    ) == [(False, 25, 2, 6_120), (True, 2, 2, 4_500), (None, 1, 1, 5_430)]
    # 쉰 날의 거리는 NULL이 아니라 0이다.
    assert query(
        "SELECT count(*) FILTER (WHERE distance_m IS NULL), "
        "count(*) FILTER (WHERE distance_m = 0), sum(distance_m), count(_weather_source) "
        "FROM marts.fct_workout_weather_daily"
    ) == [(0, 24, 40_825, 27)]
    for mart in ("fct_card_spending_monthly", "fct_card_spending_by_category_monthly"):
        assert query(f"{ESTIMATES} FROM marts.{mart}") == [(550_900, 1, 100_000, 0)]
    assert query(
        "SELECT transacted_date, estimated_krw, estimate_rate_date "
        "FROM intermediate.int_card__transactions_converted WHERE estimated_krw IS NOT NULL"
    ) == [(date(2026, 2, 15), 100_000, date(2026, 2, 13))]
    assert query("SELECT count(*) FROM staging.stg_fx__rates_daily") == [(19,)]

    columns = query(
        "SELECT schema_name, table_name, column_name FROM duckdb_columns() "
        "WHERE NOT internal AND data_type = 'VARCHAR'"
    )
    values = {
        (schema, value)
        for schema, table, column in columns
        for (value,) in query(f'SELECT DISTINCT "{column}" FROM "{schema}"."{table}"')
    }
    text = str(values) + output + (tmp_path / "logs" / "dbt.log").read_text(encoding="utf-8")
    # '김가짜'와 '7777777'은 카드 픽스처에도 있어 test_workout.py에서 확인한다.
    for secret in ("1900-01-02", "가짜혈액형", "Apple Watch", "가짜러닝앱"):
        assert secret not in text
    # 제목은 staging까지만 있다.
    assert {schema for schema, value in values if value == "가짜 소설"} == {"raw", "staging"}


def test_sources_without_data_do_not_break_the_build(raw: Path, tmp_path: Path) -> None:
    shutil.rmtree(raw / "reading")
    ingest(raw)
    assert "PASS=145 WARN=0 ERROR=0 SKIP=0" in build(tmp_path)
    assert query(WORKOUTS) == []
    assert query(BOOKS) == []
    assert query("SELECT * FROM marts.fct_workout_weather_daily") == []
    assert query(f"{ESTIMATES} FROM marts.fct_card_spending_monthly") == [(550_900, 1, 0, 1)]
