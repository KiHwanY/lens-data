"""주간 리포트의 값, 화면, 저장. 가짜 픽스처를 한 번 build한 DB를 함께 쓴다."""

import csv
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path

import duckdb
import pytest

from ingestion import warehouse
from ingestion.__main__ import main as ingest
from ingestion.errors import DatabaseBusyError
from reports import page, weekly
from reports.__main__ import main
from reports.weekly import BigDay, Books, CategoryRow, Exercise, ReportError, Spending, WeatherSide

REPO = warehouse.REPO_ROOT
FIXTURES = REPO / "tests" / "fixtures"
EMPTY_MARTS = """
CREATE SCHEMA marts;
CREATE TABLE marts.fct_card_spending_daily (
    transacted_date DATE, _source VARCHAR, category VARCHAR, spend_krw BIGINT,
    unconverted_count BIGINT, estimated_krw BIGINT, unestimated_count BIGINT,
    _loaded_at TIMESTAMPTZ
);
CREATE TABLE marts.fct_workout_daily (
    workout_date DATE, activity VARCHAR, session_count BIGINT, duration_seconds BIGINT,
    distance_m BIGINT, _loaded_at TIMESTAMPTZ
);
CREATE TABLE marts.fct_workout_weather_daily (
    workout_date DATE, session_count BIGINT, duration_seconds BIGINT, distance_m BIGINT,
    is_wet BOOLEAN
);
CREATE TABLE marts.fct_reading_daily (
    finished_date DATE, books_finished BIGINT, pages_finished BIGINT,
    pages_unknown_count BIGINT, _loaded_at TIMESTAMPTZ
);
CREATE TABLE marts.fct_api_freshness (
    _source VARCHAR, last_date DATE, _loaded_at TIMESTAMPTZ
);
"""


def build_warehouse(work: Path, cards: Path, mappings: Path, *, everything: bool) -> Path:
    """수집하고 build한 DB의 경로. dbt가 느려 모듈에서 한 번만 만든다."""
    raw, inbox = work / "raw", work / "inbox"
    shutil.copytree(cards, raw)
    inbox.mkdir()
    (raw / "fx/ecb").mkdir(parents=True)
    with zipfile.ZipFile(raw / "fx/ecb/20261219T000000Z.zip", "w") as archive:
        archive.write(FIXTURES / "api/eurofxref-hist.csv", "eurofxref-hist.csv")
    if everything:
        (raw / "weather/open_meteo").mkdir(parents=True)
        shutil.copy(FIXTURES / "api/weather.json", raw / "weather/open_meteo/20261219T000000Z.json")
        with zipfile.ZipFile(inbox / "export.zip", "w") as archive:
            archive.write(FIXTURES / "health/export.xml", "export.xml")
    database = work / "lens.duckdb"
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(warehouse.DUCKDB_PATH_ENV, str(database))
        patch.setenv("LENS_OFFLINE", "1")
        patch.delenv("LENS_WEATHER_LOCATION", raising=False)
        patch.chdir(work)
        folder = ["--raw-dir", str(raw)]
        assert ingest(["card", *folder, "--mapping-dir", str(mappings)]) == 0
        assert ingest(["workout", *folder, "--inbox-dir", str(inbox)]) == 0
        for source in ("reading", "weather", "fx"):
            assert ingest([source, *folder]) == 0
        subprocess.run(
            [
                str(Path(sys.executable).parent / "dbt"),
                "build",
                *("--project-dir", str(REPO / "transform")),
                *("--profiles-dir", str(REPO / "transform")),
            ],
            cwd=REPO,
            env={
                **os.environ,
                "DBT_TARGET_PATH": str(work / "target"),
                "DBT_LOG_PATH": str(work / "logs"),
            },
            check=True,
            capture_output=True,
        )
    return database


@pytest.fixture(scope="module")
def full(tmp_path_factory: pytest.TempPathFactory) -> Path:
    work = tmp_path_factory.mktemp("full")
    return build_warehouse(work, FIXTURES / "raw", FIXTURES / "card_mappings", everything=True)


@pytest.fixture(scope="module")
def sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    work = tmp_path_factory.mktemp("sample")
    return build_warehouse(work, FIXTURES / "sample", REPO / "ingestion/cards", everything=False)


@pytest.fixture
def made(full: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """전체 픽스처의 DB를 쓴다."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(full))
    return full


@pytest.fixture
def marts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[duckdb.DuckDBPyConnection]:
    """비어 있는 표. 테스트가 행을 넣고 닫은 뒤 리포트를 만든다."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "small.duckdb"))
    con = warehouse.connect()
    con.execute(EMPTY_MARTS)
    yield con
    con.close()


def plain(html: str) -> str:
    """태그를 뺀 화면의 글자. 공백은 하나로 줄인다."""
    body = html.split("</style>")[1]
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", body))


def test_week_with_estimate_matches_hand_calculation(made: Path) -> None:
    """손으로 계산한 값은 docs/stages/stage-5.md 에 있다."""
    report = weekly.build(date(2026, 2, 9))
    assert report.sunday == date(2026, 2, 15)
    assert report.spending == Spending(95_400, 100_000, 1, 0)
    assert [(week, item and item.krw) for week, item in report.card_weeks] == [
        (date(2026, 1, 5), 32_500),
        (date(2026, 1, 12), 325_000),
        (date(2026, 1, 19), 50_000),
        (date(2026, 1, 26), 69_000),
        (date(2026, 2, 2), -105_500),
        (date(2026, 2, 9), 95_400),
    ]
    assert report.average == 84_625
    assert [
        (row.name, row.spending.krw, row.average, row.spending.estimated_krw)
        for row in report.categories
    ] == [
        ("외식", 80_000, 0, 0),
        ("쇼핑", 15_400, 75_000, 0),
        ("문화·여가", 0, 6_250, 0),
        ("카페·간식", 0, 3_375, 0),
        ("여행", 0, 0, 100_000),
    ]
    assert [(card.name, card.last) for card in report.late_cards] == [
        ("카드 fake_b", date(2026, 1, 22))
    ]
    assert report.exercise is None
    assert report.workout_range == (date(2026, 1, 5), date(2026, 2, 1))
    assert report.books_week == Books(0, 0, 0)
    assert report.books_year == Books(2, 320, 1)
    # 대상 주 뒤의 기록도 기준일에는 보인다.
    assert [(item.name, item.last) for item in report.freshness] == [
        ("카드 fake_a", date(2026, 2, 28)),
        ("카드 fake_b", date(2026, 1, 22)),
        ("카드 fake_c", date(2026, 2, 20)),
        ("운동", date(2026, 2, 1)),
        ("독서", date(2026, 2, 20)),
        ("날씨", date(2026, 1, 31)),
        ("환율", date(2026, 12, 18)),
    ]
    text = plain(page.render(report))
    for expected in (
        "2026년 2월 9일(월) ~ 2026년 2월 15일(일)",
        "95,400원 + 추정 100,000원 (1건)",
        "84,625원",
        "지출에 들어 있지 않으며 청구액과 다릅니다",
        "-105,500원",
        "카드 fake_b: 마지막 거래가 1월 22일입니다",
        "마지막 운동 2월 1일",
        "끝낸 책 없음",
        "2권, 320쪽 (쪽수를 모르는 책 1권 제외)",
    ):
        assert expected in text
    # 실제와 추정을 더한 값은 어디에도 없다.
    assert "195,400" not in text


def test_week_with_workout_matches_hand_calculation(made: Path) -> None:
    report = weekly.build(date(2026, 1, 26))
    assert report.spending == Spending(69_000)
    assert report.average == 135_833
    assert [(row.name, row.spending.krw) for row in report.categories][:2] == [
        ("교통·차량", 60_000),
        ("카페·간식", 9_000),
    ]
    assert report.workout_weeks == [
        (date(2026, 1, 5), Exercise(4, 10_620, 15_700)),
        (date(2026, 1, 12), Exercise(0, 0, None)),
        (date(2026, 1, 19), Exercise(0, 0, None)),
        (date(2026, 1, 26), Exercise(1, 5_430, 25_125)),
    ]
    assert report.activities == [("자전거", Exercise(1, 5_430, 25_125))]
    assert report.weather.wet == WeatherSide(2, 1, 4_500)
    assert report.weather.dry == WeatherSide(25, 2, 6_120)
    assert report.weather.unknown_days == 1
    text = plain(page.render(report))
    for expected in (
        "이 주: 1회, 1시간 31분, 25.1km",
        "4회 2시간 57분 15.7km",
        "비나 눈이 온 날 2일 1일 (50%) 38분",
        "오지 않은 날 25일 2일 (8%) 4분",
        "비교하기 어렵습니다",
        "날씨 때문이라는 뜻은 아닙니다",
        "날씨를 모르는 1일은 뺐습니다",
        "Weather data by Open-Meteo.com",
    ):
        assert expected in text


def test_week_with_book_matches_hand_calculation(made: Path) -> None:
    report = weekly.build(date(2026, 2, 16))
    assert (report.spending, report.average) == (Spending(80_000), 27_225)
    assert report.books_week == Books(1, 320, 0)
    assert report.books_year == Books(3, 640, 1)


def test_unclassified_is_last_even_when_only_estimated(
    sample: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(sample))
    report = weekly.build(date(2026, 12, 14))
    assert report.spending == Spending(-32_500, 150_000, 1, 0)
    assert report.average == 222_625
    assert dict(report.card_weeks)[date(2026, 10, 5)] is None
    assert [(row.name, row.spending.krw) for row in report.categories if row.spending.krw] == [
        ("마트·편의점", 33_800),
        ("문화·여가", 26_200),
        ("의료·건강", 5_600),
        ("교통·차량", 1_900),
        ("여행", -100_000),
    ]
    last = report.categories[-1]
    assert (last.name, last.spending, last.average) == (
        "미분류",
        Spending(0, 150_000, 1, 0),
        8_038,
    )
    text = plain(page.render(report))
    assert "10월 5일 내역 없음" in text
    assert "미분류는 분류 규칙을 더하면 나뉩니다" in text
    assert "운동 기록이 없습니다" in text
    assert "독서 기록이 없습니다" in text


@pytest.mark.parametrize(
    ("monday", "cards", "feeds"),
    [
        (date(2026, 1, 26), ["카드 fake_b"], []),
        (date(2026, 2, 2), ["카드 fake_b"], []),
        (date(2026, 2, 9), ["카드 fake_b"], ["날씨"]),
        (date(2026, 4, 13), ["카드 fake_a", "카드 fake_c"], ["날씨"]),
        (date(2026, 4, 20), ["카드 fake_a", "카드 fake_c"], []),
    ],
)
def test_late_sources_match_hand_calculation(
    made: Path, monday: date, cards: list[str], feeds: list[str]
) -> None:
    """손으로 계산한 값은 docs/stages/stage-6.md 에 있다."""
    report = weekly.build(monday)
    assert [item.name for item in report.late_cards] == cards
    assert [item.name for item in report.late_feeds] == feeds
    assert report.big_days == []
    text = plain(page.render(report))
    assert ("날씨: 1월 31일까지만 있습니다" in text) == bool(feeds)
    assert ("새 자료를 받지 못하고 있습니다" in text) == bool(feeds)


def test_big_day_matches_hand_calculation(sample: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(sample))
    found = {}
    for week in range(12):
        monday = date(2026, 9, 28) + week * weekly._WEEK
        report = weekly.build(monday)
        assert report.late_feeds == []
        if report.big_days:
            found[monday] = report.big_days
    trip = BigDay("여행", date(2026, 12, 12), 300_000, None)
    assert found == {date(2026, 12, 7): [trip]}
    text = plain(page.render(weekly.build(date(2026, 12, 7))))
    assert "여행 300,000원 (12월 12일). 앞의 11주 내역에는 이 카테고리의 지출이 없습니다" in text
    # 자료가 적어도 판단하게 하면 나머지 두 번도 나온다.
    monkeypatch.setattr(weekly, "BIG_DAY_WEEKS", 0)
    assert weekly.build(date(2026, 11, 2)).big_days == [
        BigDay("마트·편의점", date(2026, 11, 5), 121_400, 72_200)
    ]
    assert weekly.build(date(2026, 10, 12)).big_days == [
        BigDay("쇼핑", date(2026, 10, 17), 1_290_000, None)
    ]
    assert weekly.build(date(2026, 11, 23)).big_days == []


def add_weeks(con: duckdb.DuckDBPyConnection, count: int, krw: int) -> None:
    """2026-02-09 주의 앞 ``count`` 주에 하루씩 넣는다."""
    for week in range(1, count + 1):
        add_card(con, str(date(2026, 2, 9) - week * weekly._WEEK), "fake_a", krw, 0, 0, 0)


@pytest.mark.parametrize(
    ("weeks", "before", "amounts", "expected"),
    [
        (8, 50_000, [100_000], (100_000, 50_000)),
        (7, 50_000, [100_000], None),
        (8, 50_000, [99_999], None),
        (8, 100_000, [100_000], None),
        # 같은 날이면 두 카드를 더한다.
        (8, 50_000, [60_000, 40_000], (100_000, 50_000)),
        # 대상 주가 아니라 13주 앞의 기록은 세지 않는다.
        (12, 50_000, [120_000], (120_000, 50_000)),
        (8, -5_000, [100_000], (100_000, -5_000)),
    ],
)
def test_big_day_boundaries(
    marts: duckdb.DuckDBPyConnection,
    weeks: int,
    before: int,
    amounts: list[int],
    expected: tuple[int, int] | None,
) -> None:
    add_weeks(marts, weeks, before)
    if weeks == 12:
        marts.execute(
            "UPDATE marts.fct_card_spending_daily SET spend_krw = 900000 "
            "WHERE transacted_date = '2025-11-17'"
        )
    for index, amount in enumerate(amounts):
        add_card(marts, "2026-02-15", f"card_{index}", amount, 0, 0, 0)
    add_card(marts, "2026-02-16", "fake_a", 5_000_000, 0, 0, 0)
    marts.close()
    report = weekly.build(date(2026, 2, 9))
    assert [(big.krw, big.previous) for big in report.big_days] == ([expected] if expected else [])
    text = plain(page.render(report))
    assert ("평소보다 큰 지출" in text) == bool(expected)
    assert ("그전 최고는" in text) == bool(expected and expected[1] > 0)


def test_big_days_are_one_per_category_in_order(marts: duckdb.DuckDBPyConnection) -> None:
    add_weeks(marts, 8, 10_000)
    for day, category, krw in (
        ("2026-02-10", "외식", 200_000),
        ("2026-02-09", "외식", 200_000),
        ("2026-02-11", "외식", 150_000),
        ("2026-02-11", "쇼핑", 300_000),
        ("2026-02-12", "문화·여가", 200_000),
    ):
        marts.execute(
            "INSERT INTO marts.fct_card_spending_daily VALUES (?, 'fake_a', ?, ?, 0, 0, 0, now())",
            [day, category, krw],
        )
    marts.close()
    assert weekly.build(date(2026, 2, 9)).big_days == [
        BigDay("쇼핑", date(2026, 2, 11), 300_000, None),
        BigDay("문화·여가", date(2026, 2, 12), 200_000, None),
        BigDay("외식", date(2026, 2, 9), 200_000, 10_000),
    ]


def test_big_day_is_shown_even_when_it_was_refunded(marts: duckdb.DuckDBPyConnection) -> None:
    add_weeks(marts, 8, 0)
    add_card(marts, "2026-02-10", "fake_a", 200_000, 0, 0, 0)
    add_card(marts, "2026-02-12", "fake_a", -200_000, 0, 0, 0)
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    assert "표시할 지출이 없습니다" in text
    assert "외식 200,000원 (2월 10일)" in text


@pytest.mark.parametrize(("last", "late"), [("2026-02-05", False), ("2026-02-04", True)])
def test_feed_is_late_after_ten_days(
    marts: duckdb.DuckDBPyConnection, last: str, late: bool
) -> None:
    marts.execute("INSERT INTO marts.fct_api_freshness VALUES ('ecb', ?, now())", [last])
    marts.close()
    report = weekly.build(date(2026, 2, 9))
    assert [item.name for item in report.late_feeds] == (["환율"] if late else [])
    text = plain(page.render(report))
    assert ("확인할 것" in text) == late
    # 카드가 없으면 파일을 넣으라고 하지 않는다.
    assert "새 파일을 넣고" not in text


def test_only_the_latest_report_tells_the_next_date(made: Path, report_folder: Path) -> None:
    latest = plain(page.write_latest().read_text(encoding="utf-8"))
    following = weekly.last_finished_monday() + 2 * weekly._WEEK
    assert f"다음 리포트는 {page.full_day(following)}에 나옵니다" in latest
    old = page.write_week(date(2026, 2, 9)).read_text(encoding="utf-8")
    assert "다음 리포트는" not in old


def add_card(con: duckdb.DuckDBPyConnection, day: str, source: str, *amounts: int) -> None:
    con.execute(
        "INSERT INTO marts.fct_card_spending_daily VALUES (?, ?, '외식', ?, ?, ?, ?, now())",
        [day, source, *amounts],
    )


def test_missing_week_is_not_zero(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2026-01-31", "fake_a", 10_000, 0, 0, 0)
    add_card(marts, "2025-10-01", "old_card", 5_000, 0, 0, 0)
    marts.close()
    report = weekly.build(date(2026, 2, 9))
    assert report.spending is None
    # 평균은 자료가 있는 주만으로 낸다. 오래 쓰지 않은 카드는 알리지 않는다.
    assert report.average == 10_000
    assert [card.name for card in report.late_cards] == ["카드 fake_a"]
    text = plain(page.render(report))
    assert "이 주 내역 없음" in text
    assert "외식 - 10,000원" in text
    assert "이 주 0원" not in text
    assert "내역이 있는 1주만 계산" in text


def test_zero_week_is_not_missing(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2026-02-09", "fake_a", 0, 1, 0, 1)
    marts.close()
    report = weekly.build(date(2026, 2, 9))
    assert report.spending == Spending(0, 0, 0, 1)
    assert [row.name for row in report.categories] == ["외식"]
    text = plain(page.render(report))
    assert "이 주 0원" in text
    assert "1건 추정 못 함" in text
    assert "원화 금액도 환율도 없는 해외 결제입니다" in text
    assert "유럽중앙은행" not in text
    assert "추정 0원" not in text


def test_estimate_of_an_earlier_week_is_explained(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2026-02-03", "fake_a", 0, 1, 100_000, 0)
    add_card(marts, "2026-02-10", "fake_a", 5_000, 0, 0, 0)
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    assert "2월 2일 0원 추정 100,000원" in text
    assert "유럽중앙은행 환율 로 어림한 값입니다" in text


def test_canceled_out_spending_is_not_called_missing(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2026-02-10", "fake_a", 0, 0, 0, 0)
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    assert "이 주 0원" in text
    assert "표시할 지출이 없습니다" in text
    assert "내역이 없습니다" not in text


def test_duplicate_only_day_is_not_the_last_workout(marts: duckdb.DuckDBPyConnection) -> None:
    marts.execute(
        "INSERT INTO marts.fct_workout_daily VALUES "
        "('2026-02-08', '걷기', 1, 60, 1, now()), ('2026-02-09', '걷기', 0, 0, NULL, now())"
    )
    marts.execute(
        "INSERT INTO marts.fct_workout_weather_daily VALUES ('2026-02-08', 1, 60, 1, NULL)"
    )
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    assert "기록 없음 (마지막 운동 2월 8일)" in text


def test_empty_marts_still_make_a_report(marts: duckdb.DuckDBPyConnection) -> None:
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    for expected in (
        "최근 12주에 카드 내역이 없습니다",
        "운동 기록이 없습니다",
        "독서 기록이 없습니다",
    ):
        assert expected in text
    assert "Open-Meteo" not in text


def test_workouts_without_weather_or_distance(marts: duckdb.DuckDBPyConnection) -> None:
    marts.execute(
        "INSERT INTO marts.fct_workout_daily VALUES ('2026-02-10', '근력', 1, 1770, NULL, now())"
    )
    marts.execute(
        "INSERT INTO marts.fct_workout_weather_daily VALUES ('2026-02-10', 1, 1770, NULL, NULL)"
    )
    marts.close()
    text = plain(page.render(weekly.build(date(2026, 2, 9))))
    assert "이 주: 1회, 30분, 모름" in text
    assert "날씨를 받지 않아 비 온 날과 비교하지 않습니다" in text
    assert "Open-Meteo" not in text
    # 첫 운동보다 앞선 주
    assert "첫 운동 2월 10일" in plain(page.render(weekly.build(date(2026, 2, 2))))


@pytest.mark.parametrize(("dry_days", "enough"), [(9, False), (10, True)])
def test_comparison_needs_enough_days_within_a_year(
    marts: duckdb.DuckDBPyConnection, dry_days: int, enough: bool
) -> None:
    marts.execute(
        "INSERT INTO marts.fct_workout_daily VALUES ('2025-02-16', '걷기', 1, 60, 1, now())"
    )
    # 52주의 첫날은 2025-02-17이다. 그 앞날은 세지 않는다.
    marts.execute(
        "INSERT INTO marts.fct_workout_weather_daily "
        "SELECT unnest(range(DATE '2025-02-16', DATE '2025-02-28', INTERVAL 1 DAY)), "
        "0, 0, 0, true"
    )
    marts.execute(
        "INSERT INTO marts.fct_workout_weather_daily SELECT DATE '2025-06-01' + i::INT, "
        "0, 0, 0, false FROM range(?) AS days(i)",
        [dry_days],
    )
    marts.close()
    report = weekly.build(date(2026, 2, 9))
    assert (report.weather.wet.days, report.weather.dry.days) == (11, dry_days)
    assert ("비교하기 어렵습니다" not in plain(page.render(report))) == enough


@pytest.mark.parametrize(
    ("moment", "monday"),
    [
        ("2026-12-27T14:59:59+00:00", date(2026, 12, 14)),
        ("2026-12-27T15:00:00+00:00", date(2026, 12, 21)),
        ("2027-01-03T23:00:00+00:00", date(2026, 12, 28)),
    ],
)
def test_week_ends_at_midnight_in_korea(
    monkeypatch: pytest.MonkeyPatch, moment: str, monday: date
) -> None:
    class Clock(datetime):
        @classmethod
        def now(cls, tz: object = None) -> "Clock":
            assert tz is not None, "시간대를 명시해야 함"
            return cls.fromisoformat(moment).astimezone(tz)  # type: ignore[arg-type]

    monkeypatch.setattr(weekly, "datetime", Clock)
    monkeypatch.setenv("TZ", "UTC")
    time.tzset()
    try:
        assert weekly.last_finished_monday() == monday
    finally:
        monkeypatch.undo()
        time.tzset()


def test_year_is_shown_only_when_it_differs(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2025-12-31", "fake_a", 1_000, 0, 0, 0)
    marts.execute(
        "INSERT INTO marts.fct_reading_daily VALUES ('2025-12-31', 1, 100, 0, now()), "
        "('2026-01-01', 1, 200, 0, now())"
    )
    marts.close()
    report = weekly.build(date(2025, 12, 29))
    # 한 주가 두 해에 걸치면 일요일의 해를 센다.
    assert (report.books_week, report.books_year) == (Books(2, 300, 0), Books(1, 200, 0))
    text = plain(page.render(report))
    assert "2025년 12월 29일(월) ~ 2026년 1월 4일(일)" in text
    assert "마지막 거래가 2025년 12월 31일입니다" in text


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [(0, "0분"), (29, "0분"), (30, "1분"), (3_570, "1시간"), (5_430, "1시간 31분")],
)
def test_duration(seconds: int, expected: str) -> None:
    assert page.duration(seconds) == expected


@pytest.mark.parametrize(
    ("meters", "expected"), [(None, "모름"), (49, "0.0km"), (950, "1.0km"), (25_125, "25.1km")]
)
def test_distance(meters: int | None, expected: str) -> None:
    assert page.distance(meters) == expected


def test_report_has_no_private_values_or_external_requests(made: Path) -> None:
    con = warehouse.connect(read_only=True)
    raw = str(con.execute("SELECT * FROM raw.card_transactions").fetchall())
    raw += str(con.execute("SELECT * FROM raw.reading_books").fetchall())
    con.close()
    html = "".join(
        page.render(weekly.build(date(2026, *day))) for day in ((1, 5), (1, 26), (2, 9), (2, 16))
    )
    for secret in ("가짜마트", "가짜커피", "FAKE", "가짜 소설"):
        assert secret in raw
        assert secret not in html
    for secret in ("김가짜", "Apple Watch", "0000-1111", "latitude", str(REPO)):
        assert secret not in html
    for tag in ("<script", "<link", "<img", "<iframe", "src=", "url(", "@import"):
        assert tag not in html
    assert "default-src 'none'; style-src 'unsafe-inline'" in html
    assert set(re.findall(r"https?://[^/\"]+", html)) == {
        "https://open-meteo.com",
        "https://creativecommons.org",
        "https://www.ecb.europa.eu",
    }
    assert len(re.findall(r"https?://", html)) == len(re.findall(r'<a href="https://', html))


def test_queries_read_only_marts() -> None:
    queries = [
        value for name, value in vars(weekly).items() if name.isupper() and "FROM" in str(value)
    ]
    assert len(queries) == 10
    for query in queries:
        assert set(re.findall(r"FROM\s+(\w+)\.", query)) == {"marts"}
        assert len(re.findall(r"\bFROM\b", query)) == 1
        assert "JOIN" not in query


def test_columns_show_each_week_without_hiding_missing_or_negative(
    marts: duckdb.DuckDBPyConnection,
) -> None:
    for day, amount in (("2026-01-19", 40_000), ("2026-02-02", -5_000), ("2026-02-09", 10_000)):
        add_card(marts, day, "fake_a", amount, 0, 0, 0)
    marts.close()
    html = page.render(weekly.build(date(2026, 2, 9)))
    chart = html.split('<div class="columns" aria-hidden="true">')[1].split("<details>")[0]
    assert re.findall(r'data-week="([^"]+)"( class="now")?><i ([^>]+)>', chart) == [
        ("1/19", "", 'style="height:100%" data-value="40,000원"'),
        ("1/26", "", 'class="none" data-value="내역 없음"'),
        ("2/2", "", 'class="flat" data-value="-5,000원"'),
        ("2/9", ' class="now"', 'style="height:25%" data-value="10,000원"'),
    ]
    # 그림에만 있는 값이 없도록 같은 값을 표의 글자로도 적는다.
    table = plain("</style>" + html.split("<details>")[1].split("</details>")[0])
    for row in ("1월 19일 40,000원", "1월 26일 내역 없음", "2월 2일 -5,000원", "2월 9일 10,000원"):
        assert row in table


def test_donut_shares_fixed_colors_and_skips_refunds() -> None:
    rows = [
        CategoryRow(name, Spending(krw=krw), None)
        for name, krw in (("쇼핑", 60_000), ("외식", 39_900), ("미분류", 100), ("여행", -5_000))
    ]
    # 미분류는 회색이고, 아주 작아 빈틈을 두지 않는다. 취소가 많은 여행은 없다.
    assert page.slices(rows) == [
        ("쇼핑", 60, "var(--c7) 0.0% 59.5%, var(--card) 59.5% 60.0%"),
        ("외식", 40, "var(--c2) 60.0% 99.4%, var(--card) 99.4% 99.9%"),
        ("미분류", 0, "var(--c0) 99.9% 100.0%"),
    ]
    assert page.slices(rows[1:2]) == [("외식", 100, "var(--c2) 0.0% 100.0%")]
    assert page.slices(rows[3:]) == []
    # 다른 조각이 있으면 100%라고 적지 않는다.
    assert [item[1] for item in page.slices([rows[0], rows[2]])] == [99, 0]


def test_every_category_has_its_own_color() -> None:
    with (REPO / "transform/seeds/card_categories.csv").open(encoding="utf-8") as file:
        names = [row["category"] for row in csv.DictReader(file)]
    tones = {page.tone(name) for name in names if name != weekly.UNCLASSIFIED}
    assert len(tones) == len([name for name in names if name != weekly.UNCLASSIFIED])
    assert page.tone(weekly.UNCLASSIFIED) not in tones
    style = (REPO / "reports/templates/weekly.html").read_text(encoding="utf-8")
    for tone in tones | {page.tone(weekly.UNCLASSIFIED)}:
        # 밝은 모드와 어두운 모드에 하나씩 정한다.
        assert len(re.findall(re.escape(tone[4:-1]) + r": #", style)) == 2


def test_donut_names_the_largest_even_when_unclassified(
    marts: duckdb.DuckDBPyConnection,
) -> None:
    add_card(marts, "2026-02-09", "fake_a", 10_000, 0, 0, 0)
    add_card(marts, "2026-02-10", "fake_a", 90_000, 0, 0, 0)
    marts.execute(
        "UPDATE marts.fct_card_spending_daily SET category = ? WHERE spend_krw = 90000",
        [weekly.UNCLASSIFIED],
    )
    marts.close()
    html = page.render(weekly.build(date(2026, 2, 9)))
    assert 'data-share="90%"' in html
    assert f'data-name="{weekly.UNCLASSIFIED}"' in html
    assert "이 주의 비율: 외식 10%, 미분류 90%" in plain(html)


def test_shelf_has_one_book_each_and_marks_this_week(marts: duckdb.DuckDBPyConnection) -> None:
    marts.execute(
        "INSERT INTO marts.fct_reading_daily VALUES"
        " ('2026-01-05', 2, 300, 0, now()), ('2026-02-10', 1, 100, 0, now())"
    )
    marts.close()
    html = page.render(weekly.build(date(2026, 2, 9)))
    shelf = html.split('<div class="shelf" aria-hidden="true">')[1].split("</div>")[0]
    assert re.findall(r"<i[^>]*>", shelf) == ["<i>", "<i>", '<i class="now">']
    # 순서로 고르는 색보다 우선해야 이 주의 책이 진하게 보인다.
    assert ".shelf i.now:nth-child(n) {" in html


def test_names_are_escaped(marts: duckdb.DuckDBPyConnection) -> None:
    add_card(marts, "2026-02-09", "<b>x</b>", 1, 0, 0, 0)
    marts.close()
    html = page.render(weekly.build(date(2026, 2, 9)))
    assert "&lt;b&gt;x&lt;/b&gt;" in html
    assert "<b>x</b>" not in html


def test_same_data_makes_the_same_file(
    made: Path, report_folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    contents = set()
    for _ in range(3):
        assert main(["--week", "2026-02-09"]) == 0
        contents.add((report_folder / "week-2026-02-09.html").read_bytes())
    assert len(contents) == 1
    assert main([]) == 0
    assert {path.name for path in report_folder.iterdir()} == {
        "latest.html",
        "week-2026-02-09.html",
    }
    assert "95,400" not in capsys.readouterr().out


@pytest.mark.parametrize(
    ("week", "message"),
    [
        ("2026-02-10", "월요일이어야 함"),
        ("2999-12-30", "아직 끝나지 않은 주"),
        ("2월 9일", "날짜를 읽을 수 없음"),
    ],
)
def test_wrong_week_makes_no_file(
    made: Path, report_folder: Path, capsys: pytest.CaptureFixture[str], week: str, message: str
) -> None:
    assert main(["--week", week]) == 1
    assert message in capsys.readouterr().err
    assert not report_folder.exists()


def test_current_week_is_not_finished(made: Path) -> None:
    following = weekly.last_finished_monday() + weekly._WEEK
    with pytest.raises(ReportError, match="아직 끝나지 않은 주"):
        weekly.build(following)


@pytest.mark.parametrize("state", ["no_file", "no_marts"])
def test_missing_database_or_marts_is_explained(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    state: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "none.duckdb"))
    if state == "no_marts":
        warehouse.connect().close()
    assert main(["--week", "2026-02-09"]) == 1
    assert "dbt build를 먼저 실행" in capsys.readouterr().err
    assert (tmp_path / "none.duckdb").exists() == (state == "no_marts")


def test_locked_database_can_be_retried_and_keeps_the_report(
    made: Path, monkeypatch: pytest.MonkeyPatch, report_folder: Path
) -> None:
    before = page.write_latest().read_bytes()

    def refuse(**_: object) -> None:
        raise duckdb.IOException("비밀 경로")

    monkeypatch.setattr(warehouse, "connect", refuse)
    with pytest.raises(DatabaseBusyError, match="DB를 열 수 없음"):
        page.write_latest()
    assert (report_folder / "latest.html").read_bytes() == before
    assert [path.name for path in report_folder.iterdir()] == ["latest.html"]


@pytest.mark.parametrize("broken", ["template", "replace", "unexpected"])
def test_failure_keeps_the_last_report(
    made: Path,
    tmp_path: Path,
    report_folder: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    broken: str,
) -> None:
    assert main([]) == 0
    before = (report_folder / "latest.html").read_bytes()

    def fail(*_: object) -> None:
        raise (OSError if broken == "replace" else RuntimeError)("비밀 95,400")

    if broken == "template":
        folder = tmp_path / "templates"
        folder.mkdir()
        (folder / "weekly.html").write_text("{{ report.gone.value }}", encoding="utf-8")
        monkeypatch.setattr(page, "_TEMPLATES", folder)
    elif broken == "replace":
        monkeypatch.setattr(os, "replace", fail)
    else:
        monkeypatch.setattr(weekly, "_weather", fail)
    capsys.readouterr()
    assert main([]) == 1
    error = capsys.readouterr().err
    assert {
        "template": "UndefinedError (reports.page:",
        "replace": "리포트 파일을 쓸 수 없음",
        "unexpected": "RuntimeError",
    }[broken] in error
    assert "비밀" not in error
    assert (report_folder / "latest.html").read_bytes() == before
    assert [path.name for path in report_folder.iterdir()] == ["latest.html"]


def test_report_folder_is_not_committed() -> None:
    # conftest가 바꾸기 전의 값은 소스에서 본다.
    source = Path(page.__file__).read_text(encoding="utf-8")
    assert 'OUTPUT_DIR = warehouse.REPO_ROOT / "data" / "reports"' in source
    subprocess.run(["git", "check-ignore", "-q", "data/reports/latest.html"], cwd=REPO, check=True)
