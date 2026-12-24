"""한 주(월~일, KST)의 리포트에 넣을 값. marts만 읽고 화면의 모양은 모른다."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import duckdb

from ingestion import warehouse
from ingestion.errors import DatabaseBusyError, IngestError

UNCLASSIFIED = "미분류"
WEEKS = 12
AVERAGE_WEEKS = 4
WEATHER_WEEKS = 52
# 한쪽이 이보다 적으면 비교하기 어렵다고 알린다.
ENOUGH_DAYS = 10
# 아래 셋은 실제 데이터를 본 뒤 고칠 값이다. 뜻은 docs/guide/usage.md 에 있다.
STALE_DAYS = 10
BIG_DAY_KRW = 100_000
BIG_DAY_WEEKS = 8
_FEEDS = {"open_meteo": "날씨", "ecb": "환율"}
_WEEK = timedelta(weeks=1)

_CARD_WEEKS = """
SELECT
    date_trunc('week', transacted_date)::DATE AS week,
    category,
    sum(spend_krw)::BIGINT,
    sum(estimated_krw)::BIGINT,
    sum(unconverted_count - unestimated_count)::BIGINT,
    sum(unestimated_count)::BIGINT
FROM marts.fct_card_spending_daily
WHERE transacted_date BETWEEN ? AND ?
GROUP BY ALL
"""
_CARD_SOURCES = """
SELECT _source, min(transacted_date), max(transacted_date), max(_loaded_at)::DATE
FROM marts.fct_card_spending_daily
GROUP BY _source
ORDER BY _source
"""
_CARD_DAYS = """
SELECT category, transacted_date, sum(spend_krw)::BIGINT
FROM marts.fct_card_spending_daily
WHERE transacted_date BETWEEN ? AND ?
GROUP BY ALL
"""
_FEED_DATES = """
SELECT _source, last_date, _loaded_at::DATE FROM marts.fct_api_freshness ORDER BY _source DESC
"""
_WORKOUT_RANGE = """
SELECT min(workout_date), max(workout_date), max(_loaded_at)::DATE
FROM marts.fct_workout_daily
WHERE session_count > 0
"""
_WORKOUT_WEEKS = """
SELECT
    date_trunc('week', workout_date)::DATE AS week,
    sum(session_count)::BIGINT,
    sum(duration_seconds)::BIGINT,
    sum(distance_m) FILTER (WHERE session_count > 0)::BIGINT
FROM marts.fct_workout_weather_daily
WHERE workout_date BETWEEN ? AND ?
GROUP BY ALL
"""
_ACTIVITIES = """
SELECT
    activity,
    sum(session_count)::BIGINT AS sessions,
    sum(duration_seconds)::BIGINT AS seconds,
    sum(distance_m)::BIGINT
FROM marts.fct_workout_daily
WHERE workout_date BETWEEN ? AND ?
GROUP BY activity
HAVING sessions > 0
ORDER BY seconds DESC, activity
"""
_WEATHER_DAYS = """
SELECT
    is_wet,
    count(*),
    count(*) FILTER (WHERE session_count > 0),
    sum(duration_seconds)::BIGINT
FROM marts.fct_workout_weather_daily
WHERE workout_date BETWEEN ? AND ?
GROUP BY is_wet
"""
_READING_RANGE = """
SELECT max(finished_date), max(_loaded_at)::DATE FROM marts.fct_reading_daily
"""
_READING = """
SELECT
    coalesce(sum(books_finished), 0)::BIGINT,
    coalesce(sum(pages_finished), 0)::BIGINT,
    coalesce(sum(pages_unknown_count), 0)::BIGINT
FROM marts.fct_reading_daily
WHERE finished_date BETWEEN ? AND ?
"""


class ReportError(IngestError):
    """리포트를 만들 수 없다. 메시지는 그대로 출력해도 안전하다."""


@dataclass(frozen=True)
class Spending:
    """``krw`` 는 실제 지출. 추정은 더하지 않고 따로 둔다."""

    krw: int = 0
    estimated_krw: int = 0
    estimated_count: int = 0
    unestimated_count: int = 0

    def __add__(self, other: "Spending") -> "Spending":
        return Spending(
            self.krw + other.krw,
            self.estimated_krw + other.estimated_krw,
            self.estimated_count + other.estimated_count,
            self.unestimated_count + other.unestimated_count,
        )

    @property
    def is_blank(self) -> bool:
        return not (self.krw or self.estimated_count or self.unestimated_count)


@dataclass(frozen=True)
class CategoryRow:
    name: str
    spending: Spending
    average: int | None


@dataclass(frozen=True)
class BigDay:
    """평소보다 큰 하루 지출. ``previous`` 는 그전 최고이고, 지출이 없었으면 ``None``."""

    category: str
    date: date
    krw: int
    previous: int | None


@dataclass(frozen=True)
class Exercise:
    """``distance_m`` 이 ``None`` 이면 거리를 모른다."""

    sessions: int
    seconds: int
    distance_m: int | None


@dataclass(frozen=True)
class WeatherSide:
    days: int
    active_days: int
    seconds: int


@dataclass(frozen=True)
class WeatherComparison:
    wet: WeatherSide
    dry: WeatherSide
    unknown_days: int

    @property
    def has_weather(self) -> bool:
        return bool(self.wet.days or self.dry.days)

    @property
    def is_enough(self) -> bool:
        return min(self.wet.days, self.dry.days) >= ENOUGH_DAYS


@dataclass(frozen=True)
class Books:
    count: int
    pages: int
    unknown_pages: int


@dataclass(frozen=True)
class Freshness:
    """``last`` 는 대상 주 뒤의 기록도 포함한 마지막 기록일, ``changed`` 는 값이 바뀐 날."""

    name: str
    last: date
    changed: date


@dataclass(frozen=True)
class Report:
    """주별 목록의 값이 ``None`` 이면 자료가 없는 주다. 0과 구별한다."""

    monday: date
    card_weeks: list[tuple[date, Spending | None]]
    average: int | None
    average_weeks: int
    categories: list[CategoryRow]
    big_days: list[BigDay]
    late_cards: list[Freshness]
    late_feeds: list[Freshness]
    workout_range: tuple[date, date] | None
    workout_weeks: list[tuple[date, Exercise | None]]
    activities: list[tuple[str, Exercise]]
    weather: WeatherComparison
    has_books: bool
    books_week: Books
    books_year: Books
    freshness: list[Freshness]

    @property
    def sunday(self) -> date:
        return self.monday + timedelta(days=6)

    @property
    def spending(self) -> Spending | None:
        """이 주의 지출. 카드 내역이 없으면 ``None``."""
        return dict(self.card_weeks).get(self.monday)

    @property
    def exercise(self) -> Exercise | None:
        return dict(self.workout_weeks).get(self.monday)


def now() -> datetime:
    return datetime.now(ZoneInfo(warehouse.TIMEZONE))


def last_finished_monday() -> date:
    """마지막으로 끝난 주의 월요일."""
    today = now().date()
    return today - timedelta(days=today.weekday()) - _WEEK


def rounded(total: int, count: int) -> int:
    """평균을 정수로 반올림한다. 0.5는 올린다."""
    return (2 * total + count) // (2 * count)


def build(monday: date) -> Report:
    if monday.weekday() != 0:
        raise ReportError("주의 시작일은 월요일이어야 함")
    if monday > last_finished_monday():
        raise ReportError("아직 끝나지 않은 주는 만들 수 없음")
    with _marts() as con:
        return _read(con, monday)


@contextmanager
def _marts() -> Iterator[duckdb.DuckDBPyConnection]:
    try:
        if not warehouse.warehouse_path().is_file():
            raise ReportError("DB가 없음. 수집과 dbt build를 먼저 실행해야 함")
        con = warehouse.connect(read_only=True)
    except ValueError as error:
        raise ReportError(str(error)) from None
    except (duckdb.Error, OSError):
        raise DatabaseBusyError("DB를 열 수 없음. 다른 프로그램이 사용 중일 수 있음") from None
    try:
        yield con
    except (duckdb.CatalogException, duckdb.BinderException):
        raise ReportError("리포트에 쓸 표가 없음. dbt build를 먼저 실행해야 함") from None
    except duckdb.Error as error:
        raise ReportError(f"DB 조회 실패 ({type(error).__name__})") from None
    finally:
        con.close()


def _read(con: duckdb.DuckDBPyConnection, monday: date) -> Report:
    sunday = monday + timedelta(days=6)
    start = monday - (WEEKS - 1) * _WEEK
    weeks = [start + index * _WEEK for index in range(WEEKS)]

    by_week: dict[date, dict[str, Spending]] = {}
    for week, category, *amounts in con.execute(_CARD_WEEKS, [start, sunday]).fetchall():
        by_week.setdefault(week, {})[category] = Spending(*amounts)
    sources = con.execute(_CARD_SOURCES).fetchall()
    cards = [Freshness(f"카드 {name}", last, changed) for name, _, last, changed in sources]
    first_card = min((first for _, first, _, _ in sources), default=None)
    # 자료가 있는 주만으로 평균을 낸다.
    before = [by_week[week] for week in weeks[-1 - AVERAGE_WEEKS : -1] if week in by_week]

    [workout_row] = con.execute(_WORKOUT_RANGE).fetchall()
    first_workout, last_workout, workout_changed = workout_row
    exercises = {
        week: Exercise(*amounts)
        for week, *amounts in con.execute(_WORKOUT_WEEKS, [start, sunday]).fetchall()
    }
    [reading_row] = con.execute(_READING_RANGE).fetchall()
    last_book, books_changed = reading_row

    feeds = [
        Freshness(_FEEDS[source], last, changed)
        for source, last, changed in con.execute(_FEED_DATES).fetchall()
    ]
    freshness = list(cards)
    if last_workout is not None:
        freshness.append(Freshness("운동", last_workout, workout_changed))
    if last_book is not None:
        freshness.append(Freshness("독서", last_book, books_changed))
    freshness += feeds

    return Report(
        monday=monday,
        card_weeks=[
            (week, sum(by_week[week].values(), Spending()) if week in by_week else None)
            for week in _since(weeks, first_card)
        ],
        average=_average([sum(week.values(), Spending()) for week in before]),
        average_weeks=len(before),
        categories=_categories(by_week.get(monday, {}), before),
        big_days=(
            _big_days(con, start, monday) if len(by_week.keys() - {monday}) >= BIG_DAY_WEEKS else []
        ),
        # 12주 동안 거래가 없는 카드는 더 쓰지 않는 것으로 본다.
        late_cards=[card for card in cards if start <= card.last < sunday],
        # 월요일을 한 번 놓친 것은 넘기고, 두 번 놓치면 알린다.
        late_feeds=[
            feed for feed in feeds if start <= feed.last < sunday - timedelta(days=STALE_DAYS)
        ],
        workout_range=None if first_workout is None else (first_workout, last_workout),
        workout_weeks=[(week, exercises.get(week)) for week in _since(weeks, first_workout)],
        activities=[
            (activity, Exercise(*amounts))
            for activity, *amounts in con.execute(_ACTIVITIES, [monday, sunday]).fetchall()
        ],
        weather=_weather(con, sunday),
        has_books=last_book is not None,
        books_week=_books(con, monday, sunday),
        books_year=_books(con, date(sunday.year, 1, 1), sunday),
        freshness=freshness,
    )


def _since(weeks: list[date], first: date | None) -> list[date]:
    """첫 자료가 있는 주부터 남긴다."""
    return [] if first is None else [week for week in weeks if week + _WEEK > first]


def _average(weeks: list[Spending]) -> int | None:
    return rounded(sum(week.krw for week in weeks), len(weeks)) if weeks else None


def _categories(
    current: dict[str, Spending], before: list[dict[str, Spending]]
) -> list[CategoryRow]:
    rows = [
        CategoryRow(
            name,
            current.get(name, Spending()),
            _average([week.get(name, Spending()) for week in before]),
        )
        for name in {name for week in (current, *before) for name in week}
    ]
    return sorted(
        (row for row in rows if row.average or not row.spending.is_blank),
        key=lambda row: (
            row.name == UNCLASSIFIED,
            -row.spending.krw,
            -(row.average or 0),
            row.name,
        ),
    )


def _big_days(con: duckdb.DuckDBPyConnection, start: date, monday: date) -> list[BigDay]:
    """하루 지출이 12주에서 가장 컸던 카테고리. 카테고리마다 많아야 하루다."""
    current: dict[str, tuple[int, date]] = {}
    before: dict[str, int] = {}
    days = con.execute(_CARD_DAYS, [start, monday + timedelta(days=6)]).fetchall()
    for category, day, krw in sorted(days):
        if day < monday:
            before[category] = max(krw, before.get(category, krw))
        elif category not in current or krw > current[category][0]:
            current[category] = (krw, day)
    found = [
        BigDay(category, day, krw, before.get(category))
        for category, (krw, day) in current.items()
        if krw >= BIG_DAY_KRW and krw > before.get(category, 0)
    ]
    return sorted(found, key=lambda big: (-big.krw, big.category))


def _weather(con: duckdb.DuckDBPyConnection, sunday: date) -> WeatherComparison:
    since = sunday - WEATHER_WEEKS * _WEEK + timedelta(days=1)
    sides = {
        is_wet: WeatherSide(*amounts)
        for is_wet, *amounts in con.execute(_WEATHER_DAYS, [since, sunday]).fetchall()
    }
    none = WeatherSide(0, 0, 0)
    return WeatherComparison(
        wet=sides.get(True, none),
        dry=sides.get(False, none),
        unknown_days=sides.get(None, none).days,
    )


def _books(con: duckdb.DuckDBPyConnection, start: date, end: date) -> Books:
    [row] = con.execute(_READING, [start, end]).fetchall()
    return Books(*row)
