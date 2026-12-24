"""리포트의 HTML을 만들고 파일로 바꿔 넣는다."""

import os
import tempfile
from datetime import date, timedelta
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from ingestion import warehouse
from reports import weekly
from reports.weekly import CategoryRow, Report, ReportError, rounded

# git에서 제외된 폴더. 개인 데이터가 저장소에 들어가지 않게 바꾸는 옵션을 두지 않는다.
OUTPUT_DIR = warehouse.REPO_ROOT / "data" / "reports"
LATEST = "latest.html"
_TEMPLATES = Path(__file__).parent / "templates"
_WEEKDAYS = "월화수목금토일"
# 카테고리마다 색을 고정한다. 주마다 순위가 바뀌어도 같은 색이다.
# 미분류처럼 여기 없는 이름은 회색이다.
_TONES = {
    name: number
    for number, name in enumerate(
        (
            "교통·차량",
            "외식",
            "문화·여가",
            "여행",
            "카페·간식",
            "마트·편의점",
            "쇼핑",
            "의료·건강",
            "주거·통신",
            "교육",
            "금융·보험",
            "기타",
        ),
        start=1,
    )
}


def write_latest() -> Path:
    """마지막으로 끝난 주의 리포트로 바꾼다."""
    monday = weekly.last_finished_monday()
    # 다음 주가 끝난 다음 날에 나온다. 지금 시각을 쓰지 않아 같은 데이터면 파일도 같다.
    return _write(LATEST, monday, following=monday + timedelta(weeks=2))


def write_week(monday: date) -> Path:
    return _write(f"week-{monday.isoformat()}.html", monday)


def _write(name: str, monday: date, following: date | None = None) -> Path:
    """다 만든 뒤에 한 번에 바꾼다. 실패하면 지난 리포트가 그대로 남는다."""
    content = render(weekly.build(monday), following).encode()
    target = OUTPUT_DIR / name
    try:
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(prefix=".", suffix=".tmp", dir=OUTPUT_DIR)
        try:
            with os.fdopen(handle, "wb") as file:
                file.write(content)
            os.replace(temporary, target)
        finally:
            Path(temporary).unlink(missing_ok=True)
    except OSError:
        raise ReportError("리포트 파일을 쓸 수 없음") from None
    return target


def render(report: Report, following: date | None = None) -> str:
    """``following`` 은 다음 리포트가 나오는 날. 지난 주를 다시 만들 때는 없다."""
    environment = Environment(
        loader=FileSystemLoader(_TEMPLATES),
        autoescape=True,
        undefined=StrictUndefined,
        trim_blocks=True,
        lstrip_blocks=True,
    )
    environment.filters.update(won=won, duration=duration, distance=distance, share=share)
    year = report.sunday.year
    return environment.get_template("weekly.html").render(
        report=report,
        following=following,
        day=lambda value: day(value, year),
        full_day=full_day,
        average_minutes=lambda side: duration(rounded(side.seconds, side.days)),
        average_weeks=weekly.AVERAGE_WEEKS,
        enough_days=weekly.ENOUGH_DAYS,
        unclassified=weekly.UNCLASSIFIED,
        weeks=weekly.WEEKS,
        won=won,
        duration=duration,
        tone=tone,
        slices=slices(report.categories),
    )


def won(amount: int) -> str:
    return f"{amount:,}원"


def duration(seconds: int) -> str:
    hours, minutes = divmod(rounded(seconds, 60), 60)
    if not hours:
        return f"{minutes}분"
    return f"{hours}시간 {minutes}분" if minutes else f"{hours}시간"


def distance(meters: int | None) -> str:
    if meters is None:
        return "모름"
    tenths = rounded(meters, 100)
    return f"{tenths // 10:,}.{tenths % 10}km"


def share(part: int, whole: int) -> int:
    """막대의 길이와 비율에 쓰는 백분율. 0과 음수는 0이다."""
    return max(rounded(100 * part, whole), 0) if whole > 0 else 0


def tone(category: str) -> str:
    """카테고리의 CSS 색 이름."""
    return f"var(--c{_TONES.get(category, 0)})"


def slices(rows: list[CategoryRow]) -> list[tuple[str, int, str]]:
    """도넛의 (카테고리, 백분율, CSS 색 구간). 0과 음수는 그릴 수 없어 뺀다."""
    shown = [(row.name, row.spending.krw) for row in rows if row.spending.krw > 0]
    total = sum(krw for _, krw in shown)
    result, before = [], 0
    for name, krw in shown:
        # 0.1% 단위의 정수로 계산해 조각 사이가 벌어지거나 겹치지 않게 한다.
        start, end = (rounded(1000 * edge, total) for edge in (before, before + krw))
        # 조각 사이의 빈틈. 하나뿐이면 끊지 않고, 아주 작은 조각은 가리지 않는다.
        gap = 5 if len(shown) > 1 and end - start > 10 else 0
        area = f"{tone(name)} {start / 10}% {(end - gap) / 10}%"
        if gap:
            area += f", var(--card) {(end - gap) / 10}% {end / 10}%"
        # 다른 조각이 보이는데 100%라고 적지 않는다.
        percent = min(share(krw, total), 99) if len(shown) > 1 else 100
        result.append((name, percent, area))
        before += krw
    return result


def day(value: date, year: int) -> str:
    """리포트의 해와 다를 때만 연도를 적는다."""
    text = f"{value.month}월 {value.day}일"
    return text if value.year == year else f"{value.year}년 {text}"


def full_day(value: date) -> str:
    return f"{value.year}년 {value.month}월 {value.day}일({_WEEKDAYS[value.weekday()]})"
