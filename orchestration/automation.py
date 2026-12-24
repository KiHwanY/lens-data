"""소스마다 잡과 주간 스케줄을, 사용자가 파일을 넣는 소스에는 파일 감지 센서도 만든다.

한 소스의 수집이 실패해도 다른 소스의 잡은 돈다.
"""

import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

from dagster import (
    AssetsDefinition,
    AssetSelection,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    RunRequest,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    SensorDefinition,
    SensorEvaluationContext,
    SkipReason,
    define_asset_job,
    in_process_executor,
    schedule,
    sensor,
)

from ingestion import card, weather, workout
from ingestion.category_rules import RULES_FOLDER
from ingestion.reading import READING_FOLDER
from orchestration.assets import (
    dbt_build,
    ingest_card,
    ingest_fx,
    ingest_reading,
    ingest_weather,
    ingest_workout,
    weekly_report,
)

if TYPE_CHECKING:
    # 공개 이름이 없어 타입 검사에만 쓴다.
    from dagster._core.definitions.unresolved_asset_job_definition import (
        UnresolvedAssetJobDefinition,
    )

CARD_FOLDER = "card"
NO_CARD_FILES = "카드 파일 없음"
NO_EXPORT = "건강 데이터 내보내기 없음"
NO_BOOKS = "독서 기록 없음"
NO_LOCATION = "날씨를 받을 위치가 설정되지 않음"
# 비어 있는 것도 상태로 보는 소스의 지문
EMPTIED = "empty"
UNREADABLE = "원본 폴더를 읽는 중에 바뀜. 다음에 다시 확인"


def _refresh_job(
    source: str, ingest: AssetsDefinition, what: str
) -> "UnresolvedAssetJobDefinition":
    return define_asset_job(
        f"{source}_refresh",
        selection=AssetSelection.assets(ingest, dbt_build, weekly_report),
        description=f"{what} 수집하고 dbt build를 실행한 뒤 주간 리포트를 만든다",
        # 단계가 셋뿐이고 차례로 실행하므로 프로세스를 나누지 않는다.
        executor_def=in_process_executor,
    )


card_refresh = _refresh_job("card", ingest_card, "카드 파일을")
workout_refresh = _refresh_job("workout", ingest_workout, "운동 기록을")
reading_refresh = _refresh_job("reading", ingest_reading, "독서 기록을")
weather_refresh = _refresh_job("weather", ingest_weather, "날씨를")
fx_refresh = _refresh_job("fx", ingest_fx, "환율을")


def card_fingerprint(raw_dir: Path, mapping_dir: Path) -> str | None:
    """수집 결과를 바꿀 수 있는 파일과 폴더의 이름, 크기, 수정 시각의 해시.

    수집이 오류로 보는 것(잘못 둔 파일, 빈 폴더, 없는 매핑)도 넣어야 고쳤을 때 다시 실행된다.
    카드 파일이 없으면 ``None``. 파일을 열지 않으며, 읽는 중에 사라지면 ``OSError`` 를 낸다.
    """
    top = _entries(raw_dir)
    cards = _entries(raw_dir / CARD_FOLDER, depth=2)
    if not any(is_file for *_, is_file in top + cards):
        return None
    return _digest(
        top,
        cards,
        _entries(raw_dir / RULES_FOLDER),
        [entry for entry in _entries(mapping_dir) if entry[0].endswith(".toml")],
    )


def workout_fingerprint(inbox_dir: Path) -> str | None:
    """임시 보관함의 지문. 비었으면 할 일이 없으므로 ``None``."""
    entries = _entries(inbox_dir)
    return _digest(entries) if entries else None


def reading_fingerprint(raw_dir: Path) -> str:
    """독서 폴더의 지문. 파일을 지우면 표도 비워야 하므로 빈 것도 하나의 상태다."""
    entries = _entries(raw_dir / READING_FOLDER)
    return _digest(entries) if entries else EMPTIED


def _digest(*listing: list[tuple[str, int, int, bool]]) -> str:
    return hashlib.sha256(json.dumps(listing).encode()).hexdigest()


def _entries(folder: Path, depth: int = 1) -> list[tuple[str, int, int, bool]]:
    """``depth`` 단계까지의 (상대 경로, 크기, 수정 시각, 파일인지). 폴더는 이름만 본다."""
    found: list[tuple[str, int, int, bool]] = []
    if not folder.is_dir():
        return found
    for path in sorted(folder.iterdir()):
        if path.name.startswith("."):
            continue
        # 수집처럼 심볼릭 링크를 따라간다.
        if path.is_dir():
            found.append((path.name, 0, 0, False))
            if depth > 1:
                found += [
                    (f"{path.name}/{name}", size, mtime, is_file)
                    for name, size, mtime, is_file in _entries(path, depth - 1)
                ]
        else:
            # 대상이 없는 링크는 링크 자체를 본다. 그사이 지워졌으면 여기서 오류가 난다.
            info = path.stat() if path.exists() else path.lstat()
            found.append((path.name, info.st_size, info.st_mtime_ns, True))
    return found


def _file_sensor(
    name: str,
    job: "UnresolvedAssetJobDefinition",
    fingerprint: Callable[[], str | None],
    nothing: str,
    description: str,
) -> SensorDefinition:
    @sensor(
        name=name,
        job=job,
        minimum_interval_seconds=60,
        default_status=DefaultSensorStatus.RUNNING,
        description=description,
    )
    def files_changed(context: SensorEvaluationContext) -> RunRequest | SkipReason:
        try:
            current = fingerprint()
        except OSError:
            # 예외에는 파일 경로가 들어 있어 저장되지 않게 한다.
            return SkipReason(UNREADABLE)
        cursor = _read_cursor(context.cursor)
        requested = cursor.get("requested")
        if current is None or (current == EMPTIED and requested is None):
            return SkipReason(nothing)

        settled = cursor.get("candidate") == current
        if current != requested and settled:
            # 실패해도 파일이 바뀔 때까지 다시 요청하지 않는다.
            context.update_cursor(json.dumps({"candidate": current, "requested": current}))
            return RunRequest()
        context.update_cursor(json.dumps({"candidate": current, "requested": requested}))
        if current == requested:
            return SkipReason("변경 없음")
        return SkipReason("변경 감지. 복사가 끝나기를 기다림")

    return files_changed


def _read_cursor(cursor: str | None) -> dict[str, str | None]:
    return dict(json.loads(cursor)) if cursor else {}


def _weekly(
    job: "UnresolvedAssetJobDefinition", has_input: Callable[[], bool], nothing: str = ""
) -> ScheduleDefinition:
    @schedule(
        name=f"weekly_{job.name}",
        job=job,
        cron_schedule="0 8 * * 1",
        execution_timezone="Asia/Seoul",
        default_status=DefaultScheduleStatus.RUNNING,
        description="매주 월요일 08:00 KST. 꺼져 있어 놓치면 다시 켰을 때 한 번 실행한다",
    )
    def weekly(context: ScheduleEvaluationContext) -> RunRequest | SkipReason:
        try:
            if not has_input():
                return SkipReason(nothing)
        except OSError:
            # 읽을 수 없는 이유는 수집이 경로 없이 알린다.
            pass
        return RunRequest()

    return weekly


def _card_state() -> str | None:
    return card_fingerprint(card.DEFAULT_RAW_DIR, card.DEFAULT_MAPPING_DIR)


def _workout_state() -> str | None:
    return workout_fingerprint(workout.DEFAULT_INBOX_DIR)


def _reading_state() -> str:
    return reading_fingerprint(card.DEFAULT_RAW_DIR)


def _has_workouts() -> bool:
    # zip을 지운 뒤에도 뽑아 둔 운동으로 표를 다시 맞춘다.
    snapshots = card.DEFAULT_RAW_DIR / workout.SNAPSHOT_FOLDER
    return _workout_state() is not None or bool(_entries(snapshots))


def _has_weather() -> bool:
    stored = card.DEFAULT_RAW_DIR / weather.SNAPSHOT_FOLDER
    return weather.is_configured() or bool(_entries(stored))


card_files_changed = _file_sensor(
    "card_files_changed",
    card_refresh,
    _card_state,
    NO_CARD_FILES,
    "카드 파일, 개인 분류 규칙, 카드사 매핑이 바뀌고 복사가 끝나면 실행한다",
)
health_export_added = _file_sensor(
    "health_export_added",
    workout_refresh,
    _workout_state,
    NO_EXPORT,
    "건강 데이터 내보내기를 임시 보관함에 넣고 복사가 끝나면 실행한다",
)
reading_files_changed = _file_sensor(
    "reading_files_changed",
    reading_refresh,
    _reading_state,
    NO_BOOKS,
    "독서 기록 파일이 바뀌거나 사라지면 실행한다",
)

weekly_card_refresh = _weekly(card_refresh, lambda: _card_state() is not None, NO_CARD_FILES)
weekly_workout_refresh = _weekly(workout_refresh, _has_workouts, NO_EXPORT)
weekly_reading_refresh = _weekly(reading_refresh, lambda: _reading_state() != EMPTIED, NO_BOOKS)
weekly_weather_refresh = _weekly(weather_refresh, _has_weather, NO_LOCATION)
# 카드만 써도 추정에 필요하므로 건너뛰지 않는다.
weekly_fx_refresh = _weekly(fx_refresh, lambda: True)
