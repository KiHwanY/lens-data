"""잡, 파일 감지 센서, 주간 스케줄."""

import hashlib
import json
from pathlib import Path

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    RunRequest,
    ScheduleEvaluationContext,
    SensorEvaluationContext,
    SkipReason,
    define_asset_job,
    in_process_executor,
    schedule,
    sensor,
)

from ingestion import card
from ingestion.category_rules import RULES_FOLDER
from orchestration.assets import dbt_build, ingest_card

CARD_FOLDER = "card"
NO_CARD_FILES = "카드 파일 없음"
UNREADABLE = "원본 폴더를 읽는 중에 바뀜. 다음에 다시 확인"

card_refresh = define_asset_job(
    "card_refresh",
    selection=AssetSelection.assets(ingest_card, dbt_build),
    description="카드 파일을 수집하고 dbt build를 실행한다",
    # 단계가 둘뿐이고 차례로 실행하므로 프로세스를 나누지 않는다.
    executor_def=in_process_executor,
)


def fingerprint(raw_dir: Path, mapping_dir: Path) -> str | None:
    """수집 결과를 바꿀 수 있는 파일과 폴더의 이름, 크기, 수정 시각의 해시.

    수집이 오류로 보는 것(잘못 둔 파일, 빈 폴더, 없는 매핑)도 넣어야 고쳤을 때 다시 실행된다.
    카드 파일이 없으면 ``None``. 파일을 열지 않으며, 읽는 중에 사라지면 ``OSError`` 를 낸다.
    """
    top = _entries(raw_dir)
    cards = _entries(raw_dir / CARD_FOLDER, depth=2)
    if not any(is_file for *_, is_file in top + cards):
        return None
    listing = [
        top,
        cards,
        _entries(raw_dir / RULES_FOLDER),
        [entry for entry in _entries(mapping_dir) if entry[0].endswith(".toml")],
    ]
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


def _current_fingerprint() -> str | None:
    return fingerprint(card.DEFAULT_RAW_DIR, card.DEFAULT_MAPPING_DIR)


@sensor(
    job=card_refresh,
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
    description="카드 파일, 개인 분류 규칙, 카드사 매핑이 바뀌고 복사가 끝나면 실행한다",
)
def card_files_changed(context: SensorEvaluationContext) -> RunRequest | SkipReason:
    try:
        current = _current_fingerprint()
    except OSError:
        # 예외에는 파일 경로가 들어 있어 저장되지 않게 한다.
        return SkipReason(UNREADABLE)
    if current is None:
        return SkipReason(NO_CARD_FILES)

    cursor = _read_cursor(context.cursor)
    settled = cursor.get("candidate") == current
    requested = cursor.get("requested")
    if current != requested and settled:
        # 실패해도 파일이 바뀔 때까지 다시 요청하지 않는다.
        context.update_cursor(json.dumps({"candidate": current, "requested": current}))
        return RunRequest()
    context.update_cursor(json.dumps({"candidate": current, "requested": requested}))
    if current == requested:
        return SkipReason("변경 없음")
    return SkipReason("변경 감지. 복사가 끝나기를 기다림")


def _read_cursor(cursor: str | None) -> dict[str, str | None]:
    return dict(json.loads(cursor)) if cursor else {}


@schedule(
    job=card_refresh,
    cron_schedule="0 8 * * 1",
    execution_timezone="Asia/Seoul",
    default_status=DefaultScheduleStatus.RUNNING,
    description="매주 월요일 08:00 KST. 꺼져 있어 놓치면 다시 켰을 때 한 번 실행한다",
)
def weekly_card_refresh(context: ScheduleEvaluationContext) -> RunRequest | SkipReason:
    try:
        if _current_fingerprint() is None:
            return SkipReason(NO_CARD_FILES)
    except OSError:
        # 읽을 수 없는 이유는 수집이 경로 없이 알린다.
        pass
    return RunRequest()
