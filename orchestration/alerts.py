"""실패 알림. 고정된 문구만 macOS 알림 센터에 띄운다."""

import subprocess

from dagster import DefaultSensorStatus, RunFailureSensorContext, run_failure_sensor

from orchestration.automation import (
    card_refresh,
    fx_refresh,
    reading_refresh,
    weather_refresh,
    workout_refresh,
)

# 값을 끼워 넣지 않는다. 넣어야 하면 문자열로 합치지 말고 on run argv로 넘긴다.
_SCRIPTS = {
    "card_refresh": (
        'display notification "카드 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"'
    ),
    "workout_refresh": (
        'display notification "운동 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"'
    ),
    "reading_refresh": (
        'display notification "독서 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"'
    ),
    "weather_refresh": (
        'display notification "날씨 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"'
    ),
    "fx_refresh": (
        'display notification "환율 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
        'with title "Lens"'
    ),
}


def show_notification(job_name: str) -> str | None:
    """알림을 띄운다. 실패하면 예외를 내지 않고 종류만 돌려준다."""
    command = ("/usr/bin/osascript", "-e", _SCRIPTS[job_name])
    try:
        subprocess.run(command, check=True, capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as error:
        return type(error).__name__
    return None


@run_failure_sensor(
    monitored_jobs=[card_refresh, workout_refresh, reading_refresh, weather_refresh, fx_refresh],
    default_status=DefaultSensorStatus.RUNNING,
    description="데이터 갱신이 실패하면 Mac에 알린다",
)
def notify_on_failure(context: RunFailureSensorContext) -> None:
    if problem := show_notification(context.dagster_run.job_name):
        context.log.warning(f"알림을 띄우지 못함 ({problem})")
