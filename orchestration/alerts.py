"""실패 알림. 고정된 문구만 macOS 알림 센터에 띄운다."""

import subprocess

from dagster import DefaultSensorStatus, RunFailureSensorContext, run_failure_sensor

from orchestration.automation import card_refresh

# 값을 끼워 넣지 않는다. 넣어야 하면 문자열로 합치지 말고 on run argv로 넘긴다.
_SCRIPT = (
    'display notification "카드 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요." '
    'with title "Lens"'
)
COMMAND = ("/usr/bin/osascript", "-e", _SCRIPT)


def show_notification() -> str | None:
    """알림을 띄운다. 실패하면 예외를 내지 않고 종류만 돌려준다."""
    try:
        subprocess.run(COMMAND, check=True, capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as error:
        return type(error).__name__
    return None


@run_failure_sensor(
    monitored_jobs=[card_refresh],
    default_status=DefaultSensorStatus.RUNNING,
    description="card_refresh가 실패하면 Mac에 알린다",
)
def notify_on_failure(context: RunFailureSensorContext) -> None:
    if problem := show_notification():
        context.log.warning(f"알림을 띄우지 못함 ({problem})")
