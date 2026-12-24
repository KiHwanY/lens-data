"""수집 오류. 메시지에는 파일의 값, 헤더, 전체 경로를 싣지 않는다."""

import traceback
from collections.abc import Sequence


class IngestError(Exception):
    """수집을 중단시키는 오류 모음. ``messages`` 는 그대로 출력해도 안전하다."""

    def __init__(self, messages: str | Sequence[str]) -> None:
        self.messages = [messages] if isinstance(messages, str) else list(messages)
        super().__init__("\n".join(self.messages))


class DatabaseBusyError(IngestError):
    """DB를 열지 못했다. 다른 프로그램이 닫으면 다시 실행해 해결된다."""


class SourceUnavailableError(IngestError):
    """외부 서버가 잠시 응답하지 않는다. 나중에 다시 실행하면 해결될 수 있다."""


class PartialIngestError(IngestError):
    """거래는 적재했지만 뒤의 작업이 실패했다. 다시 실행하면 맞춰진다."""


def describe_unexpected(error: Exception) -> str:
    """예상하지 못한 예외의 종류와 위치. 예외 메시지에는 값이 들어갈 수 있어 뺀다."""
    frames = [
        f"{frame.f_globals.get('__name__', '?')}:{line}"
        for frame, line in traceback.walk_tb(error.__traceback__)
    ]
    ours = [place for place in frames if place.startswith(("ingestion.", "reports.", "__main__:"))]
    return f"예상하지 못한 오류: {type(error).__name__} ({ours[-1] if ours else '위치 모름'})"
