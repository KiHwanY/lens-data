"""수집 오류. 메시지에는 파일의 값, 헤더, 전체 경로를 싣지 않는다."""

from collections.abc import Sequence


class IngestError(Exception):
    """수집을 중단시키는 오류 모음. ``messages`` 는 그대로 출력해도 안전하다."""

    def __init__(self, messages: str | Sequence[str]) -> None:
        self.messages = [messages] if isinstance(messages, str) else list(messages)
        super().__init__("\n".join(self.messages))


class PartialIngestError(IngestError):
    """거래는 적재했지만 뒤의 작업이 실패했다. 다시 실행하면 맞춰진다."""
