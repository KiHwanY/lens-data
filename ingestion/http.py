"""외부로 나가는 유일한 길. 정해진 주소에서 GET으로 받기만 한다.

날씨 주소에는 위치가 들어 있다. 오류에는 소스와 상태 코드만 싣는다. 주소, 응답, 원래 예외는
싣지 않는다.
"""

import os
import ssl
import urllib.error
import urllib.request
from email.message import Message
from http.client import HTTPException
from typing import IO

import certifi

from ingestion.errors import IngestError, SourceUnavailableError

OFFLINE_ENV = "LENS_OFFLINE"
MAX_BYTES = 20 * 1024**2
TIMEOUT_SECONDS = 30
_USER_AGENT = "python-data-fetch/1"


def is_offline() -> bool:
    """외부 요청을 껐는지. 잘못 적어도 요청이 나가지 않도록 ``0`` 만 끄지 않은 것으로 본다."""
    return os.environ.get(OFFLINE_ENV, "").strip() not in ("", "0")


def get(url: str, label: str) -> bytes:
    """응답 본문을 돌려준다. 기다리면 해결될 실패만 ``SourceUnavailableError`` 이다."""
    if is_offline():
        raise IngestError(f"{label}: 외부 요청이 꺼져 있음")
    try:
        status, declared, body = _request(url)
    except urllib.error.HTTPError as error:
        status = error.code
        error.close()
        if status == 429 or status >= 500:
            raise SourceUnavailableError(f"{label}: HTTP {status}") from None
        raise IngestError(f"{label}: HTTP {status}") from None
    except (OSError, HTTPException) as error:
        if isinstance(getattr(error, "reason", error), ssl.SSLCertVerificationError):
            raise IngestError(f"{label}: 서버의 인증서를 확인할 수 없음") from None
        raise SourceUnavailableError(f"{label}: 서버가 응답하지 않음") from None
    if status != 200:
        raise IngestError(f"{label}: HTTP {status}")
    if len(body) > MAX_BYTES:
        raise IngestError(f"{label}: 응답이 너무 큼")
    if declared is not None and declared != str(len(body)):
        raise SourceUnavailableError(f"{label}: 응답이 중간에 끊김")
    return body


def _request(url: str) -> tuple[int, str | None, bytes]:
    """(상태 코드, Content-Length, 본문). 테스트는 이 함수를 바꿔 네트워크를 막는다."""
    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=certifi.where())),
        _NoRedirect,
    )
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    with opener.open(request, timeout=TIMEOUT_SECONDS) as response:
        return response.status, response.headers.get("Content-Length"), response.read(MAX_BYTES + 1)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """따라가면 위치가 다른 서버로 갈 수 있다. 3xx는 ``HTTPError`` 가 된다."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> None:
        return None
