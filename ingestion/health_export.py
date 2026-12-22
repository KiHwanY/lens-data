"""Apple 건강의 내보내기 zip에서 운동만 읽는다.

zip에는 건강 기록 전체가 있다. 허용 목록에 있는 태그와 속성만 보고 나머지는 해석하지 않는다.
오류에는 줄 번호와 이유만 싣는다. 값, 기기 이름, zip과 그 안의 파일 이름은 싣지 않는다.
"""

import re
import zipfile
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import IO
from xml.parsers import expat

from ingestion.errors import IngestError

LABEL = "건강 데이터"
ROOT = "HealthData"
DISTANCE_PREFIX = "HKQuantityTypeIdentifierDistance"
MAX_UNPACKED_BYTES = 10 * 1024**3
MAX_PROLOG_BYTES = 1024**2
_CHUNK_BYTES = 64 * 1024
# 임상 문서. 열지 않는다.
_CLINICAL_DOCUMENT = "export_cda.xml"
_DOCTYPE_END = re.compile(rb"\]\s*>")
# 아직 끝까지 읽지 못한 주석도 가린다.
_COMMENT = re.compile(rb"<!--.*?(?:-->|\Z)", re.DOTALL)
_ROOT_TAG = re.compile(rb"<([A-Za-z_][\w.-]*)[\s/>]")

_WORKOUT_ATTRIBUTES = (
    "workoutActivityType",
    "sourceName",
    "startDate",
    "endDate",
    "duration",
    "durationUnit",
    "totalDistance",
    "totalDistanceUnit",
)


@dataclass(frozen=True)
class RawWorkout:
    """파일에 적힌 그대로의 운동. 허용한 속성만 있다."""

    line: int
    attributes: dict[str, str]
    # (통계 종류, sum, unit). 거리만 담는다.
    distances: list[tuple[str, str | None, str | None]] = field(default_factory=list)


@dataclass
class RawExport:
    export_date: str | None = None
    workouts: list[RawWorkout] = field(default_factory=list)


def read_export(path: Path) -> RawExport:
    """zip을 디스크에 풀지 않고 흘려 읽는다."""
    try:
        with zipfile.ZipFile(path) as archive:
            member = _find_main_document(archive)
            with archive.open(member) as stream:
                return _parse(_chunks(stream))
    except (zipfile.BadZipFile, zlib.error, EOFError):
        raise IngestError(f"{LABEL}: zip 파일이 아니거나 손상됨") from None
    except (NotImplementedError, RuntimeError):
        raise IngestError(f"{LABEL}: 열 수 없는 zip (암호 또는 압축 방식)") from None
    except OSError:
        raise IngestError(f"{LABEL}: 파일을 읽을 수 없음") from None


def _find_main_document(archive: zipfile.ZipFile) -> zipfile.ZipInfo:
    """최상위가 ``HealthData`` 인 XML. 파일 이름은 기기 언어에 따라 달라 기대지 않는다."""
    found = []
    for member in archive.infolist():
        name = PurePosixPath(member.filename).name.lower()
        if member.is_dir() or not name.endswith(".xml") or name.startswith("."):
            continue
        if name == _CLINICAL_DOCUMENT:
            continue
        with archive.open(member) as stream:
            if _root_name(_chunks(stream)) == ROOT:
                found.append(member)
    if len(found) != 1:
        raise IngestError(f"{LABEL}: 건강 앱의 내보내기 문서가 {len(found)}개. 하나여야 함")
    return found[0]


def _chunks(stream: IO[bytes]) -> Iterator[bytes]:
    total = 0
    while chunk := stream.read(_CHUNK_BYTES):
        total += len(chunk)
        if total > MAX_UNPACKED_BYTES:
            raise IngestError(f"{LABEL}: 압축을 푼 크기가 너무 큼")
        yield chunk


def _root_name(chunks: Iterator[bytes]) -> str | None:
    """첫 태그의 이름. 형식을 알 수 없으면 ``None``."""
    head = b""
    for chunk in chunks:
        head += chunk
        try:
            start = _root_offset(head)
        except IngestError:
            return None
        if start is not None:
            found = _ROOT_TAG.match(head, start)
            if found is not None:
                return found[1].decode()
        if len(head) > MAX_PROLOG_BYTES:
            return None
    return None


def _without_doctype(chunks: Iterator[bytes]) -> Iterator[bytes]:
    """첫 태그 앞의 ``DOCTYPE`` 블록을 같은 수의 줄바꿈으로 바꿔 줄 번호를 지킨다.

    선언을 해석하지 않으므로 엔티티 공격이 생길 수 없고, 선언의 문법 오류도 문제가 되지 않는다.
    """
    head = b""
    for chunk in chunks:
        head += chunk
        start = _root_offset(head)
        if start is not None:
            break
        if len(head) > MAX_PROLOG_BYTES:
            raise IngestError(f"{LABEL}: 문서의 앞부분이 너무 김")
    else:
        raise IngestError(f"{LABEL}: XML 문서가 아니거나 앞부분이 잘림")
    prolog = head[:start]
    if b"<!ENTITY" in prolog:
        raise IngestError(f"{LABEL}: 허용하지 않는 선언(ENTITY)이 있음")
    # 앞부분에는 쓸 정보가 없다. 줄 수만 남긴다.
    yield b"\n" * prolog.count(b"\n") + head[start:]
    yield from chunks


def _root_offset(head: bytes) -> int | None:
    """첫 태그의 위치. 아직 다 읽지 않았으면 ``None``."""
    at = 3 if head.startswith(b"\xef\xbb\xbf") else 0
    while True:
        while at < len(head) and head[at : at + 1].isspace():
            at += 1
        rest = head[at : at + 9]
        if len(rest) < 9:
            return None
        if rest.startswith(b"<?"):
            end = head.find(b"?>", at) + 2
        elif rest.startswith(b"<!--"):
            end = head.find(b"-->", at) + 3
        elif rest == b"<!DOCTYPE":
            end = _doctype_end(head, at)
        elif rest.startswith(b"<") and not rest.startswith(b"<!"):
            return at
        else:
            raise IngestError(f"{LABEL}: XML 문서가 아님")
        if end <= at:
            return None
        at = end


def _doctype_end(head: bytes, at: int) -> int:
    opened, closed = head.find(b"[", at), head.find(b">", at)
    if opened < 0 or 0 <= closed < opened:
        return closed + 1
    # 주석 속의 ]> 에 속지 않도록 같은 길이로 가린다.
    masked = _COMMENT.sub(lambda comment: b" " * len(comment[0]), head[at:])
    found = _DOCTYPE_END.search(masked)
    return at + found.end() if found else 0


def _parse(chunks: Iterator[bytes]) -> RawExport:
    export = RawExport()
    path: list[str] = []
    parser = expat.ParserCreate()

    def start(name: str, attributes: dict[str, str]) -> None:
        if not path and name != ROOT:
            raise IngestError(f"{LABEL}: 최상위 태그가 다름")
        if path == [ROOT]:
            if name == "Workout":
                kept = {key: attributes[key] for key in _WORKOUT_ATTRIBUTES if key in attributes}
                export.workouts.append(RawWorkout(parser.CurrentLineNumber, kept))
            elif name == "ExportDate":
                export.export_date = attributes.get("value")
        elif path == [ROOT, "Workout"] and name == "WorkoutStatistics":
            # 여러 종목을 묶은 운동은 WorkoutActivity 안에도 통계가 있다. 바로 아래의 합계만 본다.
            kind = attributes.get("type", "")
            if kind.startswith(DISTANCE_PREFIX):
                export.workouts[-1].distances.append(
                    (
                        kind.removeprefix("HKQuantityTypeIdentifier"),
                        attributes.get("sum"),
                        attributes.get("unit"),
                    )
                )
        path.append(name)

    def end(_: str) -> None:
        path.pop()

    def refuse(*_: object) -> None:
        raise IngestError(f"{LABEL}: 허용하지 않는 선언(DOCTYPE)이 있음")

    parser.StartElementHandler = start
    parser.EndElementHandler = end
    # 앞부분은 이미 잘라냈다. 그래도 남아 있으면 읽지 않는다.
    parser.StartDoctypeDeclHandler = refuse
    try:
        for chunk in _without_doctype(chunks):
            parser.Parse(chunk, False)
        parser.Parse(b"", True)
    except expat.ExpatError as error:
        raise IngestError(f"{LABEL}: {error.lineno}행 - XML 문법이 잘못됐거나 잘림") from None
    return export
