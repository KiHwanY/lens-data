"""운동 수집. 임시 보관함의 zip에서 운동 요약만 뽑아 남기고, raw 표를 그 내용과 맞춘다."""

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from ingestion import snapshots, warehouse
from ingestion.csv_files import visible_entries
from ingestion.errors import IngestError
from ingestion.health_export import LABEL, RawExport, RawWorkout, read_export
from ingestion.raw_tables import open_raw

DEFAULT_INBOX_DIR = warehouse.REPO_ROOT / "data" / "inbox" / "health"
SNAPSHOT_FOLDER = Path("workout") / "apple_health"
# 뽑는 규칙을 고치면 올린다. 같은 zip도 다시 읽는다.
EXTRACTION_VERSION = 1
MAX_ERRORS = 20

_KST = ZoneInfo(warehouse.TIMEZONE)
_ACTIVITY = re.compile(r"HKWorkoutActivityType([A-Za-z0-9]+)")
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} [+-][0-9]{4}")
_NUMBER = re.compile(r"[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]{1,2})?")
_SECONDS = {"s": Decimal(1), "min": Decimal(60), "hr": Decimal(3600)}
_METERS = {
    "m": Decimal(1),
    "km": Decimal(1000),
    "mi": Decimal("1609.344"),
    "yd": Decimal("0.9144"),
    "ft": Decimal("0.3048"),
}
_DISTANCE_KIND = {
    "Running": "DistanceWalkingRunning",
    "Walking": "DistanceWalkingRunning",
    "Hiking": "DistanceWalkingRunning",
    "Cycling": "DistanceCycling",
    "HandCycling": "DistanceCycling",
    "Swimming": "DistanceSwimming",
}
# 단위를 잘못 읽은 값이 조용히 들어오지 않게 한다 (한 달, 1만 km)
_MAX_SECONDS = 31 * 24 * 3600
_MAX_METERS = 10_000_000


@dataclass(frozen=True)
class Workout:
    activity_type: str
    started_at: datetime
    ended_at: datetime
    duration_seconds: int
    distance_m: int | None
    recorder_key: str

    @property
    def key(self) -> tuple[str, datetime, datetime, str]:
        return (self.recorder_key, self.started_at, self.ended_at, self.activity_type)


@dataclass(frozen=True)
class Snapshot:
    extraction_version: int
    export_sha256: str
    exported_at: datetime | None
    workouts: list[Workout]


@dataclass(frozen=True)
class WorkoutResult:
    rows: int
    # 형식이 바뀌어 거리를 못 찾으면 이 수가 줄어든다
    with_distance: int
    saved: bool
    # 지난번에는 있었는데 새 내보내기에 없는 운동
    removed: int
    repeated: int
    inbox_files: int
    export_date_missing: bool


def ingest_workouts(raw_dir: Path, inbox_dir: Path) -> WorkoutResult:
    now = datetime.now(_KST)
    folder = raw_dir / SNAPSHOT_FOLDER
    path = snapshots.latest(folder, LABEL)
    current = None if path is None else _load(path)
    export_path = _find_export(inbox_dir)
    new, removed, repeated = None, 0, 0
    if export_path is not None:
        sha256 = _hash(export_path)
        if current is None or (current.export_sha256, current.extraction_version) != (
            sha256,
            EXTRACTION_VERSION,
        ):
            new, repeated = _convert(read_export(export_path), sha256)
            if current is not None:
                _reject_older(new, current)
                removed = len({w.key for w in current.workouts} - {w.key for w in new.workouts})
    # DB를 먼저 연다. 잠겨 있으면 보관 파일도 남기지 않아, 재시도가 처음과 같은 결과를 알린다.
    con = open_raw()
    try:
        if new is not None:
            path = snapshots.save(folder, _dump(new), "json", now, LABEL)
            current = new
        warehouse.sync_table(con, "raw.workout_sessions", _rows(path, current), now)
    except duckdb.Error as error:
        raise IngestError(f"DB 작업 실패 ({type(error).__name__})") from None
    finally:
        con.close()
    workouts = [] if current is None else current.workouts
    return WorkoutResult(
        rows=len(workouts),
        with_distance=sum(workout.distance_m is not None for workout in workouts),
        saved=new is not None,
        removed=removed,
        repeated=repeated,
        inbox_files=0 if export_path is None else 1,
        export_date_missing=new is not None and new.exported_at is None,
    )


def _find_export(inbox_dir: Path) -> Path | None:
    entries = visible_entries(inbox_dir)
    if len(entries) > 1:
        raise IngestError(f"{LABEL}: 임시 보관함에 {len(entries)}개가 있음. zip 하나만 둘 수 있음")
    if entries and not entries[0].is_file():
        raise IngestError(f"{LABEL}: 임시 보관함에는 폴더가 아니라 zip 파일을 넣어야 함")
    return entries[0] if entries else None


def _hash(path: Path) -> str:
    try:
        with path.open("rb") as file:
            return hashlib.file_digest(file, "sha256").hexdigest()
    except OSError:
        raise IngestError(f"{LABEL}: 파일을 읽을 수 없음") from None


def _reject_older(new: Snapshot, current: Snapshot) -> None:
    if new.exported_at and current.exported_at and new.exported_at < current.exported_at:
        raise IngestError(f"{LABEL}: 이미 수집한 것보다 오래된 내보내기임. 새로 내보내야 함")


def _convert(export: RawExport, sha256: str) -> tuple[Snapshot, int]:
    errors: list[str] = []
    exported_at = None
    if export.export_date is not None:
        try:
            exported_at = _timestamp(export.export_date)
        except ValueError:
            errors.append(f"{LABEL}: ExportDate를 해석할 수 없음")
    if not export.workouts:
        errors.append(f"{LABEL}: 운동이 없음. 내보내기 형식이 바뀌었을 수 있음")
    kept: dict[tuple[str, datetime, datetime, str], tuple[int, Workout]] = {}
    repeated = 0
    for raw in export.workouts:
        where = f"{LABEL}: {raw.line}행 Workout"
        try:
            workout = _workout(raw)
        except _FieldError as error:
            errors.append(f"{where} - {error}")
            continue
        line, first = kept.setdefault(workout.key, (raw.line, workout))
        if first is workout:
            continue
        if first != workout:
            errors.append(f"{where} - {line}행과 같은 운동인데 시간이나 거리가 다름")
        repeated += 1
    if errors:
        extra = len(errors) - MAX_ERRORS
        raise IngestError(
            errors if extra <= 0 else [*errors[:MAX_ERRORS], f"{LABEL}: 그 밖에 오류 {extra}건"]
        )
    workouts = sorted((workout for _, workout in kept.values()), key=lambda item: item.key)
    return Snapshot(EXTRACTION_VERSION, sha256, exported_at, workouts), repeated


class _FieldError(Exception):
    """속성 이름과 이유만 담는다."""


def _workout(raw: RawWorkout) -> Workout:
    values = raw.attributes
    activity = _ACTIVITY.fullmatch(values.get("workoutActivityType", ""))
    if activity is None:
        raise _FieldError("workoutActivityType을 해석할 수 없음")
    if not values.get("sourceName"):
        raise _FieldError("sourceName이 없음")
    times = {}
    for name in ("startDate", "endDate"):
        try:
            times[name] = _timestamp(values.get(name, ""))
        except ValueError:
            raise _FieldError(f"{name}를 해석할 수 없음") from None
    started_at, ended_at = times["startDate"], times["endDate"]
    if ended_at < started_at:
        raise _FieldError("endDate가 startDate보다 빠름")
    seconds: int | None = int((ended_at - started_at).total_seconds())
    if "duration" in values:
        seconds = _measure("duration", values["duration"], values.get("durationUnit"), _SECONDS)
    if seconds is None or seconds > _MAX_SECONDS:
        raise _FieldError("duration이 범위를 벗어남")
    return Workout(
        activity_type=activity[1],
        started_at=started_at,
        ended_at=ended_at,
        duration_seconds=seconds,
        distance_m=_distance(activity[1], raw),
        recorder_key=hashlib.sha256(values["sourceName"].encode()).hexdigest()[:12],
    )


def _distance(activity: str, raw: RawWorkout) -> int | None:
    kinds = [kind for kind, _, _ in raw.distances]
    if len(set(kinds)) < len(kinds):
        raise _FieldError("같은 종류의 거리가 두 번 있음")
    wanted = _DISTANCE_KIND.get(activity) or (kinds[0] if len(kinds) == 1 else None)
    meters = None
    for kind, total, unit in raw.distances:
        if kind == wanted:
            meters = _measure("거리의 sum", total, unit, _METERS)
            break
    else:
        if "totalDistance" in raw.attributes:
            meters = _measure(
                "totalDistance",
                raw.attributes["totalDistance"],
                raw.attributes.get("totalDistanceUnit"),
                _METERS,
            )
    if meters is not None and meters > _MAX_METERS:
        raise _FieldError("거리가 범위를 벗어남")
    # 거리를 재지 않는 종목에 0이 적히는 경우가 있어 '없음'으로 본다.
    return meters or None


def _measure(name: str, number: str | None, unit: str | None, units: dict[str, Decimal]) -> int:
    if unit not in units:
        raise _FieldError(f"{name}의 단위를 해석할 수 없음")
    try:
        if number is None or not _NUMBER.fullmatch(number):
            raise InvalidOperation
        return int((Decimal(number) * units[unit]).to_integral_value(ROUND_HALF_UP))
    except InvalidOperation:
        raise _FieldError(f"{name}을 숫자로 해석할 수 없음") from None


def _timestamp(text: str) -> datetime:
    if not _TIMESTAMP.fullmatch(text):
        raise ValueError
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S %z").astimezone(_KST)


def _dump(snapshot: Snapshot) -> bytes:
    return json.dumps(
        asdict(snapshot), ensure_ascii=False, indent=1, default=lambda value: value.isoformat()
    ).encode()


def _load(path: Path) -> Snapshot:
    try:
        data = json.loads(path.read_bytes())
        exported_at = data["exported_at"]
        return Snapshot(
            extraction_version=int(data["extraction_version"]),
            export_sha256=str(data["export_sha256"]),
            exported_at=None if exported_at is None else datetime.fromisoformat(exported_at),
            workouts=[
                Workout(
                    activity_type=str(item["activity_type"]),
                    started_at=datetime.fromisoformat(item["started_at"]),
                    ended_at=datetime.fromisoformat(item["ended_at"]),
                    duration_seconds=int(item["duration_seconds"]),
                    distance_m=None if item["distance_m"] is None else int(item["distance_m"]),
                    recorder_key=str(item["recorder_key"]),
                )
                for item in data["workouts"]
            ],
        )
    except (OSError, ValueError, KeyError, TypeError):
        raise IngestError(f"{LABEL}: 마지막 보관 파일을 읽을 수 없음") from None


def _rows(path: Path | None, snapshot: Snapshot | None) -> list[tuple[object, ...]]:
    if path is None or snapshot is None:
        return []
    sha256 = _hash(path)
    return [
        (
            item.activity_type,
            item.started_at,
            item.ended_at,
            item.duration_seconds,
            item.distance_m,
            item.recorder_key,
            "apple_health",
            path.name,
            sha256,
        )
        for item in snapshot.workouts
    ]
