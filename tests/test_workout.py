"""Apple 건강 내보내기 읽기와 운동 적재. 지어낸 XML만 쓴다."""

import json
import tracemalloc
import zipfile
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ingestion import health_export, snapshots, warehouse
from ingestion.__main__ import main
from ingestion.errors import DatabaseBusyError, IngestError
from ingestion.health_export import read_export
from ingestion.workout import ingest_workouts

FIXTURE = warehouse.REPO_ROOT / "tests" / "fixtures" / "health" / "export.xml"
XML = FIXTURE.read_text(encoding="utf-8")
SECRETS = ("1900-01-02", "가짜혈액형", "7777777", "김가짜", "Apple Watch", "가짜러닝앱")
ROWS = (
    "SELECT activity_type, timezone('Asia/Seoul', started_at)::VARCHAR, duration_seconds, "
    "distance_m FROM raw.workout_sessions ORDER BY started_at"
)


class Place:
    def __init__(self, root: Path) -> None:
        self.raw, self.inbox = root / "raw", root / "inbox"
        self.kept = self.raw / "workout" / "apple_health"
        self.inbox.mkdir()

    def put(self, xml: str | bytes = XML, name: str = "내보내기.zip", **others: str) -> Path:
        path = self.inbox / name
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("apple_health_export/내보내기.xml", xml)
            for member, content in others.items():
                archive.writestr(member, content)
        return path

    def run(self) -> int:
        return main(["workout", "--raw-dir", str(self.raw), "--inbox-dir", str(self.inbox)])


@pytest.fixture
def place(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Place:
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(tmp_path / "db" / "lens.duckdb"))
    monkeypatch.chdir(tmp_path)
    return Place(tmp_path)


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def one(
    attributes: str = "",
    inside: str = "",
    changes: Mapping[str, str | None] | None = None,
    **more: str | None,
) -> str:
    """운동 하나짜리 문서. ``None`` 이면 그 속성을 뺀다."""
    values: dict[str, str | None] = {
        "workoutActivityType": "HKWorkoutActivityTypeRunning",
        "sourceName": "김가짜의 Apple Watch",
        "startDate": "2026-01-05 07:00:00 +0900",
        "endDate": "2026-01-05 07:30:00 +0900",
        "duration": "30",
        "durationUnit": "min",
        **(changes or {}),
        **more,
    }
    text = " ".join(f'{name}="{value}"' for name, value in values.items() if value is not None)
    return f"<HealthData>\n<Workout {text} {attributes}>{inside}</Workout>\n</HealthData>"


def distance(kind: str, total: str, unit: str) -> str:
    name = f"HKQuantityTypeIdentifierDistance{kind}"
    return f'<WorkoutStatistics type="{name}" sum="{total}" unit="{unit}"/>'


def test_only_workout_summaries_are_kept(place: Place, capsys: pytest.CaptureFixture[str]) -> None:
    place.put()
    assert place.run() == 0
    assert query(ROWS) == [
        ("Running", "2026-01-05 00:30:00", 1_800, 5_000),
        ("TraditionalStrengthTraining", "2026-01-05 19:00:00", 2_700, None),
        ("Running", "2026-01-07 07:00:00", 2_520, 6_500),
        ("Running", "2026-01-07 07:01:00", 2_400, 6_400),
        ("Walking", "2026-01-10 07:00:00", 3_600, 4_200),
        ("Cycling", "2026-02-01 23:50:00", 5_430, 25_125),
    ]
    output = capsys.readouterr()
    assert "운동 6건을 뽑았습니다. 거리가 있는 운동은 5건입니다" in output.out
    assert "두 번 적힌 운동 1건" in output.out
    assert "zip을 지워도 됩니다" in output.out

    [kept] = place.kept.iterdir()
    stored = str(query("SELECT * FROM raw.workout_sessions"))
    for value in SECRETS:
        assert value in XML
        for text in (kept.read_text(encoding="utf-8"), stored, output.out, output.err):
            assert value not in text
    # 허용한 값만 있는지 이름으로도 고정한다. 심박이나 경로를 더하면 실패한다.
    assert set(json.loads(kept.read_bytes())["workouts"][0]) == {
        "activity_type",
        "started_at",
        "ended_at",
        "duration_seconds",
        "distance_m",
        "recorder_key",
    }


def test_repeating_changes_nothing_even_after_zip_is_deleted(place: Place) -> None:
    export = place.put()
    everything = "SELECT * REPLACE (_loaded_at::VARCHAR AS _loaded_at) FROM raw.workout_sessions"
    assert place.run() == 0
    before = sorted(map(str, query(everything)))
    export.rename(place.inbox / "다른 이름.zip")
    assert place.run() == 0
    (place.inbox / "다른 이름.zip").unlink()
    assert place.run() == 0
    assert sorted(map(str, query(everything))) == before
    assert len(list(place.kept.iterdir())) == 1

    # DB를 지워도 뽑아 둔 파일만으로 같은 운동이 만들어진다.
    warehouse.warehouse_path().unlink()
    assert place.run() == 0
    assert len(query(ROWS)) == 6


def newer(xml: str) -> str:
    changed = xml.replace("2026-02-10 09:00:00", "2026-02-11 09:00:00")
    assert changed != xml
    return changed


def test_new_export_replaces_edited_and_deleted_workouts(
    place: Place, capsys: pytest.CaptureFixture[str]
) -> None:
    place.put()
    assert place.run() == 0
    [first] = place.kept.iterdir()
    content = first.read_bytes()
    start = XML.index(' <Workout workoutActivityType="HKWorkoutActivityTypeCycling"')
    without_cycling = XML[:start] + "</HealthData>\n"
    place.put(newer(without_cycling.replace('duration="42"', 'duration="43"')))
    assert place.run() == 0
    assert "운동 1건이 새 내보내기에 없어" in capsys.readouterr().out
    rows = query(ROWS)
    assert len(rows) == 5
    assert ("Running", "2026-01-07 07:00:00", 2_580, 6_500) in rows
    assert first.read_bytes() == content
    assert len(list(place.kept.iterdir())) == 2

    # 더 오래된 내보내기는 되돌리지 않는다.
    place.put()
    assert place.run() == 1
    assert "오래된 내보내기" in capsys.readouterr().err
    assert query(ROWS) == rows
    assert len(list(place.kept.iterdir())) == 2


def test_busy_database_leaves_no_snapshot_so_retry_reports_the_same(
    place: Place, monkeypatch: pytest.MonkeyPatch
) -> None:
    place.put()
    assert place.run() == 0
    start = XML.index(' <Workout workoutActivityType="HKWorkoutActivityTypeCycling"')
    place.put(newer(XML[:start] + "</HealthData>\n"))

    def busy() -> None:
        raise DatabaseBusyError("잠김")

    with monkeypatch.context() as patch:
        patch.setattr("ingestion.snapshots.open_raw", busy)
        with pytest.raises(DatabaseBusyError):
            ingest_workouts(place.raw, place.inbox)
    assert len(list(place.kept.iterdir())) == 1
    result = ingest_workouts(place.raw, place.inbox)
    assert (result.saved, result.removed, result.rows, result.with_distance) == (True, 1, 5, 4)


def test_failed_load_is_repaired_by_the_next_run(
    place: Place, monkeypatch: pytest.MonkeyPatch
) -> None:
    place.put()

    def fail(*_: object) -> None:
        raise duckdb.IOException("가짜")

    with monkeypatch.context() as patch:
        patch.setattr(warehouse, "sync_table", fail)
        with pytest.raises(IngestError, match="DB 작업 실패"):
            ingest_workouts(place.raw, place.inbox)
    assert len(list(place.kept.iterdir())) == 1
    # zip이 그대로여서 새로 뽑지 않아도 표는 보관 파일과 맞춰야 한다.
    assert not ingest_workouts(place.raw, place.inbox).saved
    assert len(query(ROWS)) == 6


@pytest.mark.parametrize("size", [1, 7, 64, 300, 1_000])
def test_doctype_is_found_at_any_read_boundary(
    place: Place, monkeypatch: pytest.MonkeyPatch, size: int
) -> None:
    declared = "<!DOCTYPE HealthData [\n<!-- 끝이 아님 ]> -->\n<!ELEMENT Me EMPTY>\n]>\n"
    monkeypatch.setattr(health_export, "_CHUNK_BYTES", size)
    assert len(read_export(place.put(declared + one())).workouts) == 1


def test_missing_export_date_is_reported(place: Place, capsys: pytest.CaptureFixture[str]) -> None:
    place.put(one())
    assert place.run() == 0
    assert "더 오래된 파일인지 확인하지 못했습니다" in capsys.readouterr().out


def test_empty_inbox_succeeds_with_no_rows(place: Place) -> None:
    (place.inbox / ".DS_Store").touch()
    assert place.run() == 0
    assert query(ROWS) == []
    assert not place.kept.exists()


@pytest.mark.parametrize(
    ("xml", "expected"),
    [
        (one(inside=distance("WalkingRunning", "3.1", "mi")), 4_989),
        (one("totalDistance='100' totalDistanceUnit='yd'"), 91),
        # 새 형식이 있으면 옛 속성보다 먼저다.
        (
            one("totalDistance='1' totalDistanceUnit='km'", distance("WalkingRunning", "2", "km")),
            2_000,
        ),
        # 달리기에 다른 종류의 거리만 있으면 쓰지 않는다.
        (one(inside=distance("Cycling", "9", "km")), None),
        (
            one(
                inside=distance("Cycling", "9", "km"),
                workoutActivityType="HKWorkoutActivityTypeRowing",
            ),
            9_000,
        ),
        (
            one(
                inside=distance("Cycling", "9", "km") + distance("Swimming", "1", "km"),
                workoutActivityType="HKWorkoutActivityTypeOther",
            ),
            None,
        ),
        (
            one(
                inside=distance("Cycling", "9", "km") + distance("Swimming", "1500", "m"),
                workoutActivityType="HKWorkoutActivityTypeSwimming",
            ),
            1_500,
        ),
        # 거리를 재지 않는 종목에 적힌 0은 거리 없음이다.
        (one("totalDistance='0' totalDistanceUnit='km'"), None),
        # 묶음 운동의 안쪽 통계는 바깥 합계와 섞지 않는다.
        (
            one(
                inside="<WorkoutActivity>"
                + distance("WalkingRunning", "1", "km")
                + "</WorkoutActivity>"
                + distance("WalkingRunning", "5", "km")
            ),
            5_000,
        ),
    ],
)
def test_distance_from_both_formats(place: Place, xml: str, expected: int | None) -> None:
    place.put(xml)
    assert place.run() == 0
    assert query("SELECT distance_m FROM raw.workout_sessions") == [(expected,)]


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"duration": "1.5", "durationUnit": "hr"}, 5_400),
        ({"duration": "90.5", "durationUnit": "s"}, 91),
        ({"duration": None, "durationUnit": None}, 1_800),
    ],
)
def test_duration_units(place: Place, changes: dict[str, str | None], expected: int) -> None:
    place.put(one(changes=changes))
    assert place.run() == 0
    assert query("SELECT duration_seconds FROM raw.workout_sessions") == [(expected,)]


def test_other_documents_are_never_opened(place: Place, monkeypatch: pytest.MonkeyPatch) -> None:
    place.put(
        **{
            "apple_health_export/export_cda.xml": "<ClinicalDocument>7777777</ClinicalDocument>",
            "apple_health_export/workout-routes/route.gpx": "<gpx>7777777</gpx>",
            "apple_health_export/electrocardiograms/ecg.csv": "7777777",
            "__MACOSX/apple_health_export/._export.xml": "7777777",
        }
    )
    opened: list[str] = []
    original = zipfile.ZipFile.open

    def spy(self: zipfile.ZipFile, name: zipfile.ZipInfo, mode: Any = "r") -> object:
        opened.append(name.filename)
        return original(self, name, mode)

    monkeypatch.setattr(zipfile.ZipFile, "open", spy)
    assert place.run() == 0
    assert set(opened) == {"apple_health_export/내보내기.xml"}


BOMB = '<!DOCTYPE HealthData [<!ENTITY a "7777777"><!ENTITY b "&a;&a;">]>\n'
OUTSIDE = '<!DOCTYPE HealthData [<!ENTITY a SYSTEM "file:///etc/hosts">]>\n'


@pytest.mark.parametrize(
    ("xml", "reason"),
    [
        (XML[: XML.index('duration="42"')], "XML 문법이 잘못됐거나 잘림"),
        ("<Other>\n</Other>", "내보내기 문서가 0개"),
        ("<HealthData><Me 비밀='7777777'/></HealthData>", "운동이 없음"),
        (one(inside=distance("WalkingRunning", "5", "김가짜")), "2행 Workout - 거리의 sum의 단위"),
        (one(inside=distance("WalkingRunning", "김가짜", "km")), "숫자로 해석할 수 없음"),
        (one(inside=distance("WalkingRunning", "99999", "km")), "거리가 범위를 벗어남"),
        (one(inside=distance("WalkingRunning", "1", "km") * 2), "같은 종류의 거리가 두 번"),
        (one(duration="김가짜"), "2행 Workout - duration을 숫자로"),
        (one(duration="-5"), "duration을 숫자로"),
        (one(duration="nan"), "duration을 숫자로"),
        (one(durationUnit=None), "duration의 단위"),
        (one(durationUnit="hr", duration="9999"), "duration이 범위를 벗어남"),
        (one("startDate='2026-01-05 07:00:00 +0900'"), "2행 - XML 문법"),
        (one(startDate="2026-01-05 07:00:00"), "startDate를 해석할 수 없음"),
        (one(startDate="2026-13-05 07:00:00 +0900"), "startDate를 해석할 수 없음"),
        (one(endDate="2026-01-05 06:00:00 +0900"), "endDate가 startDate보다 빠름"),
        (one(sourceName=None), "sourceName이 없음"),
        (one(workoutActivityType="김가짜"), "workoutActivityType을 해석할 수 없음"),
        (BOMB + one(), "ENTITY"),
        (OUTSIDE + one(), "ENTITY"),
        ("<!DOCTYPE HealthData [" + one(), "내보내기 문서가 0개"),
        (XML.replace('value="2026-02-10', 'value="김가짜'), "ExportDate를 해석할 수 없음"),
        # 같은 운동이 다른 내용으로 두 번 적혔으면 어느 쪽이 맞는지 알 수 없다.
        (
            XML.replace('duration="45"', 'duration="44"', 1),
            "같은 운동인데 시간이나 거리가 다름",
        ),
    ],
)
def test_bad_export_changes_nothing_and_hides_values(
    place: Place, capsys: pytest.CaptureFixture[str], xml: str, reason: str
) -> None:
    place.put()
    assert place.run() == 0
    before = query(ROWS)
    capsys.readouterr()
    place.put(xml)
    assert place.run() == 1
    output = capsys.readouterr()
    assert reason in output.err
    assert "수집 실패" in output.err
    assert not [value for value in (*SECRETS, "내보내기.zip") if value in output.err + output.out]
    assert query(ROWS) == before
    assert len(list(place.kept.iterdir())) == 1


def test_line_number_counts_the_removed_doctype(
    place: Place, capsys: pytest.CaptureFixture[str]
) -> None:
    broken = XML.replace('duration="42"', 'duration="x"')
    line = broken[: broken.index('duration="x"')].count("\n") + 1
    place.put(broken)
    assert place.run() == 1
    assert f"{line}행 Workout - duration" in capsys.readouterr().err


@pytest.mark.parametrize("problem", ["not_zip", "two", "folder", "encrypted_like", "two_documents"])
def test_bad_inbox_is_reported_without_names(
    place: Place, capsys: pytest.CaptureFixture[str], problem: str
) -> None:
    if problem == "not_zip":
        (place.inbox / "김가짜.zip").write_text("7777777", encoding="utf-8")
    elif problem == "two":
        place.put()
        place.put(name="김가짜.zip")
    elif problem == "folder":
        (place.inbox / "김가짜").mkdir()
    elif problem == "encrypted_like":
        path = place.put(name="김가짜.zip")
        content = bytearray(path.read_bytes())
        # 중앙 목록과 로컬 헤더의 암호 표시를 켠다.
        content[content.index(b"PK\x01\x02") + 8] |= 1
        content[6] |= 1
        path.write_bytes(content)
    else:
        place.put(name="김가짜.zip", **{"copy.xml": one()})
    assert place.run() == 1
    output = capsys.readouterr()
    assert "건강 데이터:" in output.err
    assert not [value for value in SECRETS if value in output.err]
    assert not place.kept.exists()


def test_many_errors_are_summarized(place: Place, capsys: pytest.CaptureFixture[str]) -> None:
    bad = one(duration="x").removeprefix("<HealthData>").removesuffix("</HealthData>")
    place.put(f"<HealthData>{bad * 25}</HealthData>")
    assert place.run() == 1
    assert "그 밖에 오류 5건" in capsys.readouterr().err


def test_memory_does_not_grow_with_the_file(tmp_path: Path) -> None:
    record = '<Record type="HKQuantityTypeIdentifierHeartRate" value="7777777"/>\n'
    peaks = []
    for count in (20_000, 200_000):
        path = tmp_path / f"{count}.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("export.xml", f"<HealthData>{record * count}</HealthData>")
        tracemalloc.start()
        read_export(path)
        peaks.append(tracemalloc.get_traced_memory()[1])
        tracemalloc.stop()
    assert peaks[1] < peaks[0] * 1.5
    assert peaks[1] < 5_000_000


def test_size_limit_stops_reading(place: Place, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(health_export, "MAX_UNPACKED_BYTES", 1_000)
    with pytest.raises(IngestError, match="너무 큼"):
        read_export(place.put())


def test_snapshot_names_always_move_forward(tmp_path: Path) -> None:
    now = datetime(2026, 12, 28, 8, 0, tzinfo=UTC)
    first = snapshots.save(tmp_path, b"1", "json", now, "시험")
    assert first.name == "20261228T080000Z.json"
    earlier = snapshots.save(tmp_path, b"2", "json", datetime(2026, 1, 1, tzinfo=UTC), "시험")
    assert earlier.name == "20261228T080001Z.json"
    assert snapshots.latest(tmp_path, "시험") == earlier
    assert first.read_bytes() == b"1"
    (tmp_path / "김가짜.json").touch()
    with pytest.raises(IngestError) as caught:
        snapshots.latest(tmp_path, "시험")
    assert "김가짜" not in str(caught.value)


def test_failed_write_leaves_no_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise OSError("김가짜")

    monkeypatch.setattr(Path, "rename", fail)
    with pytest.raises(IngestError, match="쓸 수 없음"):
        snapshots.save(tmp_path, b"1", "json", datetime.now(UTC), "시험")
    assert list(tmp_path.iterdir()) == []


def test_damaged_snapshot_is_reported(place: Place, capsys: pytest.CaptureFixture[str]) -> None:
    place.kept.mkdir(parents=True)
    (place.kept / "20261228T080000Z.json").write_text("{}", encoding="utf-8")
    assert place.run() == 1
    assert "마지막 보관 파일을 읽을 수 없음" in capsys.readouterr().err


def test_changed_extraction_rule_reads_the_same_zip_again(
    place: Place, monkeypatch: pytest.MonkeyPatch
) -> None:
    place.put()
    assert ingest_workouts(place.raw, place.inbox).saved
    assert not ingest_workouts(place.raw, place.inbox).saved
    monkeypatch.setattr("ingestion.workout.EXTRACTION_VERSION", 2)
    assert ingest_workouts(place.raw, place.inbox).saved
