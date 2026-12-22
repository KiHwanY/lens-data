"""카드 수집부터 월별·카테고리별 지출까지. 가짜 픽스처와 임시 DB만 쓴다."""

import os
import shutil
import subprocess
import sys
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import duckdb
import pytest

from ingestion import category_rules, warehouse
from ingestion.__main__ import main
from ingestion.card import CREATE_TABLE, DEFAULT_MAPPING_DIR

REPO = Path(__file__).resolve().parent.parent
FIXTURES = REPO / "tests" / "fixtures"
RAW = FIXTURES / "raw"
MAPPINGS = FIXTURES / "card_mappings"
TRANSFORM = REPO / "transform"
SECRETS = ("비밀가게", "7777777", "김가짜")

JAN, FEB = date(2026, 1, 1), date(2026, 2, 1)
EXPECTED_MART = [
    (JAN, "fake_a", 370_000, 0),
    (JAN, "fake_b", 33_000, 0),
    (JAN, "fake_c", 73_500, 0),
    (FEB, "fake_a", 49_900, 1),
    (FEB, "fake_c", 24_500, 0),
]
# 월, 카드사, 카테고리, 지출, 미환산 건수. 손으로 더한 값 (docs/stages/stage-2.md)
EXPECTED_CATEGORIES = [
    (JAN, "fake_a", "마트·편의점", 15_500, 0),
    (JAN, "fake_a", "문화·여가", 0, 0),
    (JAN, "fake_a", "쇼핑", 350_000, 0),
    (JAN, "fake_a", "카페·간식", 4_500, 0),
    (JAN, "fake_b", "문화·여가", 25_000, 0),
    (JAN, "fake_b", "쇼핑", 0, 0),
    (JAN, "fake_b", "의료·건강", 8_000, 0),
    (JAN, "fake_b", "카페·간식", 0, 0),
    (JAN, "fake_c", "교통·차량", 60_000, 0),
    (JAN, "fake_c", "카페·간식", 13_500, 0),
    (FEB, "fake_a", "쇼핑", -34_600, 0),
    (FEB, "fake_a", "여행", 0, 1),
    (FEB, "fake_a", "외식", 80_000, 0),
    (FEB, "fake_a", "카페·간식", 4_500, 0),
    (FEB, "fake_c", "교통·차량", -60_000, 0),
    (FEB, "fake_c", "문화·여가", 80_000, 0),
    (FEB, "fake_c", "카페·간식", 4_500, 0),
]
OCT, NOV, DEC = date(2026, 10, 1), date(2026, 11, 1), date(2026, 12, 1)
EXPECTED_SAMPLE = {
    (OCT, "교통·차량"): (135_850, 0),
    (OCT, "마트·편의점"): (151_000, 0),
    (OCT, "문화·여가"): (59_000, 0),
    (OCT, "쇼핑"): (1_290_000, 0),
    (OCT, "외식"): (64_600, 0),
    (OCT, "의료·건강"): (33_200, 0),
    (OCT, "카페·간식"): (66_700, 0),
    (NOV, "교통·차량"): (344_400, 0),
    (NOV, "마트·편의점"): (302_500, 0),
    (NOV, "문화·여가"): (44_300, 0),
    (NOV, "미분류"): (32_150, 0),
    (NOV, "쇼핑"): (240_000, 0),
    (NOV, "외식"): (121_400, 0),
    (NOV, "의료·건강"): (21_800, 0),
    (NOV, "카페·간식"): (43_500, 0),
    (DEC, "교통·차량"): (149_500, 0),
    (DEC, "마트·편의점"): (122_700, 0),
    (DEC, "문화·여가"): (26_200, 0),
    (DEC, "미분류"): (0, 1),
    (DEC, "쇼핑"): (-240_000, 0),
    (DEC, "여행"): (200_000, 0),
    (DEC, "의료·건강"): (10_400, 0),
    (DEC, "카페·간식"): (20_200, 0),
}


def ingest(raw: Path = RAW, mappings: Path = MAPPINGS) -> int:
    return main(["card", "--raw-dir", str(raw), "--mapping-dir", str(mappings)])


def dbt_build(work: Path, env: dict[str, str] | None = None, cwd: Path = REPO) -> str:
    result = subprocess.run(
        [
            str(Path(sys.executable).parent / "dbt"),
            "--no-use-colors",
            "build",
            "--project-dir",
            str(TRANSFORM),
            "--profiles-dir",
            str(TRANSFORM),
        ],
        cwd=cwd,
        env={
            **(os.environ if env is None else env),
            "DBT_TARGET_PATH": str(work / "target"),
            "DBT_LOG_PATH": str(work / "logs"),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    return result.stdout


def query(sql: str) -> list[tuple[object, ...]]:
    con = warehouse.connect(read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def mart() -> list[tuple[object, ...]]:
    return query(
        "SELECT spend_month, _source, spend_krw, unconverted_count "
        "FROM marts.fct_card_spending_monthly ORDER BY 1, 2"
    )


def categories() -> list[tuple[object, ...]]:
    return query(
        "SELECT spend_month, _source, category, spend_krw, unconverted_count "
        "FROM marts.fct_card_spending_by_category_monthly ORDER BY 1, 2, 3"
    )


def sample_categories() -> dict[tuple[object, object], tuple[object, object]]:
    return {(month, name): (spend, count) for month, _, name, spend, count in categories()}


def raw_count() -> object:
    return query("SELECT count(*) FROM raw.card_transactions")[0][0]


@pytest.fixture
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "db" / "lens.duckdb"
    monkeypatch.setenv(warehouse.DUCKDB_PATH_ENV, str(path))
    return path


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """전체 픽스처를 수집하고 빌드한 DB. 이 DB를 쓰는 테스트는 읽기만 한다."""
    work = tmp_path_factory.mktemp("built")
    path = work / "lens.duckdb"
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(warehouse.DUCKDB_PATH_ENV, str(path))
        assert ingest() == 0
        assert "PASS=65 WARN=0 ERROR=0 SKIP=0" in dbt_build(work)
        yield path


@pytest.mark.usefixtures("built")
class TestBuiltWarehouse:
    def test_monthly_spending_matches_hand_calculation(self) -> None:
        assert mart() == EXPECTED_MART
        assert raw_count() == 32
        assert query("SELECT count(*) FROM staging.stg_card__transactions") == [(24,)]

    def test_category_spending_matches_hand_calculation(self) -> None:
        assert categories() == EXPECTED_CATEGORIES
        assert query("SELECT count(*) FROM intermediate.int_card__transactions_categorized") == [
            (24,)
        ]

    def test_unclassified_command_reports_nothing_left(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert main(["unclassified"]) == 0
        assert capsys.readouterr().out == "미분류 거래 없음\n"

    def test_cancellations_and_installments(self) -> None:
        rows = query(
            "SELECT approval_number, date_trunc('month', transacted_date)::DATE, sum(spend_krw), "
            "count(*) FROM staging.stg_card__transactions WHERE approval_number IN "
            "('00000003', '00000004', '00000005', '00000007') GROUP BY 1, 2 ORDER BY 1, 2"
        )
        assert rows == [
            ("00000003", JAN, 300_000, 1),
            ("00000004", JAN, 0, 2),
            ("00000005", JAN, 50_000, 1),
            ("00000005", FEB, -50_000, 1),
            ("00000007", FEB, 80_000, 2),
        ]

    def test_identical_purchases_in_one_file_both_count(self) -> None:
        assert query(
            "SELECT count(*), sum(spend_krw) FROM staging.stg_card__transactions "
            "WHERE _source = 'fake_c' AND transacted_date = DATE '2026-01-09'"
        ) == [(2, 9_000)]

    def test_personal_values_do_not_reach_models(self) -> None:
        columns = query(
            "SELECT schema_name, table_name, column_name FROM duckdb_columns() "
            "WHERE NOT internal AND data_type = 'VARCHAR'"
        )
        assert {schema for schema, _, _ in columns} == {
            "raw",
            "seeds",
            "staging",
            "intermediate",
            "marts",
        }
        assert {column for schema, _, column in columns if schema == "marts"} == {
            "_source",
            "category",
        }
        found = {
            (schema, column, value): count
            for schema, table, column in columns
            for value in ("김가짜", "000-00-00000", "987654", "0000-1111-2222-3333")
            if (
                count := query(
                    f"SELECT count(*) FROM {schema}.{table} WHERE contains(\"{column}\", '{value}')"
                )[0][0]
            )
        }
        assert found == {("raw", "card_label", "0000-1111-2222-3333"): 15}
        assert query(
            "SELECT DISTINCT card_label, merchant_name FROM staging.stg_card__transactions "
            "WHERE approval_number = '00000007'"
        ) == [("가짜카드 ****", "가짜식당 ****")]

    def test_schemas_and_types(self) -> None:
        schemas = query("SELECT DISTINCT schema_name FROM duckdb_schemas() WHERE NOT internal")
        names = {str(name) for (name,) in schemas}
        assert {"raw", "seeds", "staging", "intermediate", "marts"} <= names
        assert not {name for name in names if name.startswith("main_")}
        types = {
            (table, column): kind
            for table, column, kind in query(
                "SELECT table_name, column_name, data_type FROM duckdb_columns() WHERE NOT internal"
            )
        }
        assert types["card_transactions", "foreign_amount"] == "DECIMAL(18,3)"
        assert types["card_transactions", "transacted_at"] == "TIMESTAMP WITH TIME ZONE"
        assert types["stg_card__transactions", "transacted_date"] == "DATE"
        assert types["stg_card__transactions", "spend_krw"] == "BIGINT"
        assert types["fct_card_spending_monthly", "spend_month"] == "DATE"
        assert types["fct_card_spending_monthly", "spend_krw"] == "BIGINT"
        assert types["fct_card_spending_monthly", "unconverted_count"] == "BIGINT"


def test_reingesting_and_renamed_copy_add_nothing(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    everything = (
        "SELECT * REPLACE (transacted_at::VARCHAR AS transacted_at, "
        "_loaded_at::VARCHAR AS _loaded_at) FROM raw.card_transactions "
        "ORDER BY _source_file_hash, _source_row_number"
    )
    assert ingest(raw) == 0
    before = query(everything)
    assert len(before) == 32
    dbt_build(tmp_path)

    assert ingest(raw) == 0
    assert "파일 6개, 신규 0행" in capsys.readouterr().out
    shutil.copyfile(raw / "card/fake_c/2026-01.csv", raw / "card/fake_c/2026-01_9.csv")
    assert ingest(raw) == 0
    assert "파일 7개, 신규 0행" in capsys.readouterr().out

    assert query(everything) == before
    dbt_build(tmp_path)
    assert mart() == EXPECTED_MART


EDGE_MAPPING = """
cancel_style = "flag"
[columns]
merchant_name = "가맹점"
amount_krw = "금액"
approval_number = "승인"
status = "상태"
card_label = "카드"
foreign_amount = "현지"
currency = "통화"
[transacted_at]
columns = ["날짜"]
format = "%Y-%m-%d"
has_time = false
[status_values]
approved = ["정상"]
cancelled = ["취소"]
"""
EDGE_HEADER = "날짜,가맹점,금액,승인,상태,카드,현지,통화"
HIDDEN_NUMBERS = [
    "010.1234.5678",
    "010/1234/5678",
    "02)1234.5678",
    "010\u20131234\u20135678",
    "010\u00a01234\u00a05678",
    "010\u30001234\u30005678",
    "010\u200b1234\u200b5678",
    "０１０-１２３４-５６７８",
]


def write_edge_files(root: Path, files: dict[str, list[str]]) -> tuple[Path, Path]:
    mappings, folder = root / "mappings", root / "raw" / "card" / "edge"
    mappings.mkdir()
    folder.mkdir(parents=True)
    (mappings / "edge.toml").write_text(EDGE_MAPPING, encoding="utf-8")
    for name, rows in files.items():
        (folder / name).write_text("\n".join([EDGE_HEADER, *rows]) + "\n", encoding="utf-8")
    return root / "raw", mappings


def test_edge_cases_in_staging(db: Path, tmp_path: Path) -> None:
    raw, mappings = write_edge_files(
        tmp_path,
        {
            "2026-01.csv": [
                # 승인번호가 겹친 서로 다른 거래. 다시 받은 파일에서 한 건만 취소된다.
                "2026-01-05,가짜마트,100,77,정상,,,",
                "2026-01-05,가짜서점,200,77,정상,,,",
                # 다시 받은 파일에서 금액이 바뀐다.
                "2026-01-06,가짜식당,1000,78,정상,,,",
                # 승인번호와 원화 금액이 모두 없는 외화 거래
                "2026-01-07,FAKE,,,정상,,10.00,USD",
            ],
            "2026-01_2.csv": [
                "2026-01-05,가짜마트,100,77,정상,,,",
                "2026-01-05,가짜서점,200,77,취소,,,",
                "2026-01-06,가짜식당,1100,78,정상,,,",
                "2026-01-07,FAKE,,,정상,,99.00,USD",
            ],
            "2026-02.csv": [
                f"2026-02-01,가짜가게 {number},1,,정상,가짜카드 {number},,"
                for number in HIDDEN_NUMBERS
            ],
        },
    )
    assert ingest(raw, mappings) == 0
    output = dbt_build(tmp_path)
    # 금액 충돌 1건과 규칙이 없는 미분류
    assert "PASS=63 WARN=2 ERROR=0 SKIP=0" in output

    assert query(
        "SELECT merchant_name, spend_krw FROM staging.stg_card__transactions "
        "WHERE approval_number = '77' ORDER BY 1"
    ) == [("가짜마트", 100), ("가짜서점", 0)]
    assert query(
        "SELECT approval_number FROM staging.stg_card__transactions WHERE has_amount_conflict"
    ) == [("78",)]
    assert query(
        "SELECT foreign_amount::VARCHAR FROM staging.stg_card__transactions "
        "WHERE merchant_name = 'FAKE' ORDER BY 1"
    ) == [("10.000",), ("99.000",)]
    assert query(
        "SELECT DISTINCT merchant_name, card_label FROM staging.stg_card__transactions "
        "WHERE transacted_date = DATE '2026-02-01'"
    ) == [("가짜가게 ****", "가짜카드 ****")]


def test_sample_card_runs_with_registered_mappings(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """README의 시험 실행. 등록된 매핑 폴더를 그대로 쓴다. 개인 규칙은 없다."""
    assert ingest(FIXTURES / "sample", DEFAULT_MAPPING_DIR) == 0
    assert "개인 분류 규칙 파일 없음" in capsys.readouterr().out
    output = dbt_build(tmp_path)
    assert "PASS=64 WARN=1 ERROR=0 SKIP=0" in output
    assert "FAKE BOOKS" not in output
    assert "FAKE BOOKS" not in (tmp_path / "logs" / "dbt.log").read_text(encoding="utf-8")
    assert sample_categories() == EXPECTED_SAMPLE
    assert main(["unclassified"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "FAKE BOOKS (업종: 해외): 1건, 32,150원, 마지막 거래 2026-11-20",
        "FAKE HOTEL (업종: 해외): 1건, 0원, 원화 금액 없음 1건, 마지막 거래 2026-12-18",
    ]
    # 픽스처를 만들 때 파이프라인과 따로 더한 값
    assert mart() == [
        (date(2026, 10, 1), "sample_card", 1_800_350, 0),
        (date(2026, 11, 1), "sample_card", 1_150_050, 0),
        (date(2026, 12, 1), "sample_card", 289_000, 1),
    ]


def test_personal_rules_can_be_added_and_removed(db: Path, tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    shutil.copytree(FIXTURES / "sample", raw)
    rules = raw / "category_rules" / "card.csv"
    rules.parent.mkdir()
    rules.write_text(
        "match_type,pattern,category\nexact,FAKE BOOKS,문화·여가\nexact,fake hotel,여행\n",
        encoding="utf-8",
    )
    assert ingest(raw, DEFAULT_MAPPING_DIR) == 0
    assert "PASS=65 WARN=0 ERROR=0 SKIP=0" in dbt_build(tmp_path)
    expected = {key: value for key, value in EXPECTED_SAMPLE.items() if key[1] != "미분류"}
    expected[NOV, "문화·여가"] = (76_450, 0)
    expected[DEC, "여행"] = (200_000, 1)
    assert sample_categories() == expected

    rules.unlink()
    assert ingest(raw, DEFAULT_MAPPING_DIR) == 0
    assert query("SELECT count(*) FROM raw.card_category_rules") == [(0,)]
    dbt_build(tmp_path)
    assert sample_categories() == EXPECTED_SAMPLE


def test_without_rules_total_is_kept_as_unclassified(db: Path, tmp_path: Path) -> None:
    shutil.copytree(RAW / "card", tmp_path / "raw" / "card")
    assert ingest(tmp_path / "raw") == 0
    assert "PASS=64 WARN=1 ERROR=0 SKIP=0" in dbt_build(tmp_path)
    rows = categories()
    assert len(rows) == 11
    assert [(row[0], row[1], row[3], row[4]) for row in rows if row[2] == "미분류"] == [
        (JAN, "fake_b", 33_000, 0),
        (JAN, "fake_c", 73_500, 0),
        (FEB, "fake_a", 15_400, 1),
        (FEB, "fake_c", 24_500, 0),
    ]
    assert mart() == EXPECTED_MART


@pytest.mark.parametrize("bad", ["rules", "transactions"])
def test_bad_rules_and_bad_transactions_block_each_other(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], bad: str
) -> None:
    assert ingest() == 0
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    category = "비밀가게" if bad == "rules" else "기타"
    amount = "100" if bad == "rules" else "백원"
    (raw / "category_rules/card.csv").write_text(
        f"match_type,pattern,category\ncontains,가짜마트,{category}\n", encoding="utf-8"
    )
    (raw / "card/fake_c/2026-03.csv").write_text(
        f"날짜,내용,금액\n2026-03-01,가짜마트,{amount}\n", encoding="utf-8"
    )
    assert ingest(raw) == 1
    err = capsys.readouterr().err
    assert ("category_rules/card.csv: 2행 category" in err) == (bad == "rules")
    assert "아무것도 적재하지 않았습니다" in err
    assert "비밀가게" not in err
    assert raw_count() == 32
    assert query("SELECT count(*) FROM raw.card_category_rules") == [(9,)]


def test_rule_failure_after_loading_is_reported_as_partial(
    db: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise duckdb.IOException("비밀가게")

    monkeypatch.setattr(category_rules, "replace_rules", fail)
    assert ingest() == 1
    err = capsys.readouterr().err
    assert "거래는 적재했지만 분류 규칙은 반영하지 못함" in err
    assert "아무것도 적재하지 않았습니다" not in err
    assert "비밀가게" not in err
    assert raw_count() == 32


def test_misspelled_rules_folder_is_reported(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    assert ingest(raw) == 0
    assert "쓰지 않는 폴더" not in capsys.readouterr().out
    (raw / "category_rules").rename(raw / "비밀가게")
    assert ingest(raw) == 0
    out = capsys.readouterr().out
    assert "쓰지 않는 폴더가 1개" in out
    assert "비밀가게" not in out


def test_unclassified_needs_database_and_models(
    db: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["unclassified"]) == 1
    assert "DB가 없음" in capsys.readouterr().err
    assert ingest() == 0
    assert main(["unclassified"]) == 1
    err = capsys.readouterr().err
    assert "dbt build를 먼저 실행" in err
    assert "수집 실패" not in err
    assert str(db) not in err


def test_build_without_ingestion_fails_and_empty_raw_succeeds(db: Path, tmp_path: Path) -> None:
    warehouse.connect().close()
    with pytest.raises(AssertionError, match="ERROR=2"):
        dbt_build(tmp_path)
    con = warehouse.connect()
    con.execute("CREATE SCHEMA raw")
    con.execute(CREATE_TABLE)
    con.execute(category_rules.CREATE_TABLE)
    con.close()
    assert "PASS=65 WARN=0 ERROR=0 SKIP=0" in dbt_build(tmp_path)
    assert mart() == []


def test_lines_before_header_and_long_error_lists_are_reported(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = tmp_path / "raw/card/fake_c"
    folder.mkdir(parents=True)
    path = folder / "2026-03.csv"
    other_table = "일자,이름,원\n2026-03-01,비밀가게,7777777\n"
    path.write_text(f"{other_table}날짜,내용,금액\n2026-03-01,가짜마트,1\n", encoding="utf-8")
    assert ingest(tmp_path / "raw") == 0
    out = capsys.readouterr().out
    assert "안내·합계 2줄" in out
    assert "헤더 앞에 3칸 이상 채워진 줄이 2개" in out
    assert "비밀가게" not in out

    path.write_text("날짜,내용,금액\n" + "2026-03-01,가짜마트,x\n" * 23, encoding="utf-8")
    assert ingest(tmp_path / "raw") == 1
    err = capsys.readouterr().err
    assert err.count("원 단위 정수가 아님") == 20
    assert "그 밖에 오류 3건" in err


def test_result_does_not_depend_on_ingestion_order(db: Path, tmp_path: Path) -> None:
    later = tmp_path / "later"
    for name in (
        "fake_a/2026-01_2026-02.csv",
        "fake_b/2026-01_2.csv",
        "fake_c/2026-01_2026-02.csv",
    ):
        target = later / "card" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(RAW / "card" / name, target)
    assert ingest(later) == 0
    assert ingest() == 0
    dbt_build(tmp_path)
    assert mart() == EXPECTED_MART


@pytest.mark.parametrize("encoding", ["utf-8-sig", "cp949"])
def test_other_encodings_give_same_result(db: Path, tmp_path: Path, encoding: str) -> None:
    raw = tmp_path / "raw"
    for path in RAW.rglob("*.csv"):
        target = raw / path.relative_to(RAW)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_text(encoding="utf-8").encode(encoding))
    assert ingest(raw) == 0
    dbt_build(tmp_path)
    assert mart() == EXPECTED_MART
    assert categories() == EXPECTED_CATEGORIES


GOOD_ROW = "2026-01-09,비밀가게,7777777"
FAKE_A_HEADER = (RAW / "card/fake_a/2026-01.csv").read_text(encoding="utf-8").splitlines()[2]


@pytest.mark.parametrize(
    ("name", "content", "expected"),
    [
        ("fake_c/2026-03.csv", GOOD_ROW, "필요한 컬럼을 찾지 못함: 날짜, 내용, 금액"),
        ("fake_c/2026-03.csv", "날짜,내용\n2026-01-09,비밀가게", "필요한 컬럼을 찾지 못함"),
        ("fake_c/2026-03.csv", "", "빈 파일"),
        ("fake_c/2026-03.csv", "날짜,내용,금액\n", "거래가 없음"),
        ("fake_c/2026-03.csv", "날짜,내용,금액\n2026-01-09,비밀가게,7777777원정", "2행 금액"),
        ("fake_c/2026-03.csv", "날짜,내용,금액\n비밀가게,김가짜,7777777", "2행 날짜"),
        ("fake_c/2026-03.csv", '{"내용": "비밀가게", "금액": 7777777}', "찾지 못함"),
        ("fake_c/2026-03.xlsx", GOOD_ROW, "엑셀 파일은 지원하지 않음"),
        ("fake_c/2026-03.csv", '날짜,내용,금액\n2026-01-09,"비밀가게,7777777', "CSV 형식이 잘못됨"),
        (
            "fake_c/2026-03.csv",
            f"날짜,내용,금액\n{GOOD_ROW}".encode("utf-16"),
            "글자를 읽을 수 없음",
        ),
        ("fake_c/김가짜_7777777.csv", f"날짜,내용,금액\n{GOOD_ROW}", "이름순 1번째 항목"),
        (
            "fake_a/2026-03.csv",
            f"{FAKE_A_HEADER}\n2026.01.05,09:10,비밀가게,1,비밀가게,1,,,,,,김가짜,,,",
            "2행 구분 - 매핑에 정의하지 않은 상태값",
        ),
        ("fake_c/2026-03.csv", b"PK\x03\x04" + GOOD_ROW.encode(), "엑셀 파일은 지원하지 않음"),
        ("비밀가게/2026-03.csv", GOOD_ROW, "card 폴더의 이름순 1번째 항목"),
        ("김가짜.csv", GOOD_ROW, "카드사 폴더 아래에 있어야 함"),
    ],
)
def test_bad_input_fails_without_loading_or_leaking(
    db: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    name: str,
    content: str | bytes,
    expected: str,
) -> None:
    assert ingest() == 0
    capsys.readouterr()
    path = tmp_path / "raw" / "card" / name
    path.parent.mkdir(parents=True)
    path.write_bytes(content if isinstance(content, bytes) else content.encode())

    assert ingest(tmp_path / "raw") == 1

    output = capsys.readouterr()
    assert expected in output.err
    assert str(tmp_path) not in output.out + output.err
    assert not [secret for secret in SECRETS if secret in output.out + output.err]
    assert raw_count() == 32


def test_one_bad_file_blocks_the_good_one(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    folder = tmp_path / "raw/card/fake_c"
    folder.mkdir(parents=True)
    (folder / "2026-03.csv").write_text("날짜,내용,금액\n2026-03-01,가짜마트,100\n", "utf-8")
    (folder / "2026-04.csv").write_text("날짜,내용,금액\n2026-04-01,가짜마트,백원\n", "utf-8")

    assert ingest(tmp_path / "raw") == 1

    err = capsys.readouterr().err
    assert "2026-04.csv" in err
    assert "2026-03.csv" not in err
    assert not db.exists()


def test_changed_mapping_is_not_silently_ignored(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert ingest() == 0
    mappings = tmp_path / "mappings"
    shutil.copytree(MAPPINGS, mappings)
    path = mappings / "fake_a.toml"
    text = path.read_text(encoding="utf-8")
    path.write_text(text.replace('merchant_category = "업종"\n', ""), encoding="utf-8")

    assert ingest(mappings=mappings) == 1

    err = capsys.readouterr().err
    assert "fake_a/2026-01.csv: 이미 적재된 내용과 해석 결과가 다름" in err
    assert "처음부터 다시 만들어야 함" in err
    assert raw_count() == 32


def test_same_content_in_two_card_folders_fails(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    raw, mappings = tmp_path / "raw", tmp_path / "mappings"
    shutil.copytree(MAPPINGS, mappings)
    shutil.copyfile(mappings / "fake_c.toml", mappings / "fake_d.toml")
    for source in ("fake_c", "fake_d"):
        (raw / "card" / source).mkdir(parents=True)
        shutil.copyfile(RAW / "card/fake_c/2026-01.csv", raw / "card" / source / "2026-01.csv")

    assert ingest(raw, mappings) == 1
    assert "fake_d/2026-01.csv: 같은 내용의 파일이 다른 카드사" in capsys.readouterr().err


def test_missing_source_file_is_reported(
    db: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert ingest() == 0
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    (raw / "card/fake_b/2026-01.csv").unlink()
    assert ingest(raw) == 0
    assert "원본 폴더에 없는 파일이 1개" in capsys.readouterr().out


def test_locked_database_reports_without_path(
    db: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse() -> duckdb.DuckDBPyConnection:
        raise duckdb.IOException(f"Could not set lock on file {db}")

    monkeypatch.setattr(warehouse, "connect", refuse)
    assert ingest() == 1
    err = capsys.readouterr().err
    assert "사용 중일 수 있음" in err
    assert str(db) not in err


def test_unexpected_error_hides_message(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def explode(*_: object) -> None:
        raise RuntimeError("비밀가게 7777777")

    monkeypatch.setattr("ingestion.__main__.ingest_cards", explode)
    assert ingest() == 1
    err = capsys.readouterr().err
    assert "RuntimeError" in err
    assert not [secret for secret in SECRETS if secret in err]


def test_both_tools_read_database_path_from_dotenv(tmp_path: Path) -> None:
    path = tmp_path / "from_dotenv.duckdb"
    (tmp_path / ".env").write_text(f"{warehouse.DUCKDB_PATH_ENV}={path}\n", encoding="utf-8")
    env = {key: value for key, value in os.environ.items() if key != warehouse.DUCKDB_PATH_ENV}
    command = [sys.executable, "-m", "ingestion", "card"]
    options = ["--raw-dir", str(RAW), "--mapping-dir", str(MAPPINGS)]
    subprocess.run(
        [*command, *options],
        cwd=tmp_path,
        env={**env, "PYTHONPATH": str(REPO)},
        check=True,
        capture_output=True,
    )
    dbt_build(tmp_path, env=env, cwd=tmp_path)

    con = duckdb.connect(str(path), read_only=True)
    try:
        assert con.execute(
            "SELECT sum(spend_krw) FROM marts.fct_card_spending_monthly"
        ).fetchone() == (550_900,)
    finally:
        con.close()
