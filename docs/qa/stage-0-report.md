# Stage 0 QA 보고서

- 실행 일시(KST): 2026-12-22 11:17 ~ 11:18 (`date` 로 확인)
- 대상: `main` 브랜치, 첫 커밋 전(커밋 해시 없음). 스테이징된 작업 트리, 미스테이징 변경 없음
- 종합 판정: **통과** (AC1~AC10 통과. Dagster 시나리오는 0단계에 해당 없음)

## 완료 기준

| 기준 | 결과 | 근거 |
| --- | --- | --- |
| AC1 의존성 동기화와 import | 통과 | `uv sync --locked` 종료 0 (126개 패키지 확인). import 명령 종료 0, 출력 `(3, 13)` |
| AC2 ruff | 통과 | `ruff check .` 종료 0, "All checks passed!". `ruff format --check .` 종료 0, "12 files already formatted" |
| AC3 mypy | 통과 | `uv run mypy` 종료 0, "no issues found in 4 source files" |
| AC4 pytest | 통과 | 종료 0, 16 passed, 실패 0, 건너뜀 0. T3 표의 6개 시나리오에 해당하는 테스트 모두 PASSED |
| AC5 dbt build 2회 | 통과 | `LENS_DUCKDB_PATH` 를 임시 파일로 지정. 1회차와 2회차 모두 종료 0, `PASS=6 WARN=0 ERROR=0 SKIP=0` (모델 1, 테스트 5). 파일 생성 판정 근거는 아래 참고 |
| AC6 무시 규칙 | 통과 | 무시 대상 5개가 모두 규칙과 함께 출력(종료 0). `git check-ignore .env.example` 종료 1 |
| AC7 git 추적 상태 | 통과 | `git ls-files data` 는 `.gitkeep` 2줄뿐. `git status` 에 `.gitkeep` 외의 `data/` 경로, `*.duckdb`, `.env` 0건 (`.env.example` 은 허용 대상). 검사 전후 status 동일 |
| AC8 pandas 부재 | 통과 | `grep -c` 출력 `0`, 종료 1(정상). `numpy` 도 0건 |
| AC9 dbt 통계 끄기 | 통과 | `transform/dbt_project.yml:12` 1건 |
| AC10 버전 문서 | 통과 | V1~V7 결과가 모두 기재됨(V8은 0단계 범위 밖). 2절의 polars, pyarrow, duckdb, dbt-core, dbt-duckdb, dagster, dagster-webserver, dagster-dbt, pandera, pytest, ruff, mypy 버전이 `uv.lock` 과 일치. Python 3.13.18, uv 0.14.0 도 일치 |

### AC5 의 "`data/warehouse/lens.duckdb` 생성" 판정 근거

사용자의 `data/warehouse/` 에 쓰지 않기 위해 기본 경로로는 이 저장소에서 빌드하지 않았다.

- 구현 때 만들어진 `data/warehouse/lens.duckdb` 가 존재함을 확인했다 (274,432 바이트, 2026-12-22 11:13:54). 파일은 열지 않았고, QA 전후 SHA-256 이 같다.
- 보조 확인: `transform/` 을 스크래치패드에 복사해 환경변수 없이 `dbt build` 를 실행했다. 종료 0, `PASS=6`, 복사본의 `data/warehouse/lens.duckdb` 가 생성됐다 (미리 만든 빈 `data/warehouse/` 폴더 안).

## 필수 시나리오

| 시나리오 | 결과 | 근거 |
| --- | --- | --- |
| 1. 재수집 멱등성 | 통과 (테스트 코드 수준) | 임시 DB에 임시 스크립트로 측정. 회차마다 연결을 새로 열었다. 1회차 삽입 5 / 총 5행, 2회차 삽입 0 / 총 5행, 이름만 바꾼 사본 삽입 0 / 총 5행. `_loaded_at` 은 1종이며 최초 값 유지, 금액 합 22,700 유지 |
| 2. 잘못된 형식 파일 | 통과 (테스트 코드 수준) | 아래 표. 모두 종료 1, 행 수 5 → 5 로 부분 적재 없음. 빈 테이블에서 0행 유지는 pytest 로 확인 |
| 3. `dbt build` 전체 테스트 | 통과 | AC5. 2회 모두 테스트 5/5 PASS |
| 4. Dagster 잡 end-to-end | 해당 없음 | 0단계에는 Dagster 자산과 잡이 없다 (3단계에서 생성). 패키지 import 만 AC1 에서 확인 |

0단계에는 실제 수집 파이프라인이 없다. 시나리오 1, 2 의 CSV 파서와 Pandera 스키마는 `tests/test_warehouse.py` 의 `read_sample` 이고, 실제 코드는 적재 함수 `ingestion/warehouse.py` 의 `load_idempotent` 뿐이다. 1단계에서 실제 파서가 생기면 다시 검증해야 한다.

### 잘못된 파일 투입 결과 (모두 가짜 데이터)

| 입력 | 종료 코드 | 에러 메시지 | 적재 후 행 수 |
| --- | --- | --- | --- |
| 숫자가 아닌 금액 (픽스처) | 1 | `SampleFormatError: sample_transactions_invalid.csv: amount_krw 2행` | 5 |
| 잘못된 날짜 형식 | 1 | `SampleFormatError: bad_date.csv: transacted_at 2행` | 5 |
| 소수 금액 | 1 | `SampleFormatError: bad_decimal.csv: amount_krw 2행` | 5 |
| 다른 헤더 | 1 | `ColumnNotFoundError: unable to find column "거래일시"` | 5 |
| CSV 자리에 JSON | 1 | 위와 같은 종류 (`col("거래일시")` 평가 실패) | 5 |
| 빈 파일 | 1 | `NoDataError: empty CSV` | 5 |
| 헤더 없는 CSV | 1 | `ColumnNotFoundError`, 첫 행의 값이 메시지에 노출됨 (아래 특이사항 1) | 5 |

## 특이사항 (0단계 AC 실패는 아니며 1단계에서 다룰 것)

1. **헤더 없는 CSV 를 넣으면 첫 행의 값이 에러 메시지에 그대로 나온다.** `read_sample` 이 컬럼 누락을 값 없는 오류로 바꾸지 않아 Polars 예외의 `valid columns` 목록이 출력된다. 실제 카드 CSV라면 거래 내용이 로그에 남는다. 1단계 파서는 읽기 전에 헤더를 검사하고, Polars 예외를 값 없는 오류로 감싸야 한다.
   - 사전 조건: 헤더 없이 `2026-03-01 10:00:00,가짜서점,1000` 형태의 줄만 있는 CSV
   - 명령: `read_sample(<파일>, loaded_at)` 호출
   - 기대: 파일 이름과 원인만 담긴 오류
   - 실제: `unable to find column "거래일시"; valid columns: ["2026-03-01 10:00:00", "가짜서점", "1000"]`
2. 컬럼 누락, JSON, 빈 파일의 오류에는 파일 이름이 담긴 전용 메시지가 없다. 여러 파일을 처리하는 1단계에서는 파일 이름을 붙여야 원인을 바로 알 수 있다.
3. AC10 은 문서의 기재 여부와 버전 일치를 확인했다. V4 의 "확장 자동 설치·로드를 끈 상태" 조건은 QA 에서 따로 재현하지 않았다.

## 실패 재현 절차

실패한 완료 기준과 필수 시나리오가 없다.

## 실행 환경 메모

- 임시 DB, 스크립트, 가짜 입력 파일: `/private/tmp/claude-501/s/374280199450/scratchpad/qa/`
- 실제 `data/raw/` 에는 `.gitkeep` 만 있었다. git 상태는 바꾸지 않았다 (이 보고서가 미추적 파일로 추가됨).
