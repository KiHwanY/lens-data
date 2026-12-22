# Stage 0. 기반

> 상태: 완료 (2026-12-22). QA 결과: `docs/qa/stage-0-report.md`
> 버전과 근거: `docs/decisions/001-tooling.md`

## 목표

규칙에 맞는 Python 데이터 프로젝트 뼈대를 세팅하고 도구 호환성을 확정한다.

## 범위 / 범위 밖

- 범위: uv 프로젝트, 품질 도구, 폴더 구조, 보안 관련 git 설정, DuckDB 연결과 적재 테스트, 최소 dbt 프로젝트, 도구 버전 문서
- 범위 밖: 실제 소스 수집, 실제 mart, Dagster 자산(패키지 설치와 import 확인만 한다), Evidence 프로젝트(`reports/` 는 빈 폴더), CI

## 설계

### 데이터 흐름

두 경로는 0단계에서 서로 연결하지 않는다. 연결은 1단계에서 한다.

```
적재 테스트: tests/fixtures/sample_transactions.csv → Polars → Pandera 검증 → 임시 DuckDB 파일의 raw.sample_transactions
dbt 확인:   행이 없는 staging 모델 → data/warehouse/lens.duckdb
```

- 원본 → raw: 픽스처로만 확인
- staging: 연결 확인용 모델 1개
- marts: 해당 없음 (1단계)

### 테이블·컬럼 정의

#### `raw.sample_transactions` (테스트 전용, 임시 DB에만 생성)

타입이 Polars에서 DuckDB로 온전히 넘어가는지와 멱등 적재를 확인하는 표다. 실제 raw 테이블이 원본 문자열을 유지할지는 1단계에서 정한다.

| 컬럼 | DuckDB 타입 | Polars 타입 | 제약 | 설명 |
| --- | --- | --- | --- | --- |
| `transacted_at` | TIMESTAMPTZ | Datetime("us", "Asia/Seoul") | NOT NULL | 거래 시각. CSV의 시간대 없는 값을 KST로 명시 해석 |
| `merchant_name` | VARCHAR | String | NOT NULL | 가맹점명 (가짜, 한글 포함) |
| `amount_krw` | BIGINT | Int64 | NOT NULL | 금액, 원 단위 정수. 취소는 음수 |
| `_source` | VARCHAR | String | NOT NULL | 소스 식별자. 여기서는 `sample` |
| `_source_file` | VARCHAR | String | NOT NULL | 파일 이름만. 전체 경로는 사용자 이름이 드러나므로 저장하지 않음 |
| `_source_file_hash` | VARCHAR | String | PK 1 | 파일 바이트의 SHA-256 (16진수 64자) |
| `_source_row_number` | BIGINT | Int64 | PK 2 | 헤더를 뺀 1부터의 행 번호 |
| `_loaded_at` | TIMESTAMPTZ | Datetime("us", "Asia/Seoul") | NOT NULL | 수집 시각. 한 번의 적재에서 모든 행이 같은 값 |

- `TIMESTAMPTZ` 는 시점을 저장하고 표시는 세션 시간대를 따른다. 연결할 때마다 `TimeZone = 'Asia/Seoul'` 을 명시해 시스템 설정에 의존하지 않는다.
- 카드번호·계좌번호 컬럼은 픽스처에도 두지 않는다.

#### 멱등성

- 판별 키: (`_source_file_hash`, `_source_row_number`)
- 동작: 한 트랜잭션에서 넣고, 키가 이미 있으면 건너뛴다. 키가 NULL이면 넣지 않고 실패한다. 기존 행과 최초 `_loaded_at` 은 바뀌지 않는다.
- 같은 파일은 이름이 달라도 중복되지 않는다. 한 파일 안의 똑같은 거래 2건은 행 번호가 달라 둘 다 남는다.
- **한계**: 기간이 겹치는 다른 파일(예: 11월 파일과 11~12월 파일)의 중복은 막지 못한다. 실제 카드 CSV에 승인번호 같은 키가 있는지 보고 1단계에서 설계한다.

#### 픽스처 `tests/fixtures/sample_transactions.csv`

- 컬럼: `거래일시`, `가맹점`, `금액` / UTF-8 / 데이터 5행
- 반드시 포함: 완전히 같은 거래 2행, 음수 금액 1행, 자정 직후(00:30) 거래 1행(UTC로 잘못 바꾸면 날짜가 달라지는 경우)
- 가맹점명은 지어낸 이름만 쓴다 (예: `가짜마트`)
- 실패 확인용 `sample_transactions_invalid.csv`: 금액 1건이 숫자가 아님

#### `stg_sample__transactions` (dbt 연결 확인용)

- 행이 0개인 view. 위 표에서 `merchant_name` 과 `_source_file` 을 뺀 6개 컬럼을 같은 타입으로 내보낸다. raw를 참조하지 않으므로 빈 DB에서도 빌드된다.
- 모든 컬럼에 description을 쓴다.
- 데이터 테스트 5개: `transacted_at`, `amount_krw`, `_source`, `_loaded_at` 의 `not_null`, 그리고 `_source` 의 `accepted_values: ['sample']`. 키 유일성은 두 컬럼 조합이라 기본 `unique` 로 표현되지 않으므로 pytest에서 확인한다.
- 1단계에서 실제 staging 모델이 생기면 삭제한다.

### 연결 유틸 (`ingestion/warehouse.py`)

| 함수 | 역할 |
| --- | --- |
| 경로 결정 | 환경변수 `LENS_DUCKDB_PATH`(절대 경로)가 있으면 그 값, 없으면 저장소 루트 기준 `data/warehouse/lens.duckdb` |
| 연결 | 부모 폴더가 없으면 만들고, 시간대를 `Asia/Seoul` 로 설정한 연결을 돌려준다. 읽기 전용 선택 가능 |
| 멱등 적재 | 데이터프레임과 대상 테이블을 받아 위 규칙대로 넣고 **새로 들어간 행 수**를 돌려준다 |

오류 메시지와 로그에는 행의 값을 싣지 않고 파일 이름, 행 번호, 컬럼 이름만 싣는다. Pandera 오류는 실패한 값을 담을 수 있으므로 그대로 출력하지 않는다.

### dbt 설정

- `transform/dbt_project.yml` 과 `transform/profiles.yml` 을 같은 폴더에 둔다 (이유: 001-tooling 6절). 비밀값이 없으므로 `profiles.yml` 을 커밋한다.
- 프로필: `path` 는 `LENS_DUCKDB_PATH` 가 있으면 그 값, 없으면 저장소 루트 기준 `data/warehouse/lens.duckdb` (실행 위치 기준으로 풀리므로 루트에서 실행). `schema: main`, `settings` 로 `TimeZone: Asia/Seoul`
- `flags.send_anonymous_usage_stats: false`
- 계층별 스키마 이름은 1단계에서 정한다.

### Dagster asset 의존 그래프

해당 없음. 자산은 3단계에서 만든다.

### 스케줄

해당 없음. 3단계에서 만든다.

## 작업 분할

순서: T1 → T2 → T3, T4 → T5. 첫 커밋 전에 T2가 끝나 있어야 한다.

### T1. uv 프로젝트와 품질 도구

- 선행: 사용자 승인
- 산출물: `pyproject.toml`, `uv.lock`, `.python-version`, `ingestion/__init__.py`, `orchestration/__init__.py`
- 결정
  - `requires-python = ">=3.13,<3.14"`, `.python-version` 은 `3.13`
  - 배포할 패키지가 아니므로 `tool.uv.package = false`. pytest는 `pythonpath = ["."]` 로 루트 모듈을 찾는다.
  - 실행 의존성: `polars[pyarrow]`, `duckdb`, `pandera[polars]`, `dbt-core>=1.12.8,<1.13`, `dbt-duckdb`, `dagster`, `dagster-webserver`, `dagster-dbt`
  - 개발 의존성(`dev` 그룹): `pytest`, `ruff`, `mypy`
  - ruff: `E, F, I, UP, B, TID, DTZ` 와 format. TID251로 `pandas` import를 금지하고, DTZ로 시간대 없는 datetime을 막는다.
  - mypy: `strict = true`, 대상은 `ingestion`, `orchestration`, `tests`
- 주의: 첫 `uv sync` 에는 pypi.org와 github.com 접근이 필요하다 (001-tooling 3.2)

### T2. 폴더 구조와 git 보안 설정

- 선행: T1
- 산출물: `.gitignore`, `.env.example`, 빈 폴더의 `.gitkeep`
- 결정
  - `.gitignore`: `data/`, `*.duckdb`, `*.duckdb.*`, `.env`, `.env.*`(단 `!.env.example`), `.venv/`, `__pycache__/`, `.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `transform/target/`, `transform/logs/`, `transform/dbt_packages/`, `transform/.user.yml`, `logs/`, `node_modules/`
  - `data/` 는 예외 없이 통째로 무시한다. 폴더 유지용 `data/raw/.gitkeep` 과 `data/warehouse/.gitkeep` 만 `git add -f` 로 한 번 강제 추가한다. 예외 패턴을 쓰지 않아 실수로 데이터가 열릴 여지가 없다.
  - `transform/models/intermediate/`, `transform/models/marts/`, `reports/`, `docs/qa/` 에도 `.gitkeep` 을 둔다. 이 폴더들은 무시 대상이 아니다.
  - `.env.example`: `LENS_DUCKDB_PATH` 는 `.env` 가 아니라 셸 환경변수로만 지정하라고 안내한다. dbt만 `.env` 를 자동으로 읽어 ingestion과 DB가 갈리기 때문이다. `.env` 를 공통으로 읽는 방식은 1단계 실행 진입점을 만들 때 정한다. API 키 이름은 4단계에서 추가한다.

### T3. DuckDB 연결 유틸과 적재 테스트

- 선행: T1, T2
- 산출물: `ingestion/warehouse.py`, 픽스처 2개, `tests/test_warehouse.py`
- 테스트는 pytest의 `tmp_path` 에 만든 DB만 쓰고 `data/` 를 건드리지 않는다.
- 샘플 CSV 파싱과 Pandera 스키마는 테스트 코드에 둔다. 실제 파서는 1단계에서 만든다.

| 테스트 | 기대 결과 |
| --- | --- |
| 첫 적재 | 반환값 5, 테이블 5행 |
| 같은 파일 재적재 | 반환값 0, 테이블 5행, `_loaded_at` 불변 |
| 이름만 바꾼 같은 파일 | 반환값 0, 테이블 5행 |
| 타입 왕복 | DuckDB 컬럼 타입이 위 표와 일치, 금액 합계가 픽스처와 일치 |
| KST | 00:30 거래의 날짜가 KST 날짜 그대로. 프로세스의 `TZ` 가 UTC여도 같음 |
| 잘못된 파일 | 예외 발생, 0행 적재, 메시지에 실패한 원본 값이 없음 |

### T4. dbt 프로젝트

- 선행: T1, T2
- 산출물: `transform/dbt_project.yml`, `transform/profiles.yml`, `transform/models/staging/stg_sample__transactions.sql`, 같은 폴더의 `_staging__models.yml`
- `dbt init` 은 대화형이고 예제 모델을 만들므로 쓰지 않고 파일을 직접 작성한다.

### T5. 도구 버전 호환성 문서

- 선행: T1, T3, T4 (문서 본문은 작성됨)
- 산출물: `docs/decisions/001-tooling.md` 7절의 V1~V7 결과, `uv.lock` 과 다른 버전이 있으면 2절 수정, 상태를 "승인"으로 변경

## 완료 기준

모든 명령은 저장소 루트에서 실행한다.

| 번호 | 명령 / 입력 | 기대 결과 |
| --- | --- | --- |
| AC1 | `uv sync --locked` 후 `uv run python -c "import sys, dagster, dagster_dbt, dagster_webserver, pandera.polars; print(sys.version_info[:2])"` | 둘 다 종료 코드 0, 출력 `(3, 13)` |
| AC2 | `uv run ruff check .` 와 `uv run ruff format --check .` | 둘 다 종료 코드 0, 위반 0건 |
| AC3 | `uv run mypy` | 종료 코드 0, 오류 0건 |
| AC4 | `uv run pytest` | 종료 코드 0, T3 표의 6개 시나리오 모두 통과, 실패·건너뜀 0건 |
| AC5 | `uv run dbt build --project-dir transform --profiles-dir transform` 을 연속 2회 | 두 번 모두 종료 코드 0, 모델 1개와 테스트 5개 성공(PASS=6), WARN=0, ERROR=0, SKIP=0. `data/warehouse/lens.duckdb` 생성 |
| AC6 | 아래 "무시 규칙 확인" 명령 | 무시 대상 5개가 모두 출력되고, `.env.example` 은 종료 코드 1 |
| AC7 | AC5 이후 `git ls-files data` 와 `git status --porcelain --untracked-files=all` | 앞은 `.gitkeep` 2줄뿐. 뒤에는 `.gitkeep` 외의 `data/` 경로, `*.duckdb`, `.env` 가 0건 |
| AC8 | `grep -c '^name = "pandas"$' uv.lock` | 출력 `0` (이때 grep의 종료 코드는 1이 정상) |
| AC9 | `grep -n 'send_anonymous_usage_stats: false' transform/dbt_project.yml` | 1건 |
| AC10 | `docs/decisions/001-tooling.md` | V1~V7 결과가 모두 채워지고, 2절 버전이 `uv.lock` 과 일치 |

무시 규칙 확인:

```bash
git check-ignore -v data/raw/x.csv data/warehouse/lens.duckdb other.duckdb other.duckdb.wal .env
git check-ignore .env.example; echo $?
```

경로가 실제로 없어도 규칙만 검사하므로 가짜 파일을 만들 필요가 없다.

qa 공통 시나리오 중 Dagster 잡 end-to-end 실행은 0단계에 잡이 없어 해당 없음이다. 재수집과 잘못된 파일은 AC4, dbt 전체 테스트는 AC5로 확인한다.

## 리스크

| 구분 | 리스크 | 대응 |
| --- | --- | --- |
| 개인정보 | `.gitignore` 전에 실제 데이터를 넣으면 커밋될 수 있음 | T2를 첫 커밋 전에 끝낸다. 0단계에는 `data/raw/` 에 실제 파일을 넣지 않는다 |
| 개인정보 | `git add -f` 를 습관적으로 쓰면 데이터가 커밋됨 | `.gitkeep` 두 파일에만 쓴다. AC7과 reviewer가 확인한다 |
| 개인정보 | 검증 오류가 원본 값을 로그에 남김 | 값 없이 위치만 기록하고 테스트로 확인 |
| 개인정보 | 헤더 없는 CSV를 읽으면 Polars 오류 메시지에 첫 행의 값이 나옴 (QA에서 재현, 테스트용 파서) | **1단계 파서의 필수 요건**: 컬럼 누락·빈 파일·다른 형식의 오류를 감싸 파일 이름만 알리고 테스트로 확인 |
| 개인정보 | dbt 사용 통계 전송 | 설정으로 끄고 AC9로 확인 |
| 데이터 품질 | 기간이 겹치는 파일의 중복은 0단계 키로 못 막음 | 1단계 설계 항목 |
| 데이터 품질 | 시간대 해석 오류로 날짜가 하루 밀림 | 00:30 거래 테스트 |
| 도구 | DuckDB 2.0이 나온 지 두 달이라 연동 문제가 있을 수 있음 | duckdb 1.5.6으로 내리는 경로를 준비 |
| 도구 | DuckDB 파일은 한 프로세스가 쓰는 동안 다른 프로세스가 열지 못할 수 있음 | 0단계는 순차 실행. 동시 실행은 3단계에서 설계 |

## 열린 질문

0단계 시작에 필요한 것은 승인과 5번이다. 나머지는 적힌 시점까지 답하면 된다.

1. **카드사 CSV 형식: 어느 카드사(은행)인지**
   - 선택지: (가) 카드사 한 곳부터 (나) 여러 곳을 동시에
   - 추천: (가). 주로 쓰는 카드 한 곳으로 끝까지 관통시킨다. 값은 빼고 **카드사 이름, 컬럼 이름, 파일 형식(CSV/XLS), 승인번호 유무**만 알려주면 된다.
   - 시점: 1단계 설계 전
2. **날씨 API: 기상청 vs Open-Meteo**
   - 기상청 ASOS 일자료: 무료, 활용신청 필요(자동승인), 관측소 지점 번호로 조회 ([공공데이터포털](https://www.data.go.kr/data/15059093/openapi.do)). 정확한 집 좌표를 보낼 필요가 없다.
   - Open-Meteo: 비상업용은 무료이고 API 키가 필요 없으며 좌표로 조회한다 ([README](https://github.com/open-meteo/open-meteo)). 서버 로그에 좌표가 남을 수 있고 90일 뒤 삭제한다고 밝힌다 ([약관](https://open-meteo.com/en/terms)).
   - 추천: 기상청 ASOS. 실제 관측값이고 위치를 관측소 단위로만 드러낸다. 키 발급이 번거로우면 Open-Meteo에 시 단위로 반올림한 좌표를 쓴다.
   - 시점: 4단계 설계 전
3. **리포트를 로컬에서만 볼지 정적 배포할지**
   - 선택지: (가) 로컬 전용 (나) 접근 제한을 둔 배포 (다) 공개 배포
   - 추천: (가). 지출 내역이 들어가므로 "개인 데이터는 로컬 밖으로 나가지 않는다" 원칙과 맞는다.
   - 시점: 5단계 설계 전. 4번 답에도 영향을 준다.
4. **리포트 도구: Evidence를 계속 쓸지** (새로 발견)
   - 로컬 DuckDB를 읽는 기존 Evidence는 폐기 안내 중이고, 새 Evidence 문서에는 로컬 DuckDB 커넥터가 없다 (001-tooling 4절).
   - 선택지: (가) 5단계 직전에 결정 (나) 기존 Evidence 버전 고정 (다) 지금 다른 도구로 변경
   - 추천: (가). 리포트가 Parquet을 읽는 구조로 두면 그 전 단계는 영향을 받지 않는다.
   - 시점: 방향은 지금 확인해 주면 좋고, 최종 결정은 5단계 설계 전
5. **추천 버전 승인** (새로 추가)
   - Python 3.13, DuckDB 2.0.1, dbt-core 1.12.x(v2로 가지 않음), 타입 체커 mypy
   - 선택지: (가) 그대로 승인 (나) DuckDB만 더 오래 검증된 1.5.6으로 시작
   - 추천: (가). dbt-duckdb 1.12.0이 DuckDB 2.0.1로 개발되었고, 문제가 있으면 0단계에서 드러난다.
   - 시점: 0단계 구현 전
