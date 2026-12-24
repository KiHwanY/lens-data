# Lens

내 생활 데이터를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼 (이름은 가칭).

## 프로젝트 개요

- 핵심 가치: 흩어진 개인 데이터(지출, 운동, 독서, 날씨 등)를 자동 수집 → 정제 → 모델링 → 주간 리포트로 자동 발행
- 데이터 소스(초기)
  1. 카드/은행 거래내역 CSV (사용자가 `data/raw/` 에 수동으로 넣음)
  2. Apple 건강 내보내기 zip(XML). 운동 요약만 읽는다
  3. 독서 기록 (직접 관리하는 CSV)
  4. 공개 API: 날씨(Open-Meteo), 환율(유럽중앙은행)
- 최종 산출물: 매주 월요일 자동 생성되는 리포트 사이트 (지출 추이, 카테고리별 소비, 운동량과 날씨 상관관계, 독서 통계)
- 전체 설계와 로드맵: `docs/architecture.md` / 단계별 설계: `docs/stages/stage-N.md`

## 기술 스택 (확정)

| 영역 | 도구 |
| --- | --- |
| 언어/패키지 | Python 3.13 / uv (가상환경·의존성 관리) |
| 데이터 처리 | Polars (**pandas 사용 금지**) |
| 웨어하우스 | DuckDB (로컬 파일 기반) |
| 변환/모델링 | dbt-core + dbt-duckdb (staging → intermediate → marts 3계층) |
| 오케스트레이션 | Dagster (Software-Defined Assets, 스케줄·센서) |
| 리포트 | Python + Jinja2 정적 HTML (`docs/decisions/001-tooling.md` 4절) |
| 데이터 검증 | Pandera(Polars) + dbt tests |
| 테스트/린트 | pytest, ruff (lint + format), mypy (strict) |

- 구체적인 버전과 호환성 근거는 `docs/decisions/001-tooling.md` 를 따른다.
- 스택 변경은 architect가 근거와 대안을 문서로 제시하고 사용자가 승인한 경우에만 한다.

## 폴더 구조

```
ingestion/         소스별 수집·파싱 모듈 (Polars)
  cards/           카드사별 컬럼 매핑 (TOML)
  templates/       사용자가 복사해 쓰는 빈 양식
orchestration/     Dagster assets, jobs, schedules, sensors
transform/         dbt 프로젝트
  models/staging/
  models/intermediate/
  models/marts/
  seeds/           카테고리 목록, 일반 업종 규칙 (가맹점명 금지)
reports/           주간 리포트 코드와 템플릿
data/inbox/health/ 건강 앱 내보내기 zip의 임시 보관함 (git 제외). 뽑은 뒤 사용자가 지움
data/raw/          원본 파일 (git 제외)
data/warehouse/    DuckDB 파일 (git 제외)
data/reports/      만들어진 리포트 (git 제외)
README.md          현재 상태, 시작하기, 문서 목록
tests/             pytest
  fixtures/        가짜 샘플 데이터만
docs/
  architecture.md  전체 설계와 로드맵
  guide/           사용 설명서(자료 넣기), 운영 설명서(자동 실행, 백업)
  stages/          단계별 설계 문서
  decisions/       기술 결정 기록
  qa/              QA 보고서
```

## 작업 방식 (멀티 에이전트)

1. **architect** 서브에이전트가 `docs/stages/stage-N.md` 를 작성·보완한다 (코드 작성 금지).
2. **사용자 승인 후에만** 구현을 시작한다.
3. 메인 세션(개발자)이 구현하고 테스트를 작성한다.
4. **reviewer** 서브에이전트가 `git diff` 기준으로 검수한다 (코드 수정 금지). [차단] 항목은 수정 후 재검수한다.
5. **qa** 서브에이전트가 완료 기준을 실제 실행으로 검증한다.
6. 통과하면 Conventional Commits로 커밋하고 사용자에게 요약 보고한다. **다음 단계로 넘어가기 전 사용자 확인 필수.**

## README 현행화 규칙 (필수)

- 작업 중 생기는 모든 `.md` 파일(설계, 결정, QA 보고서 등)은 `README.md` 의 "문서" 표에 링크와 한 줄 설명을 둔다.
- `.md` 파일을 추가·이동·삭제하거나 성격이 바뀌면 **같은 작업, 같은 커밋에서** README를 함께 고친다. 나중으로 미루지 않는다.
- 단계의 상태(설계 중, 승인 대기, 구현 중, 완료)가 바뀌면 "현재 상태" 표를, 실행 방법이 바뀌면 "시작하기"와 `docs/guide/` 를 함께 고친다.
- 커밋 전에 빠진 문서와 깨진 링크가 없는지 확인한다. 어긋나면 커밋하지 않는다.

## 데이터 엔지니어링 규칙

- `dagster` 명령의 검증은 `.env` 와 `data/` 를 뺀 저장소 사본에서만 한다. 셸 환경변수보다 `.env` 가 우선하므로 환경변수만 바꾸면 실제 데이터를 건드릴 수 있다.
- 원본(raw)은 절대 수정하지 않는다. 모든 변환은 dbt 또는 ingestion 모듈에서 재현 가능하게 한다.
- 수집은 멱등(idempotent)이어야 한다. 같은 파일을 두 번 넣어도 중복이 생기지 않는다.
- 모든 테이블에 소스 식별자와 수집 시각(`_loaded_at`) 컬럼을 포함한다. dbt 시드는 git으로 관리하는 설정이므로 예외다.
- dbt 모델마다 `unique` / `not_null` / `accepted_values` 등 최소 테스트와 description을 작성한다.
- 날짜·시간은 KST(Asia/Seoul) 기준으로 명시적으로 변환한다. 시스템 타임존에 의존하지 않는다.
- 금액은 정수(원 단위)로 저장한다.

## 개인정보·보안 규칙 (필수)

- `data/`, `*.duckdb`, `.env` 는 반드시 `.gitignore` 에 둔다.
- 에이전트는 `data/inbox/` 를 열지 않는다. 건강 기록 전체가 들어 있다.
- 에이전트는 실제 데이터로 만든 `data/reports/` 를 열지 않는다. 화면 확인은 사본의 가짜 데이터로만 한다.
- 실제 개인 데이터를 커밋·로그·테스트 픽스처·문서에 넣지 않는다.
- 테스트는 가짜 샘플 데이터(`tests/fixtures/`)만 사용한다.
- 카드번호·계좌번호 같은 식별 정보는 staging 단계에서 마스킹 또는 제거한다.
- API 키와 위치(`LENS_WEATHER_LOCATION`)는 `.env` 로만 관리하고, `.env.example` 에는 키 이름만 적는다.
- QA는 `LENS_OFFLINE=1` 로 실행한다. 실제 요청을 확인하는 기준에서만 끄고, 좌표는 외국의 공개 도시를 쓴다.

## 자주 쓰는 명령

```bash
uv sync
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run python -m ingestion card        # 카드 CSV 수집. dbt보다 먼저 실행
uv run python -m ingestion workout     # 임시 보관함의 건강 zip에서 운동만 수집
uv run python -m ingestion reading     # 독서 CSV 수집
uv run python -m ingestion weather     # 날씨 수집. 반올림한 위치를 외부로 보낸다
uv run python -m ingestion fx          # 환율 수집
uv run dagster dev                     # 켜면 data/raw 를 바로 수집한다. 사용자가 직접 실행
uv run dagster job execute -m orchestration.definitions -j card_refresh   # 수집과 dbt build를 한 번 실행
uv run dbt build --project-dir transform --profiles-dir transform
uv run python -m ingestion unclassified   # 미분류 가맹점 목록. 사용자가 직접 실행
uv run dbt docs generate --project-dir transform --profiles-dir transform
uv run python -m reports               # 지난주 리포트 생성 (data/reports/latest.html). 사용자가 직접 실행
```
