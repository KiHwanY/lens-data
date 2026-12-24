# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

![지출, 카테고리, 운동과 날씨, 독서를 한 화면에 정리한 주간 리포트](docs/images/weekly-report.jpg)

*화면의 값은 모두 지어낸 것입니다. 실제 개인 데이터가 아닙니다.*

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 완료 | [stage-1](docs/stages/stage-1.md) | [보고서](docs/qa/stage-1-report.md) |
| 2 | dbt 본격화(카테고리) | 완료 | [stage-2](docs/stages/stage-2.md) | [보고서](docs/qa/stage-2-report.md) |
| 3 | 오케스트레이션 | 완료 | [stage-3](docs/stages/stage-3.md) | [보고서](docs/qa/stage-3-report.md) |
| 4 | 소스 확장 | 완료 | [stage-4](docs/stages/stage-4.md) | [4a](docs/qa/stage-4a-report.md), [4b](docs/qa/stage-4b-report.md) |
| 5 | 주간 리포트 | 완료. 로그인 자동 시작은 사용자 확인 대기 | [stage-5](docs/stages/stage-5.md) | [보고서](docs/qa/stage-5-report.md) |
| 6 | 품질·운영 | 완료 | [stage-6](docs/stages/stage-6.md) | [보고서](docs/qa/stage-6-report.md) |

## 시작하기

[uv](https://docs.astral.sh/uv/)가 필요합니다. 모든 명령은 저장소 루트에서 실행합니다.

```bash
uv sync
```

## 매주 하는 일

1. 카드 승인 내역 CSV를 `data/raw/card/<카드사>/` 에 넣습니다.
2. 책을 읽었다면 `books.csv` 를, 운동을 반영하려면 건강 앱의 zip을 넣습니다.
3. [자동 실행](docs/guide/operations.md#자동으로-실행하기)을 켜 두었다면 1~2분 뒤 리포트가 새로 만들어집니다. 켜지 않았다면 아래를 실행합니다.
4. `open data/reports/latest.html` 로 리포트를 열고 "확인할 것"을 먼저 봅니다.
5. 원본을 [백업](docs/guide/operations.md#백업과-복구)합니다. 원본은 git에 올라가지 않습니다.

```bash
for source in card workout reading weather fx; do uv run python -m ingestion $source; done; uv run dbt build --project-dir transform --profiles-dir transform && uv run python -m reports
```

실패했다고 나온 소스는 지난번 값 그대로이고, 나머지는 반영됩니다. 아직 쓰지 않는 카드는 "수집할 파일이 없음"이 나오는 것이 정상입니다.

처음 넣는 자료는 [사용 설명서](docs/guide/usage.md)를 먼저 봅니다. 실패하면 [운영 설명서](docs/guide/operations.md#실패했을-때)를 봅니다.

## 공유하지 않을 것

- `data/` 의 모든 파일, `.env`, 실제 데이터로 만든 리포트와 그 화면 사진. 금액, 가맹점명, 위치, 생활 습관이 들어 있습니다.
- `uv run python -m ingestion unclassified` 의 출력. **가맹점명이 나옵니다.** AI 에이전트에게 실제 DB로 실행시키지 않습니다.
- 실패했을 때의 터미널 출력과 `transform/target/`. 가맹점명이나 금액, 폴더 경로가 섞일 수 있습니다.

외부로 요청하는 것은 날씨와 환율뿐입니다. 날씨는 위치를 설정했을 때만 약 10km로 반올림한 좌표를 보냅니다.

## 가짜 데이터로 시험하기

**실제 자료를 넣기 전에만 따라 합니다.** 보관함의 `export.zip` 을 덮어쓰고, 끝난 뒤 지우는 파일의 자리가 실제 자료와 같습니다.

가상 카드 `sample_card` 의 석 달 치 거래가 준비되어 있습니다. 아래로 원본 폴더에 넣은 뒤 `uv run python -m ingestion card` 와 `uv run dbt build --project-dir transform --profiles-dir transform` 를 실행합니다.

```bash
mkdir -p data/raw/card && cp -Rn tests/fixtures/sample/card/sample_card data/raw/card/
```

기대 결과는 2026년 10월 1,800,350원, 11월 1,150,050원, 12월 289,000원(원화 금액이 없는 해외 거래 1건 제외)입니다. 업종이 `해외` 인 거래 2건은 규칙이 없어 `미분류` 경고가 나옵니다.

운동과 독서는 아래로 넣고 `card` 자리에 `workout`, `reading` 을 적어 수집합니다.

```bash
mkdir -p data/inbox/health data/raw/reading && uv run python -m zipfile -c data/inbox/health/export.zip tests/fixtures/health/export.xml && cp -n tests/fixtures/raw/reading/books.csv data/raw/reading/books.csv
```

기대 결과는 운동 5회 16,050초(중복 1건 제외), 다 읽은 책 3권 640쪽입니다. **실제 기록을 넣기 전에** `data/inbox/health/export.zip`, `data/raw/workout/`, `data/raw/reading/books.csv` 도 지웁니다.

**실제 카드를 넣기 전에** `data/raw/card/sample_card/` 와 `data/warehouse/lens.duckdb` 를 지웁니다. 남겨 두면 가짜 지출이 실제 지출과 함께 집계됩니다. 가짜 데이터로 만든 `data/reports/` 의 리포트도 지웁니다.

날씨와 환율은 외부에 요청하지 않고 가짜 응답으로 시험할 수 있습니다. 먼저 `.env` 에 `LENS_OFFLINE=1` 을 적습니다.

```bash
mkdir -p data/raw/weather/open_meteo data/raw/fx/ecb && cp -n tests/fixtures/api/weather.json data/raw/weather/open_meteo/20261219T000000Z.json && uv run python -m zipfile -c data/raw/fx/ecb/20261219T000000Z.zip tests/fixtures/api/eurofxref-hist.csv
```

`sample_card` 의 12월 해외 거래 1건이 150,000원으로 추정됩니다. **실제로 쓰기 전에** 이 파일 두 개와 `.env` 의 `LENS_OFFLINE=1` 을 지웁니다. 남겨 두면 잡이 성공으로 끝나도 새 값을 받지 않습니다.

## 테스트

```bash
uv run pytest
```

## 데이터 출처

- 날씨: [Weather data by Open-Meteo.com](https://open-meteo.com/), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). 하루 단위로 받아 운동 기록과 결합했습니다. Open-Meteo는 Copernicus Climate Change Service(ERA5) 등의 자료를 사용합니다. 비상업 용도로만 무료입니다.
- 환율: [유럽중앙은행 기준환율](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html). 유로 기준값을 원화 기준으로 다시 계산했습니다. 정보 제공용 환율이며 거래에 쓰는 값이 아닙니다.

## 문서

| 문서 | 내용 |
| --- | --- |
| [CLAUDE.md](CLAUDE.md) | 작업 방식, 데이터·개인정보 규칙, 자주 쓰는 명령 |
| [docs/architecture.md](docs/architecture.md) | 전체 데이터 흐름, 계층별 책임, 로드맵 |
| [docs/guide/usage.md](docs/guide/usage.md) | 사용 설명서: 자료 넣기, 분류, 리포트 읽기 |
| [docs/guide/operations.md](docs/guide/operations.md) | 운영 설명서: 자동 실행, 문제 해결, 정리, 백업과 복구 |
| [docs/decisions/001-tooling.md](docs/decisions/001-tooling.md) | 도구 버전, 호환성, 선택 근거 |
| [docs/stages/stage-0.md](docs/stages/stage-0.md) | 0단계 설계: 프로젝트 기반 |
| [docs/stages/stage-1.md](docs/stages/stage-1.md) | 1단계 설계: 카드 CSV에서 월별 지출까지 |
| [docs/stages/stage-2.md](docs/stages/stage-2.md) | 2단계 설계: 카테고리 분류와 월별 집계 |
| [docs/stages/stage-3.md](docs/stages/stage-3.md) | 3단계 설계: 파일 감지, 주간 실행, 실패 알림 |
| [docs/stages/stage-4.md](docs/stages/stage-4.md) | 4단계 설계: 운동, 독서, 날씨, 환율 |
| [docs/stages/stage-5.md](docs/stages/stage-5.md) | 5단계 설계: 주간 리포트(HTML)와 상시 실행 |
| [docs/stages/stage-6.md](docs/stages/stage-6.md) | 6단계 설계: 신선도와 큰 지출 표시, 백업과 복구, 문서 정리 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [docs/qa/stage-1-report.md](docs/qa/stage-1-report.md) | 1단계 완료 기준 검증 결과 |
| [docs/qa/stage-2-report.md](docs/qa/stage-2-report.md) | 2단계 완료 기준 검증 결과 |
| [docs/qa/stage-3-report.md](docs/qa/stage-3-report.md) | 3단계 완료 기준 검증 결과 |
| [docs/qa/stage-4a-report.md](docs/qa/stage-4a-report.md) | 4단계 중 운동, 독서의 완료 기준 검증 결과 |
| [docs/qa/stage-4b-report.md](docs/qa/stage-4b-report.md) | 4단계 중 날씨, 환율의 완료 기준 검증 결과 |
| [docs/qa/stage-5-report.md](docs/qa/stage-5-report.md) | 5단계 완료 기준 검증 결과 |
| [docs/qa/stage-6-report.md](docs/qa/stage-6-report.md) | 6단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
