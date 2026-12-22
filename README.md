# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 완료 | [stage-1](docs/stages/stage-1.md) | [보고서](docs/qa/stage-1-report.md) |
| 2 | dbt 본격화(카테고리) | 승인 대기 | [stage-2](docs/stages/stage-2.md) | - |
| 3 | 오케스트레이션 | 예정 | - | - |
| 4 | 소스 확장 | 예정 | - | - |
| 5 | 리포트 | 예정 | - | - |
| 6 | 품질·운영 | 예정 | - | - |

## 시작하기

[uv](https://docs.astral.sh/uv/)가 필요합니다. 모든 명령은 저장소 루트에서 실행합니다.

```bash
uv sync
```

카드 지출을 수집하고 월별로 집계합니다.

1. 카드사 매핑을 `ingestion/cards/<카드사>.toml` 에 둡니다. 형식은 [1단계 설계](docs/stages/stage-1.md)의 "카드사 매핑"을 봅니다. 아직 등록된 실제 카드사는 없습니다. `sample_card.toml` 은 지어낸 양식이며 복사해서 고치는 예시입니다.
2. 승인(이용) 내역 CSV를 `data/raw/card/<카드사>/2026-01.csv` 형식의 이름으로 넣습니다.
3. 수집한 뒤 모델을 만듭니다.

```bash
uv run python -m ingestion card
```

```bash
uv run dbt build --project-dir transform --profiles-dir transform
```

결과는 `data/warehouse/lens.duckdb` 의 `marts.fct_card_spending_monthly` 에 있습니다. 매핑을 고쳤다면 이 DB 파일을 지우고 다시 실행합니다. 원본은 `data/raw/` 에 그대로 있어 같은 결과를 다시 만들 수 있습니다.

### 가짜 데이터로 시험하기

가상 카드 `sample_card` 의 석 달 치 거래가 준비되어 있습니다. 아래로 원본 폴더에 넣은 뒤 위의 두 명령을 실행합니다.

```bash
mkdir -p data/raw/card && cp -Rn tests/fixtures/sample/card/sample_card data/raw/card/
```

기대 결과는 2026년 10월 1,800,350원, 11월 1,150,050원, 12월 289,000원(원화 금액이 없는 해외 거래 1건 제외)입니다.

**실제 카드를 넣기 전에** `data/raw/card/sample_card/` 와 `data/warehouse/lens.duckdb` 를 지웁니다. 남겨 두면 가짜 지출이 실제 지출과 함께 집계됩니다.

### 테스트

```bash
uv run pytest
```

## 문서

| 문서 | 내용 |
| --- | --- |
| [CLAUDE.md](CLAUDE.md) | 작업 방식, 데이터·개인정보 규칙, 자주 쓰는 명령 |
| [docs/architecture.md](docs/architecture.md) | 전체 데이터 흐름, 계층별 책임, 로드맵 |
| [docs/decisions/001-tooling.md](docs/decisions/001-tooling.md) | 도구 버전, 호환성, 선택 근거 |
| [docs/stages/stage-0.md](docs/stages/stage-0.md) | 0단계 설계: 프로젝트 기반 |
| [docs/stages/stage-1.md](docs/stages/stage-1.md) | 1단계 설계: 카드 CSV에서 월별 지출까지 |
| [docs/stages/stage-2.md](docs/stages/stage-2.md) | 2단계 설계: 카테고리 분류와 월별 집계 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [docs/qa/stage-1-report.md](docs/qa/stage-1-report.md) | 1단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
