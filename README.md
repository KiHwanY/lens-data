# Lens

흩어진 내 생활 데이터(지출, 운동, 독서, 날씨 등)를 모아 매주 자동 리포트를 만드는 개인 데이터 플랫폼입니다. 데이터는 로컬에만 둡니다.

## 현재 상태

| 단계 | 내용 | 상태 | 설계 | QA |
| --- | --- | --- | --- | --- |
| 0 | 기반 | 완료 | [stage-0](docs/stages/stage-0.md) | [보고서](docs/qa/stage-0-report.md) |
| 1 | 첫 파이프라인(지출) | 구현 중 | [stage-1](docs/stages/stage-1.md) | - |
| 2 | dbt 본격화 | 예정 | - | - |
| 3 | 오케스트레이션 | 예정 | - | - |
| 4 | 소스 확장 | 예정 | - | - |
| 5 | 리포트 | 예정 | - | - |
| 6 | 품질·운영 | 예정 | - | - |

## 시작하기

[uv](https://docs.astral.sh/uv/)가 필요합니다. 모든 명령은 저장소 루트에서 실행합니다.

```bash
uv sync
```

## 문서

| 문서 | 내용 |
| --- | --- |
| [CLAUDE.md](CLAUDE.md) | 작업 방식, 데이터·개인정보 규칙, 자주 쓰는 명령 |
| [docs/architecture.md](docs/architecture.md) | 전체 데이터 흐름, 계층별 책임, 로드맵 |
| [docs/decisions/001-tooling.md](docs/decisions/001-tooling.md) | 도구 버전, 호환성, 선택 근거 |
| [docs/stages/stage-0.md](docs/stages/stage-0.md) | 0단계 설계: 프로젝트 기반 |
| [docs/stages/stage-1.md](docs/stages/stage-1.md) | 1단계 설계: 카드 CSV에서 월별 지출까지 |
| [docs/qa/stage-0-report.md](docs/qa/stage-0-report.md) | 0단계 완료 기준 검증 결과 |
| [WORK_LOG.md](WORK_LOG.md) | 작업 이력 |
| [.claude/agents/architect.md](.claude/agents/architect.md) | 설계 담당 에이전트 지침 |
| [.claude/agents/reviewer.md](.claude/agents/reviewer.md) | 검수 담당 에이전트 지침 |
| [.claude/agents/qa.md](.claude/agents/qa.md) | 검증 담당 에이전트 지침 |
