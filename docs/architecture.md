# Lens 아키텍처

## 핵심 설계 원칙

1. **먼저 관통, 나중에 확장.** 소스 하나로 끝까지(1단계) 관통시킨 뒤 소스를 늘린다.
2. **재현성.** 모든 단계는 처음부터 다시 실행해도 같은 결과가 나온다.
3. **로컬 우선.** 개인 데이터는 로컬 밖으로 나가지 않는다.

## 데이터 흐름

```mermaid
flowchart LR
    SRC["소스<br/>CSV / JSON / API"] --> ING["ingestion<br/>Polars, 검증"]
    ING --> RAW["DuckDB raw 스키마"]
    RAW --> STG["dbt staging<br/>정제·마스킹"]
    STG --> INT["dbt intermediate<br/>조인·정규화"]
    INT --> MART["dbt marts<br/>팩트·디멘션"]
    MART --> REP["Evidence 리포트"]
```

| 계층 | 위치 | 책임 | 식별 정보 |
| --- | --- | --- | --- |
| 소스 파일 | `data/raw/` | 사용자가 넣은 원본. 읽기 전용 | 있을 수 있음 |
| ingestion | `ingestion/` | 파싱, KST 변환, 금액 정수화, Pandera 검증, 소스 식별자와 `_loaded_at` 부여, 멱등 적재 | 식별 정보 컬럼은 읽지 않음. 이름에 섞인 번호는 있을 수 있음 (로그 출력 금지) |
| raw | DuckDB `raw` 스키마 | 파일별 모든 거래를 표준 컬럼으로 담은 적재본. 파일 사이의 중복 포함 | 카드 이름과 가맹점명에 섞인 번호만 있을 수 있음 |
| staging | `transform/models/staging/` | 파일 사이의 중복 제거, 취소 반영, 마스킹 | **여기서 마스킹·제거** |
| intermediate | `transform/models/intermediate/` | 조인, 정규화, 카테고리 매핑 | 없음 |
| marts | `transform/models/marts/` | 분석용 팩트·디멘션 | 없음 |
| 리포트 | `reports/` | marts만 조회해 정적 리포트 생성 | 없음 |

## 오케스트레이션

Dagster가 수집부터 리포트까지 전체를 asset 그래프로 관리한다.

- **스케줄**: 주간 실행. 매주 월요일(KST) 리포트 생성
- **센서**: `data/raw/` 의 새 파일을 감지해 수집부터 실행

## 외부 통신

외부로 나가는 요청은 공공 API(날씨, 환율) 조회뿐이다. 요청에 지출·운동·독서 데이터를 담지 않는다. 날씨 조회에는 위치가 필요하므로, 좌표의 정밀도는 4단계 설계에서 정한다.

## 단계 로드맵

| 단계 | 이름 | 내용 |
| --- | --- | --- |
| 0 | 기반 | uv 프로젝트, 폴더 구조, ruff·pytest·타입체크, DuckDB 연결, 도구 버전 호환성 확인 |
| 1 | 첫 파이프라인(지출) | 카드 CSV 수집 → raw → staging → 월별 지출 mart (수동 실행) |
| 2 | dbt 본격화 | 카테고리 매핑 시드, intermediate 계층, 데이터 테스트, dbt docs |
| 3 | 오케스트레이션 | Dagster asset으로 감싸기, 새 파일 감지 센서, 주간 스케줄, 실패 알림 |
| 4 | 소스 확장 | 운동·독서·날씨·환율 추가, 소스 간 조인 mart (예: 날씨별 운동량) |
| 5 | 리포트 | Evidence 주간 리포트(지출 추이, 카테고리, 운동·날씨 상관, 독서 통계), 자동 빌드 |
| 6 | 품질·운영 | 데이터 신선도(freshness) 체크, 이상치 탐지, 리포트 정적 배포(선택), README 정리 |

계층별 책임은 1단계 카드 소스를 기준으로 적었다. 1~2단계 사이에는 intermediate 없이 mart가 staging을 바로 참조한다.

각 단계의 상세 설계는 `docs/stages/stage-N.md` 에 둔다. 6단계의 정적 배포는 원칙 3과 충돌할 수 있으므로, 배포 여부와 공개 범위를 사용자가 정한 뒤에만 진행한다.
