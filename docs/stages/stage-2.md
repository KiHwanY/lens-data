# Stage 2. dbt 본격화(카테고리)

> 상태: 완료 (2026-12-22). QA 결과: `docs/qa/stage-2-report.md`. 열린 질문 1~3은 모두 추천안 (가)로 정했다.
> 버전과 도구 근거: `docs/decisions/001-tooling.md`. 외부 링크는 모두 2026-12-22에 확인했다.
> 표기: **[문서]** 공식 문서에서 읽음 / **[소스]** `.venv` 에 설치된 코드에서 읽음 / **[가정]** 실제 카드 파일로 확인해야 함 / **[미확인]** 구현하면서 실행으로 확인 (V 항목)

## 목표

모든 카드 거래를 내 카테고리 하나로 분류해 월별로 집계하고, 분류되지 않은 거래는 숨기지 않고 드러낸다.

## 범위 / 범위 밖

- 범위: 카테고리 목록과 업종 규칙 시드, 개인 분류 규칙 파일, intermediate 모델, 월 × 카테고리 mart, 데이터 테스트와 unit test, 미분류 목록 명령, dbt docs
- 범위 밖: Dagster(3단계), 다른 소스와 환율(4단계), 리포트(5단계), 예산, 가맹점별 집계, 카테고리 자동 추천
- 1단계의 정의는 그대로다. 월별 지출, 할부, "취소는 취소한 달에서 뺀다"(1단계 열린 질문 1)를 바꾸지 않는다.

## 설계

### 핵심 결정

| 번호 | 결정 | 이유 | 버린 안 |
| --- | --- | --- | --- |
| D1 | 카테고리는 **단일 계층 12개**와 시스템 값 `미분류` | 한 사람의 월별 지출은 12줄이면 한눈에 보인다 | 두 계층: 규칙마다 두 값을 관리해야 하고 아직 쓸 화면이 없다. 고정·변동 속성: 쓰는 곳이 없다. 필요해지면 시드에 열을 더한다 |
| D2 | 카테고리의 키는 한글 이름 자체다 | 사용자가 규칙에 `카페·간식` 이라고 바로 적고, mart에 이름을 붙이는 조인이 없다 | 영문 id와 이름 분리: 이름을 바꾸기 쉽지만 디멘션과 조인이 늘어난다. 이름을 바꾸면 시드와 규칙을 함께 고치며, 빠뜨리면 수집이 실패해 알려준다 |
| D3 | **카테고리 목록과 일반적인 업종 규칙만 시드로 커밋한다. 가맹점 규칙은 `data/raw/category_rules/card.csv` 에 두고 ingestion이 읽는다** | 가맹점명은 소비 습관이라 git에 남기지 않는다. 자세한 이유는 "개인정보" 절 | 전부 시드(로드맵 원안), git에서 제외한 시드, dbt가 외부 파일을 직접 읽기 |
| D4 | 규칙은 가맹점 정확히 → 가맹점 포함 → 개인 업종 → 공용 업종 순으로 본다 | 구체적인 것이 이긴다. 사용자가 순번을 관리하지 않는다 | 우선순위 숫자 열: 겹칠 때마다 사람이 조정해야 한다 |
| D5 | 별도 행으로 온 취소는 승인번호로 원거래를 찾아 그 카테고리를 따른다 | 취소 행의 업종이나 이름이 달라도 같은 카테고리에서 빠진다 | 각자 분류: 이름이 다르면 한쪽은 남고 한쪽은 음수가 된다 |
| D6 | 미분류는 `미분류` 로 mart에 남기고, 1건이라도 있으면 dbt가 **경고**한다. 빌드는 성공한다 | 합계가 맞고, 빠진 사실이 보이며, 새 가게 한 곳 때문에 막히지 않는다 | 실패 처리, 행 제외 |
| D7 | marts에는 가맹점명을 두지 않는다. 거래 팩트와 카테고리 디멘션도 만들지 않는다 | 이번 결과는 월 × 카테고리로 충분하다. 5단계에서 거래 목록이 필요하면 그때 정한다 | 거래 팩트 추가 |
| D8 | dbt 패키지를 쓰지 않는다 | 필요한 테스트는 기본 테스트 4종과 단독 테스트로 된다 | `dbt_utils` |

### 카테고리

시드 `transform/seeds/card_categories.csv` (열: `category`, `description`)

| `category` | 정의 |
| --- | --- |
| 외식 | 음식점, 배달 |
| 카페·간식 | 카페, 빵집, 디저트 |
| 마트·편의점 | 장보기와 생활 소모품 |
| 쇼핑 | 의류, 가전, 가구, 문구, 온라인 쇼핑 |
| 교통·차량 | 대중교통, 택시, 주유, 주차, 정비 |
| 주거·통신 | 관리비, 공과금, 통신비 |
| 의료·건강 | 병원, 약국, 운동 시설 |
| 문화·여가 | 책, 영화, 공연, 구독 서비스, 취미 |
| 교육 | 강의, 학원, 시험 응시 |
| 여행 | 숙박, 항공, 여행사 |
| 금융·보험 | 보험료, 연회비, 이자, 세금 |
| 기타 | 위에 맞지 않음을 **사용자가 확인한** 지출 (경조사, 기부 등) |

`미분류` 는 "맞는 규칙이 없음"이라는 상태라서 시드에 넣지 않는다. 따라서 규칙에 적을 수 없다.

시드 `transform/seeds/card_industry_rules.csv` (열: `industry`, `category`). 픽스처에 나오는 일반적인 업종만 둔다.

| `industry` | `category` | `industry` | `category` |
| --- | --- | --- | --- |
| 음식점 | 외식 | 가구 | 쇼핑 |
| 카페 | 카페·간식 | 주유 | 교통·차량 |
| 마트 | 마트·편의점 | 교통 | 교통·차량 |
| 편의점 | 마트·편의점 | 의료 | 의료·건강 |
| 의류 | 쇼핑 | 서점 | 문화·여가 |
| 가전 | 쇼핑 | 여행 | 여행 |

- `해외` 는 넣지 않는다. 어디서 샀는지일 뿐 무엇을 샀는지가 아니다. 해외 거래는 가맹점 규칙이 있어야 분류된다.
- 카드사별 규칙(`_source` 열)은 두지 않는다. 같은 업종명이 카드사마다 다른 뜻인 사례를 아직 모른다 **[가정]**. 나타나면 열을 추가한다.
- 실제 카드의 업종명은 그 카드를 추가할 때 넣는다. 일반적인 이름만 커밋하고, 드러내기 싫은 업종은 개인 규칙에 적는다.

### 개인 분류 규칙

위치는 `<raw-dir>/category_rules/card.csv`, 기본은 `data/raw/category_rules/card.csv`. **없어도 된다.**

```csv
match_type,pattern,category
exact,FAKE HOTEL,여행
contains,가짜커피,카페·간식
industry,서점,교육
```

| `match_type` | 비교 대상 | 일치 |
| --- | --- | --- |
| `exact` | 가맹점명 | 비교용 문자열이 같음 |
| `contains` | 가맹점명 | 비교용 문자열에 들어 있음 |
| `industry` | 카드사 업종 | 비교용 문자열이 같음. 공용 업종 규칙보다 우선 |

- 접두 일치와 정규식은 두지 않는다. 지점명은 `contains` 로 충분하다.
- 위치가 `--raw-dir` 아래라서 임시 폴더를 쓰는 테스트와 qa는 사용자의 규칙을 읽지 않는다. 새 옵션이 필요 없다.
- `data/raw/` 바로 아래에 파일을 두면 지금의 카드 수집이 오류로 처리한다 **[소스: `ingestion/card_files.py`]**. 하위 폴더는 허용하므로 폴더를 하나 둔다.

#### 비교용 문자열

가맹점명, 업종, 규칙의 `pattern` 에 같은 변환을 적용한다. dbt 매크로 `match_key` 하나로 만든다.

1. NFC로 맞춘다 (`nfc_normalize`)
2. 전각 ASCII(`！`~`～`)를 반각으로 바꾼다 (`translate`). DuckDB 문서에는 NFKC 함수가 없다 **[문서: [문자열 함수](https://duckdb.org/docs/2.0/sql/functions/text.html)]**
3. 소문자로 바꾼다
4. 모든 공백을 없앤다. 전각 공백과 NBSP도 포함한다 (`[\s\p{Z}]+`)

예: `ＦＡＫＥ　Hotel` → `fakehotel`. 결과에는 원래 가맹점명을 그대로 남긴다. `contains` 는 SQL `contains()` 로 비교해 `%` 나 `_` 를 특수 문자로 보지 않는다.

#### 하나를 고르는 순서

1. 우선순위: `exact` 1, `contains` 2, 개인 `industry` 3, 공용 `industry` 4
2. `contains` 끼리는 비교용 문자열이 긴 규칙
3. 길이도 같으면 비교용 문자열의 오름차순

같은 출처와 `match_type` 안에서 비교용 문자열은 유일해야 하므로 항상 하나로 정해진다. 규칙 파일의 줄 순서는 결과에 영향이 없다.

#### 마스킹과의 관계

- 규칙은 staging의 **마스킹된** 가맹점명과 비교한다. 미분류 목록에도 같은 이름이 나오므로 보이는 대로 옮겨 적으면 된다. `가짜식당 ****` 는 `contains,가짜식당` 이나 `exact,가짜식당 ****` 로 잡는다.
- 가려질 번호가 든 규칙은 일치할 수 없으므로 수집 때 거부한다.

#### 읽을 때 검사

카드 파일과 같은 방식으로 해독하고(UTF-8 BOM 유무, CP949), 오류를 최대 20건 모아 위치와 이유만 출력한다. **하나라도 틀리면 카드 거래도 적재하지 않는다**(1단계 D6과 같은 규칙).

| 상황 | 결과 |
| --- | --- |
| 폴더나 파일이 없음 | 정상. 규칙 0개 |
| 헤더만 있음 | 정상. 규칙 0개 |
| `<raw-dir>` 바로 아래에 `card`, `category_rules` 가 아닌 폴더가 있음 | 수집은 하되 개수를 알린다. 폴더 이름의 오타로 규칙이 무시된 것을 알 수 있다 |
| 0바이트, 글자를 읽을 수 없음, CSV 형식 오류 | 실패 |
| `category_rules/` 에 `card.csv` 가 아닌 것이 있음 (`.` 으로 시작하는 파일 제외) | 실패. 이름은 출력하지 않는다. 잘못 붙인 이름 때문에 규칙이 조용히 무시되지 않는다 |
| 헤더가 위 세 열과 다름 (순서는 무관) | 실패. 필요한 열 이름만 출력 |
| 칸 수가 다름, 빈 칸이 있음 | 실패. 완전히 빈 줄은 건너뛴다 |
| 모르는 `match_type` 또는 `category` | 실패. 적힌 값은 출력하지 않고 허용되는 값의 목록을 출력 |
| 같은 `match_type` 에서 비교용 문자열이 겹침 | 실패. 카테고리가 같아도 실패하며 두 줄 번호를 출력 |
| `contains` 의 비교용 문자열에 글자·숫자가 2자 미만 | 실패. `****` 같은 규칙이 가려진 가맹점 전체와 일치하는 것을 막는다 |
| `exact`·`contains` 에 가맹점명 마스킹 규칙(7자 이상)으로 가려질 번호가 있음 | 실패. "번호 대신 목록에 보이는 `****` 를 쓴다"고 안내 |

- 메시지 예: `category_rules/card.csv: 3행 category - 카테고리 목록에 없음`
- 허용되는 카테고리는 `transform/seeds/card_categories.csv` 에서 읽는다. 목록을 두 곳에 적지 않는다.
- 겹침 검사에는 `match_key` 와 같은 변환이 Python에도 필요하다. 두 구현의 결과가 같은지 pytest로 확인하고, dbt의 유일성 테스트를 안전망으로 둔다.
- 마스킹 정규식은 Polars로 검사하면 `\p{L}` 을 그대로 쓸 수 있다. Python `re` 는 이 문법을 지원하지 않는다.

### 개인정보

규칙을 어디에 둘지 비교한 결과:

| 안 | 판단 |
| --- | --- |
| 전부 dbt 시드로 커밋 (로드맵 원안) | **불가.** 가맹점명은 실제 개인 데이터다. dbt 문서도 민감한 정보가 든 데이터를 시드의 나쁜 용도로 든다 **[문서: [Seeds](https://docs.getdbt.com/docs/build/seeds)]** |
| 개인 규칙을 git에서 제외한 시드로 둠 | 파일이 없으면 `ref` 가 깨지고, 테스트도 같은 폴더를 읽어 사용자의 규칙에 영향받는다 |
| dbt가 외부 CSV를 직접 읽음 (source의 `external_location`) | 가능하다. 값은 경로나 `read_csv(...)` 같은 함수 호출이며 SQL에 그대로 들어간다 **[문서: [dbt-duckdb README](https://github.com/duckdb/dbt-duckdb/blob/1.12.0/README.md), 소스: `dbt/adapters/duckdb/relation.py`]**. 하지만 파일이 없을 때의 처리를 따로 만들어야 하고, 경로가 컴파일 결과에 남으며, 오류를 줄 번호와 이유로 바꿔 줄 곳이 없다. DuckDB의 CSV 오류에 줄 내용이 실릴 수도 있다 **[미확인: 실행하지 않음]** |
| **ingestion이 읽어 raw에 적재 (채택)** | 이미 있는 해독, 오류 형식, 값 숨김을 그대로 쓴다. `data/` 는 이미 git에서 제외되어 있다. dbt에는 표만 보이므로 컴파일 결과와 docs에 규칙이 들어가지 않는다 |

로드맵과 달라지는 점: "카테고리 매핑 시드"는 카테고리 목록과 일반 업종 규칙에만 적용된다.

| 정보 | 원본 파일 | raw | seeds | staging | intermediate | marts | git |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 개인 규칙의 가맹점명 | 있음 | 있음 | 없음 | 있음 | 없음 | 없음 | 없음 |
| 거래의 가맹점명 | 있음 | 원문 | 없음 | 번호를 가림 | 번호를 가림 | 없음 | 없음 |
| 카드 이름, 승인번호 | 있음 | 있음 | 없음 | 있음 (이름은 번호를 가림) | 없음 | 없음 | 없음 |
| 카테고리별 금액 | - | - | - | - | - | 있음 | 없음 |

테스트의 규칙과 문서의 예시는 모두 지어낸 가맹점이다.

### 데이터 흐름

```
data/raw/card/<카드사>/<기간>.csv      → raw.card_transactions      → staging.stg_card__transactions
data/raw/category_rules/card.csv (선택) → raw.card_category_rules    ┐
transform/seeds/card_industry_rules.csv → seeds.card_industry_rules  ┴→ staging.stg_card__category_rules
transform/seeds/card_categories.csv     → seeds.card_categories        (수집 검사와 dbt 테스트가 참조)

stg_card__transactions + stg_card__category_rules
  → intermediate.int_card__transactions_categorized
      → marts.fct_card_spending_monthly              (기존. 컬럼과 값 불변)
      → marts.fct_card_spending_by_category_monthly  (신규)
```

실행 명령은 그대로 두 개다. `dbt build` 는 시드도 함께 적재한다 **[문서: [build](https://docs.getdbt.com/reference/commands/build)]**.

```bash
uv run python -m ingestion card
uv run dbt build --project-dir transform --profiles-dir transform
```

규칙이나 시드를 고쳤을 때도 이 두 명령을 다시 실행한다. DB를 지울 필요는 없다. 1단계에서 만든 DB도 수집을 한 번 실행하면 새 표가 생긴다. 예외로 **시드의 열을 바꾸면** 기존 표를 비우기만 하므로 `--full-refresh` 가 필요하다 **[소스: `seeds/helpers.sql`]**.

### 테이블·컬럼 정의

#### `raw.card_category_rules`

규칙 1줄이 1행이다. ingestion이 `CREATE TABLE IF NOT EXISTS` 로 만들며, 파일이 없어도 빈 표를 만든다.

| 컬럼 | DuckDB 타입 | 제약 | 설명 |
| --- | --- | --- | --- |
| `match_type` | VARCHAR | NOT NULL, CHECK 3개 값 | `exact` / `contains` / `industry` |
| `pattern` | VARCHAR | NOT NULL | 사용자가 적은 값 (앞뒤 공백 제거, NFC) |
| `category` | VARCHAR | NOT NULL | 카테고리 |
| `_source` | VARCHAR | NOT NULL | 항상 `personal` |
| `_source_file` | VARCHAR | NOT NULL | 항상 `card.csv` |
| `_source_file_hash` | VARCHAR | NOT NULL | 파일 바이트의 SHA-256 |
| `_source_row_number` | BIGINT | NOT NULL | 파일의 실제 줄 번호 |
| `_loaded_at` | TIMESTAMPTZ | NOT NULL | 이 내용을 처음 적재한 시각 (KST) |

**적재 방식**: 거래와 달리 누적하지 않고 표 전체를 파일과 같게 맞춘다.

- `_loaded_at` 을 뺀 내용이 저장된 것과 같으면 아무것도 하지 않는다. `_loaded_at` 도 그대로다.
- 다르면 한 트랜잭션 안에서 모두 지우고 다시 넣는다. 파일이 사라졌으면 0행이 된다. 그래서 지금 DB와 처음부터 만든 DB가 항상 같다.
- 순서: 두 파일 종류를 모두 검사 → DB 열기 → 기존 거래 비교 → 거래 적재 → 규칙 교체. 거래 적재 뒤 규칙 교체만 실패하면(디스크 부족 등) "거래는 적재했지만 규칙은 반영하지 못함"을 알리고 종료 코드 1로 끝낸다. 다시 실행하면 맞춰진다. 이때 "아무것도 적재하지 않았습니다"를 출력하지 않는다.
- 출력: `개인 분류 규칙 9개` 또는 `개인 분류 규칙 파일 없음`. 규칙의 내용은 출력하지 않는다.

#### `seeds.card_categories`, `seeds.card_industry_rules`

열은 위에 적은 대로이고 모두 VARCHAR로 지정한다. 스키마는 `dbt_project.yml` 의 `seeds: lens: +schema: seeds` 로 정한다 **[문서: [schema](https://docs.getdbt.com/reference/resource-configs/schema)]**. 재정의한 `generate_schema_name` 이 시드에도 적용되어 이름은 `seeds` 그대로다 (V1).

시드에는 `_source` 와 `_loaded_at` 이 없다. "모든 테이블에 포함" 규칙의 예외다 (열린 질문 3).

#### `staging.stg_card__category_rules` (view)

개인 규칙과 공용 업종 규칙을 한 모양으로 합친 것. 규칙 1개가 1행이다.

| 컬럼 | 타입 | 설명 | 테스트 |
| --- | --- | --- | --- |
| `match_type` | VARCHAR | 일치 방식. 공용 규칙은 `industry` | not_null, accepted_values |
| `pattern_key` | VARCHAR | `match_key` 를 적용한 값 | not_null |
| `category` | VARCHAR | 카테고리 | not_null, relationships → `card_categories` |
| `priority` | INTEGER | 1~4 (위 순서) | |
| `_source` | VARCHAR | `personal` / `seed` | not_null, accepted_values |
| `_loaded_at` | TIMESTAMPTZ | 시드는 NULL | |

모델 테스트: (`_source`, `match_type`, `pattern_key`) 유일. 모두 8개.

#### `intermediate.int_card__transactions_categorized` (view)

staging의 거래 1건이 1행이다. 행을 거르지 않는다.

| 컬럼 | 타입 | 설명 | 테스트 |
| --- | --- | --- | --- |
| `transaction_id` | VARCHAR | staging과 같음 | unique, not_null |
| `transacted_date` | DATE | KST 날짜 | not_null |
| `merchant_name` | VARCHAR | 번호를 가린 가맹점명. 미분류 목록용 | not_null |
| `merchant_category` | VARCHAR | 카드사 업종. 미분류 목록용 | |
| `spend_krw` | BIGINT | staging과 같음 | |
| `category` | VARCHAR | 카테고리 또는 `미분류` | not_null, relationships (`where: "category <> '미분류'"`) |
| `category_basis` | VARCHAR | `merchant_exact` / `merchant_contains` / `industry` / `original_purchase` / `none` | not_null, accepted_values |
| `_source` | VARCHAR | 카드사 | not_null |
| `_loaded_at` | TIMESTAMPTZ | 거래의 수집 시각 | not_null |

테스트 10개. `where` 설정은 relationships에도 쓸 수 있다 **[문서: [where](https://docs.getdbt.com/reference/resource-configs/where)]**. 이름은 소스별 중간 모델의 관례를 따르고, 별도 스키마의 view로 둔다 **[문서: [구조 가이드](https://docs.getdbt.com/best-practices/how-we-structure/3-intermediate)]**. view라서 가맹점명이 한 번 더 저장되지 않는다.

**취소의 카테고리**

`refund` 행은 아래를 모두 만족하는 원거래를 찾아 그 카테고리를 그대로 쓴다.

- `_source` 와 `approval_number` 가 같다 (승인번호가 없으면 찾지 않는다)
- 원거래의 `record_type` 이 `refund` 가 아니다
- 원거래의 `transacted_date` 가 취소 날짜보다 늦지 않다
- 취소 금액의 절댓값이 원거래 금액 이하이다 (둘 중 하나가 NULL이면 이 조건은 보지 않는다)

여럿이면 `transacted_at` 이 가장 늦은 것, 그것도 같으면 `transaction_id` 오름차순으로 하나를 고른다. 찾으면 원거래가 `미분류` 여도 따르고 `category_basis` 는 `original_purchase` 다. 원거래의 규칙을 추가하면 둘이 함께 옮겨진다.

찾지 못하면 취소 행 자체의 가맹점명과 업종으로 분류한다. 원거래와 이름이 다르면 다른 카테고리로 갈 수 있다. 이때도 **월 합계와 전체 합계는 맞고 카테고리 배분만 어긋난다.** 취소와 원거래의 승인번호가 같은지는 실제 카드에서 확인해야 한다 **[가정]**. 같은 행의 상태만 바뀌는 `flag` 방식에는 이 문제가 없다. 취소를 어느 달에 반영하는지는 바뀌지 않는다.

#### `marts.fct_card_spending_by_category_monthly` (table)

| 컬럼 | 타입 | 설명 | 테스트 |
| --- | --- | --- | --- |
| `spend_month` | DATE | 그 달의 1일 (KST) | not_null |
| `_source` | VARCHAR | 카드사 | not_null |
| `category` | VARCHAR | 카테고리 또는 `미분류` | not_null, relationships (`where` 로 `미분류` 제외) |
| `spend_krw` | BIGINT | 지출. 취소가 더 크면 음수 | not_null |
| `unconverted_count` | BIGINT | 원화 금액이 없어 빠진 건수 | not_null |
| `_loaded_at` | TIMESTAMPTZ | 포함된 거래의 가장 늦은 수집 시각 | not_null |

- 모델 테스트: (`spend_month`, `_source`, `category`) 유일. 모두 8개.
- 거래가 없는 조합은 행이 없다. 거래가 있지만 합이 0이면 0으로 남는다.

#### `marts.fct_card_spending_monthly`

참조만 staging에서 intermediate로 바꾼다. 컬럼, 값, 테스트는 그대로다. 기존 "staging 합계와 일치" 테스트가 intermediate를 거치며 금액이 달라지지 않았는지도 확인하게 된다.

### 데이터 테스트

추가하는 단독 테스트:

| 이름 | 확인 | 심각도 |
| --- | --- | --- |
| `assert_categorized_matches_staging` | staging과 intermediate의 `transaction_id` 집합과 각 행의 `spend_krw` 가 같다 (NULL 포함) | error |
| `assert_category_total_matches_monthly` | 월 × 카드사마다 두 mart의 `spend_krw` 합과 `unconverted_count` 합이 같다. 한쪽에만 있는 월도 실패 | error |
| `warn_unclassified_transactions` | `미분류` 거래의 `transaction_id` 만 돌려준다. 1건 이상이면 경고 | warn |

| | 1단계 | 추가 | 2단계 |
| --- | --- | --- | --- |
| 모델 | 2 | 3 | 5 |
| 시드 | 0 | 2 | 2 |
| 데이터 테스트 | 23 | 33 (시드 4, staging 8, intermediate 10, mart 8, 단독 3) | 56 |
| unit test | 0 | 2 | 2 |
| **합계** | **25** | **40** | **65** |

시드 테스트 4개는 `card_categories.category` 와 `card_industry_rules.industry` 의 unique, not_null이다. 공용 규칙의 카테고리는 합친 뒤 `stg_card__category_rules` 에서 확인한다.

`dbt build` 가 모든 노드를 합쳐 `PASS` 로 센다고 보고 **65**를 기대값으로 둔다 (V4).

주의: 서로 독립인 두 부모를 가진 테스트가 실패하면, 두 부모에 모두 의존하는 모델만 건너뛴다 **[문서: [build](https://docs.getdbt.com/reference/commands/build)]**. 그래서 시드에 모르는 카테고리가 있으면 빌드는 실패하지만 mart는 갱신될 수 있다. 개인 규칙은 수집 단계에서 먼저 막는다. `dbt build` 가 종료 코드 0일 때만 결과를 믿는다.

#### dbt unit test

쓴다. 우선순위와 취소 짝짓기는 가짜 입력 몇 줄로 확인하는 것이 가장 분명하고, 사용자의 규칙과 거래에 영향받지 않는다.

- dbt 1.8부터 지원하고 SQL 모델에만 쓸 수 있으며 `models/` 아래 YAML에 정의한다. `dbt build` 는 unit test → 모델 → 데이터 테스트 순으로 실행한다 **[문서: [Unit tests](https://docs.getdbt.com/docs/build/unit-tests)]**
- 설치된 dbt에 기본 구현이 있고 `dbt build` 가 이를 실행한다 **[소스: `materializations/tests/unit.sql`, `dbt/task/build.py`]**. dbt-duckdb에 별도 구현은 없어 기본 구현이 쓰일 것으로 본다. 실제 동작은 V2에서 확인한다.

`unit_category_rule_precedence`

| 가맹점명 / 업종 | 규칙 | 기대 카테고리 / 근거 |
| --- | --- | --- |
| `FAKE HOTEL` / 없음 | `contains fake` 쇼핑, `exact fakehotel` 여행 | 여행 / `merchant_exact` |
| `ＦＡＫＥ　Hotel` / 없음 | 위와 같음 | 여행 / `merchant_exact` |
| `상상마트 주유소` / 없음 | `contains 상상마트` 마트·편의점, `contains 주유소` 교통·차량 | 마트·편의점 / `merchant_contains` (긴 쪽) |
| `가짜상점` / 없음 | `contains 가짜` 기타, `contains 상점` 쇼핑 | 기타 / `merchant_contains` (길이가 같아 오름차순) |
| `없는책방` / 서점 | 개인 `industry 서점` 교육, 공용 `industry 서점` 문화·여가 | 교육 / `industry` |
| `상상마트` / 서점 | `contains 상상마트` 마트·편의점 | 마트·편의점 / `merchant_contains` (업종보다 우선) |
| `상상가게` / 아주긴업종이름 | `contains 상상` 쇼핑, `industry 아주긴업종이름` 교육 | 쇼핑 / `merchant_contains` (업종 규칙이 더 길어도 우선) |
| `모르는가게` / 해외 | 없음 | 미분류 / `none` |
| `모르는가게` / 없음 | 없음 | 미분류 / `none` |

`unit_refund_follows_original_purchase`

| 취소 행 | 기대 |
| --- | --- |
| 승인번호가 같고 가맹점명과 업종이 다름 | 원거래의 카테고리, `original_purchase` |
| 승인번호가 같은 원거래가 없음 | 자신의 규칙 |
| 승인번호는 같지만 원거래가 더 늦음 | 자신의 규칙 |
| 승인번호는 같지만 취소 금액이 더 큼 | 자신의 규칙 |
| 승인번호가 같은 원거래가 둘 | 더 늦은 원거래의 카테고리 |
| 승인번호가 없음 | 자신의 규칙 |
| 원거래가 미분류이고 취소 행에는 맞는 규칙이 있음 | 미분류, `original_purchase` |
| 승인번호가 같지만 카드사가 다름 | 자신의 규칙 |
| 결제한 날에 취소 | 원거래의 카테고리 |
| 원화 금액이 없는 외화 취소 | 원거래의 카테고리 |
| 취소 금액이 음수로 왔고 절댓값이 원거래보다 큼 | 자신의 규칙 |
| 원거래의 상태가 `cancelled_purchase` | 원거래의 카테고리 |

### 미분류를 줄이는 흐름

1. `dbt build` 끝에 `warn_unclassified_transactions` 경고와 건수가 보인다. 가맹점명은 나오지 않는다.
2. 사용자가 자신의 터미널에서 목록을 본다.

   ```bash
   uv run python -m ingestion unclassified
   ```

3. `data/raw/category_rules/card.csv` 에 규칙을 적고 두 명령을 다시 실행한다.

`unclassified` 명령:

- 읽기 전용으로 DB를 열고 `미분류` 를 가맹점명과 업종으로 묶어 **건수, 금액 합, 미환산 건수, 마지막 거래일**을 보여준다. 금액 합의 절댓값이 큰 순, 건수가 많은 순, 가맹점명 순으로 정렬한다. 승인번호와 카드 이름은 보여주지 않는다.
- 0건이면 "미분류 거래 없음"과 종료 코드 0. 모델이 없으면 "dbt build를 먼저 실행"과 종료 코드 1. DB를 열 수 없으면 경로 없이 알린다.
- **가맹점명을 화면에 보여줘도 되는 이유**: 사용자가 자기 데이터를 보려고 직접 실행하는 명령이고 표준 출력에만 쓴다. 파일이나 로그에 남기지 않는다.
- **하지 말 것**: 출력을 저장소 안에 저장하거나, 3단계에서 Dagster로 실행하거나(출력이 로그로 남음), **AI 도구나 에이전트에게 실제 DB로 실행시키는 것**. 마지막은 가맹점명이 외부 모델로 전송되어 "개인 데이터는 로컬 밖으로 나가지 않는다"에 어긋난다. README의 사용법에 함께 적는다.
- `dbt show` 를 쓰지 않는 이유: 조회 결과를 dbt 이벤트로 내보내므로 **[소스: `dbt/task/show.py`]** 로그 파일에 가맹점명이 남을 수 있다.

### dbt docs

```bash
uv run dbt docs generate --project-dir transform --profiles-dir transform
uv run dbt docs serve --project-dir transform --profiles-dir transform
```

`serve` 는 브라우저에서 `http://localhost:8080` 을 연다. Ctrl+C로 끝낸다. 지금의 공식 문서는 dbt v2 기준이라 포트와 옵션이 다르다([docs](https://docs.getdbt.com/reference/commands/cmd-docs)). 아래는 설치된 1.12 코드로 확인했다.

| 질문 | 확인한 내용 |
| --- | --- |
| 외부에서 접속할 수 있나 | 아니다. 기본 호스트가 `127.0.0.1` 이다. `--host` 를 바꾸지 않는다 **[소스: `dbt/cli/params.py`]** |
| 외부로 요청을 보내나 | 페이지에 추적 코드가 있지만 manifest의 `send_anonymous_usage_stats` 가 `true` 일 때만 외부 스크립트를 읽는다. 이 프로젝트는 `false` 다 **[소스: `dbt/task/docs/index.html`, 현재 `manifest.json`]**. 그 밖의 요청이 없는지는 V5에서 본다 |
| 거래 값이 들어가나 | 카탈로그는 DB의 표·열 이름, 타입, 주석만 조회한다 **[소스: `dbt/include/duckdb/macros/catalog.sql`]**. 개인 규칙은 DB에만 있어 들어가지 않는다 |
| 경로가 들어가나 | 위 명령으로 실행하면 **들어가지 않는다.** 시드의 `root_path` 는 상대 경로 `transform` 이다 (QA에서 확인). `--project-dir` 에 절대 경로를 주면 들어갈 수 있으므로 생성물을 공유하지 않고 `--static` 도 쓰지 않는다 |
| git에서 제외되나 | 된다. 생성물은 모두 `transform/target/` 에 있고 `.gitignore` 에 이미 있다 |

모든 시드, 모델, 열과 새 source 표에 description을 쓴다.

### Dagster asset 의존 그래프

해당 없음. 3단계에서 만든다. 수집 명령 1개, 시드 2개, 모델 5개가 asset 후보다. `unclassified` 는 asset으로 만들지 않는다.

### 스케줄

해당 없음. 2단계도 수동 실행이다.

## 픽스처와 손 검산

기존 CSV는 고치지 않는다. 새 픽스처는 `tests/fixtures/raw/category_rules/card.csv` 하나다. `tests/fixtures/sample/` 에는 규칙 파일을 두지 않아 "개인 파일이 없을 때"를 그대로 시험한다.

```csv
match_type,pattern,category
contains,fake,쇼핑
exact,FAKE HOTEL,여행
contains,약국,의료·건강
contains,문구,쇼핑
contains,극장,문화·여가
contains,빵집,카페·간식
contains,가짜커피,카페·간식
contains,주유소,교통·차량
contains,상상서점,문화·여가
```

아래 숫자는 모두 픽스처의 거래 행을 직접 더한 값이다. 파이프라인을 실행한 결과가 아니다.

### `sample_card`, 개인 규칙 없음

거래는 10월 26건, 11월 38건, 12월 21건, 모두 85건이다.

업종별:

| 업종 | 10월 | 11월 | 12월 | 합계 |
| --- | --- | --- | --- | --- |
| 가전 | 1,290,000 | - | - | 1,290,000 |
| 가구 | - | 240,000 | −240,000 | 0 |
| 의류 | - | 0 (89,000 − 89,000) | - | 0 |
| 주유 | 133,700 | 331,300 | 139,800 | 604,800 |
| 교통 | 2,150 | 13,100 | 9,700 | 24,950 |
| 마트 | 110,000 | 276,500 | 101,200 | 487,700 |
| 편의점 | 41,000 | 26,000 | 21,500 | 88,500 |
| 여행 | - | - | 200,000 (300,000 − 100,000) | 200,000 |
| 음식점 | 64,600 | 121,400 | - | 186,000 |
| 카페 | 66,700 | 43,500 | 20,200 | 130,400 |
| 서점 | 59,000 | 44,300 | 26,200 | 129,500 |
| 의료 | 33,200 | 21,800 | 10,400 | 65,400 |
| 해외 | - | 32,150 | 미환산 1건 | 32,150 |
| **합계** | **1,800,350** | **1,150,050** | **289,000** | **3,239,400** |

카테고리별 (mart의 기대값):

| 카테고리 | 10월 | 11월 | 12월 | 합계 |
| --- | --- | --- | --- | --- |
| 쇼핑 | 1,290,000 | 240,000 | −240,000 | 1,290,000 |
| 교통·차량 | 135,850 | 344,400 | 149,500 | 629,750 |
| 마트·편의점 | 151,000 | 302,500 | 122,700 | 576,200 |
| 여행 | - | - | 200,000 | 200,000 |
| 외식 | 64,600 | 121,400 | - | 186,000 |
| 카페·간식 | 66,700 | 43,500 | 20,200 | 130,400 |
| 문화·여가 | 59,000 | 44,300 | 26,200 | 129,500 |
| 의료·건강 | 33,200 | 21,800 | 10,400 | 65,400 |
| 미분류 | - | 32,150 | 0 (미환산 1) | 32,150 |
| **합계** | **1,800,350** | **1,150,050** | **289,000** | **3,239,400** |
| 행 수 | 7 | 8 | 8 | **23** |

`-` 는 행이 없다는 뜻이다. 미분류는 `FAKE BOOKS` 와 `FAKE HOTEL` 2건이다.

### `sample_card`, 개인 규칙 2개

`exact,FAKE BOOKS,문화·여가` 와 `exact,FAKE HOTEL,여행` 을 넣으면 아래만 바뀐다. 월 합계는 그대로다.

| 월 | 바뀌는 행 |
| --- | --- |
| 11월 | 문화·여가 44,300 → **76,450**, 미분류 행 없어짐 |
| 12월 | 여행 200,000 그대로, `unconverted_count` 0 → **1**, 미분류 행 없어짐 |

mart는 **21행**, 미분류 0건이다.

### `fake_a`~`fake_c`, 픽스처 규칙 9개

| 월 | 카드사 | 카테고리 | 계산 | `spend_krw` |
| --- | --- | --- | --- | --- |
| 1월 | fake_a | 마트·편의점 | 12,000 + 3,500 | 15,500 |
| 1월 | fake_a | 쇼핑 | 300,000 + 50,000 | 350,000 |
| 1월 | fake_a | 문화·여가 | 20,000 − 20,000 | 0 |
| 1월 | fake_a | 카페·간식 | 4,500 | 4,500 |
| 1월 | fake_b | 의료·건강 | 8,000 | 8,000 |
| 1월 | fake_b | 쇼핑 | 취소된 문구 | 0 |
| 1월 | fake_b | 문화·여가 | 40,000 − 15,000 | 25,000 |
| 1월 | fake_b | 카페·간식 | 취소된 빵집 | 0 |
| 1월 | fake_c | 카페·간식 | 4,500 × 3 | 13,500 |
| 1월 | fake_c | 교통·차량 | 60,000 | 60,000 |
| 2월 | fake_a | 쇼핑 | −50,000 + 15,400 | −34,600 |
| 2월 | fake_a | 외식 | 90,000 − 10,000 | 80,000 |
| 2월 | fake_a | 여행 | `FAKE HOTEL` 미환산 1건 | 0 |
| 2월 | fake_a | 카페·간식 | 4,500 | 4,500 |
| 2월 | fake_c | 교통·차량 | −60,000 | −60,000 |
| 2월 | fake_c | 카페·간식 | 4,500 | 4,500 |
| 2월 | fake_c | 문화·여가 | 80,000 | 80,000 |

모두 **17행**, 미분류 0건.

| 카드사 × 월 | 합계 | 1단계 값 |
| --- | --- | --- |
| fake_a 1월 / 2월 | 370,000 / 49,900 | 같음 |
| fake_b 1월 | 33,000 | 같음 |
| fake_c 1월 / 2월 | 73,500 / 24,500 | 같음 |
| 전체 | **550,900** | 같음 |

### `fake_a`~`fake_c`, 개인 규칙 없음

업종이 없는 거래가 모두 미분류가 된다. fake_a 2건, fake_b 4건, fake_c 7건으로 **13건**.

| 월 | 카드사 | 미분류 `spend_krw` | `unconverted_count` |
| --- | --- | --- | --- |
| 1월 | fake_b | 33,000 | 0 |
| 1월 | fake_c | 73,500 | 0 |
| 2월 | fake_a | 15,400 | 1 |
| 2월 | fake_c | 24,500 | 0 |

미분류 합계 146,400. 2월 fake_a의 쇼핑은 −50,000이 되고 여행 행은 없다. mart는 **11행**, 전체 합계는 550,900이다.

## 작업 분할

순서: T1 → T2 → T3 → T4 → T5. 각각 반나절 이내. 선행은 사용자 승인이다.

| 작업 | 선행 | 산출물 |
| --- | --- | --- |
| T1. 시드와 픽스처 | 승인 | 시드 CSV 2개와 정의·테스트, `dbt_project.yml` 의 시드·intermediate 설정, 규칙 픽스처 |
| T2. 개인 규칙 수집 | T1 | 규칙 파일을 읽고 검사하는 모듈, `raw.card_category_rules` 생성과 교체, `card` 명령에 연결. 검사 표의 각 줄에 대한 테스트 |
| T3. 분류 모델 | T2 | `match_key` 매크로, source 정의, `stg_card__category_rules`, `int_card__transactions_categorized`, unit test 2개, Python과 SQL의 비교용 문자열이 같은지 확인하는 테스트 |
| T4. mart와 테스트 | T3 | `fct_card_spending_by_category_monthly`, 기존 mart의 참조 변경, 단독 테스트 3개, 손 검산 표와 비교하는 pytest, 1단계 테스트 기대값 수정 |
| T5. 미분류 명령, docs, 문서 | T4 | `unclassified` 명령과 테스트, dbt docs 확인, V 항목 결과 기록, 아래 문서 갱신 |

T5의 문서 갱신 (같은 커밋에서):

- `README.md`: 단계 상태, 규칙 파일과 미분류 명령 사용법, 가짜 데이터 기대 결과에 카테고리와 경고 1건 추가, 문서 표 (QA 보고서가 생기면 함께). 이 설계 문서의 링크는 문서를 추가하는 커밋에서 먼저 넣는다.
- `docs/architecture.md`: 로드맵의 "카테고리 매핑 시드"를 "카테고리·업종 시드와 개인 규칙 파일"로. 계층 표에서 raw에 개인 규칙, intermediate에 "번호를 가린 가맹점명"을 적고 `seeds` 스키마를 추가. "1~2단계 사이에는 intermediate 없이" 문장 삭제
- `CLAUDE.md` (사용자 확인 뒤): 폴더 구조에 `transform/seeds/`, 명령 목록에 `unclassified` 와 `dbt docs`, 시드의 `_loaded_at` 예외

### 1단계 테스트에 생기는 변화

| 테스트 | 지금 | 2단계 |
| --- | --- | --- |
| `built`, 빈 raw 표 | `PASS=25` | `PASS=65 WARN=0 ERROR=0 SKIP=0` |
| `sample_card` 실행 | `PASS=25 WARN=0` | `PASS=64 WARN=1` (미분류 2건) |
| 경계 사례 (`edge`) | `PASS=24 WARN=1` | `PASS=63 WARN=2` (규칙이 없어 미분류 경고 추가) |
| 빈 raw 표 준비 | 거래 표만 만듦 | 규칙 표도 만들어야 함 |
| 수집 없이 빌드 | `ERROR=1` | `ERROR=2` 로 예상 (raw를 읽는 모델이 2개). V4에서 확인 |
| 문자열 컬럼이 있는 스키마 | `raw`, `staging`, `marts` | `seeds`, `intermediate` 추가 |
| 월별 지출 값, raw·staging 거래 행 수 | - | 변화 없음 |

### 구현 중 확인할 것

| 번호 | 확인할 것 | 실패하면 | 결과 |
| --- | --- | --- | --- |
| V1 | 시드가 `seeds` 스키마에 한글 그대로 적재되고 `main_seeds` 는 없음 | 매크로 또는 설정 수정 | 통과. pytest로 고정 |
| V2 | dbt 1.12.8 + dbt-duckdb 1.12.0에서 view 모델의 unit test가 동작 | 같은 사례를 pytest로 옮긴다. `PASS` 는 63이 된다 | 통과. unit test 2개가 `dbt build` 에서 실행됨 |
| V3 | `translate` 가 여러 바이트 문자에서 전각 → 반각으로 바꾸고, `\p{Z}` 가 전각 공백과 NBSP를 잡음 | 정규식 치환이나 문자 단위 변환으로 대체 | 통과. 기본 다국어 평면(BMP)의 모든 글자에서 Python과 dbt의 결과가 같음을 pytest로 고정 |
| V4 | `dbt build` 요약이 65를 세고, 수집 없이 빌드하면 `ERROR=2` | 실제 값으로 문서와 테스트 수정 | 통과. 65와 `ERROR=2` |
| V5 | docs 페이지를 열 때 `localhost` 외의 요청이 0건 (브라우저 개발자 도구, 사람이 확인) | `serve` 대신 `generate` 만 쓰고 사용자에게 알림 | 통과. 개요와 모델 페이지에서 `localhost` 외의 요청 0건 (내장 브라우저의 리소스 목록) |

## 완료 기준

저장소 루트에서 실행한다. 아래를 먼저 실행하면 이후 명령은 `data/` 와 `transform/target` 을 건드리지 않는다. 규칙 파일을 `--raw-dir` 아래에서 찾으므로 사용자의 규칙도 읽지 않는다.

```bash
export LENS_QA="$(mktemp -d)"
export LENS_DUCKDB_PATH="$LENS_QA/lens.duckdb"
export DBT_TARGET_PATH="$LENS_QA/target" DBT_LOG_PATH="$LENS_QA/logs"
ingest() { uv run python -m ingestion card --raw-dir "${1:-tests/fixtures/raw}" --mapping-dir "${2:-tests/fixtures/card_mappings}"; }
build() { uv run dbt build --project-dir transform --profiles-dir transform; }
```

"새 DB"는 `LENS_DUCKDB_PATH` 를 `$LENS_QA` 아래의 다른 파일로 바꾸라는 뜻이다. 픽스처를 바꾸는 항목은 `$LENS_QA` 아래의 사본으로 한다.

| 번호 | 명령 / 입력 | 기대 결과 |
| --- | --- | --- |
| AC1 | `uv sync --locked`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy`, `uv run pytest` | 모두 종료 코드 0. 실패·건너뜀 0건. `uv.lock` 변경 없음 |
| AC2 | `ingest` | 종료 코드 0. 파일 6개, 신규 32행, 개인 규칙 9개. raw 거래 32행, 규칙 9행 |
| AC3 | `build` | 종료 코드 0. `PASS=65 WARN=0 ERROR=0 SKIP=0` |
| AC4 | 아래 조회 명령 | 카테고리 mart가 손 검산 표의 17행과 일치. 합계 550,900. `fct_card_spending_monthly` 는 1단계의 5행과 일치 |
| AC5 | `ingest` 와 `build` 를 다시 실행 | 신규 0행. raw 32행, 규칙 9행, staging 24행, intermediate 24행, mart 5행과 17행. 두 raw 표의 `_loaded_at` 불변. AC4와 같은 값 |
| AC6 | 새 DB에 `ingest tests/fixtures/sample ingestion/cards` 후 `build` (개인 규칙 없음) | "개인 분류 규칙 파일 없음". 종료 코드 0, `PASS=64 WARN=1 ERROR=0 SKIP=0`. mart가 손 검산 표의 23행과 일치. 규칙 표 0행 |
| AC7 | AC6의 DB에서 `uv run python -m ingestion unclassified` | 종료 코드 0. `FAKE BOOKS` 1건 32,150원, `FAKE HOTEL` 1건 0원 미환산 1건의 순서로 2줄. 승인번호와 `0000-` 는 0건. AC6의 `build` 출력과 로그(`$LENS_QA/logs`)에는 `FAKE BOOKS` 가 0건 (`FAKE HOTEL` 은 unit test의 입력에도 쓰여 로그에 나올 수 있다) |
| AC8 | AC6의 DB에 규칙 2개를 더한 샘플 사본으로 `ingest`, `build` | 거래 신규 0행, 규칙 2행. `PASS=65 WARN=0`. mart 21행, 11월 문화·여가 76,450, 12월 여행 200,000에 미환산 1. 월 합계 불변. `unclassified` 는 "미분류 거래 없음" |
| AC9 | AC8에서 규칙 파일을 지우고 `ingest`, `build` | 규칙 0행. AC6과 같은 23행 |
| AC10 | 새 DB에 규칙 파일을 뺀 `tests/fixtures/raw` 사본으로 `ingest`, `build` | `PASS=64 WARN=1`. mart 11행, 미분류 13건과 146,400원, 합계 550,900 |
| AC11 | 규칙의 줄 순서를 뒤집은 사본과, CP949로 바꾼 사본을 각각 새 DB에 수집하고 빌드 | 두 경우 모두 AC4와 같음 |
| AC12 | 아래 "잘못된 규칙" 9가지를 각각 AC2의 DB에 수집. 새 거래 파일 1개를 함께 넣는다 | 모두 종료 코드 1. raw 거래 32행과 규칙 9행 불변. 메시지에 위치와 이유가 있고 심은 값(`비밀가게`, `7777777`)은 표준 출력과 표준 오류에 0건 |
| AC13 | 잘못된 거래 파일 1개와 바뀐 규칙 파일을 함께 수집 | 종료 코드 1. 거래와 규칙 모두 불변 |
| AC14 | `build` 의 unit test 2개 (AC2의 DB에서 `build` 후 `uv run dbt test --select test_type:unit --project-dir transform --profiles-dir transform`. `dbt build --select "resource_type:unit_test"` 는 아무것도 실행하지 않고 종료 코드 0이므로 쓰지 않는다) | 2개 통과 |
| AC15 | 시드 `card_industry_rules` 의 카테고리 하나를 모르는 값으로 바꾼 `transform` 사본으로 `build` | 종료 코드 0이 아님. relationships 테스트가 실패로 표시됨 |
| AC16 | `uv run dbt docs generate --project-dir transform --profiles-dir transform` (AC3의 DB) | 종료 코드 0. `index.html`, `catalog.json`, `manifest.json` 생성. `catalog.json` 에 모델 5개, 시드 2개, source 2개. 세 파일에 `가짜커피`, `김가짜`, `00000007` 0건. manifest의 `send_anonymous_usage_stats` 는 `false` |
| AC17 | AC3의 DB에서 모든 스키마의 문자열 컬럼 검색 | 1단계 AC9와 같은 결과. marts의 문자열 컬럼은 `_source` 와 `category` 뿐. `main_seeds`, `main_intermediate` 없음. 타입이 정의 표와 일치 |
| AC18 | AC2~AC17 전후에 픽스처와 `data/` 의 SHA-256 비교. `git status --porcelain` | 해시 변화 없음. git에 `data/`, `*.duckdb`, `.env`, `transform/target/` 0건 |

AC4 조회 명령:

```bash
uv run python -c "
from ingestion.warehouse import connect
con = connect(read_only=True)
for row in con.sql('select spend_month, _source, category, spend_krw, unconverted_count from marts.fct_card_spending_by_category_monthly order by 1, 2, 3').fetchall(): print(row)
print(con.sql('select sum(spend_krw), count(*) from marts.fct_card_spending_by_category_monthly').fetchall())
print(con.sql('select spend_month, _source, spend_krw, unconverted_count from marts.fct_card_spending_monthly order by 1, 2').fetchall())
"
```

잘못된 규칙 (모두 `tests/fixtures/raw` 사본의 `category_rules/` 에 만든다):

| 번호 | 입력 | 번호 | 입력 |
| --- | --- | --- | --- |
| 1 | 모르는 카테고리 `비밀가게` | 6 | `contains,****,기타` |
| 2 | 카테고리에 `미분류` | 7 | `exact,비밀가게 02-7777777,기타` |
| 3 | `contains,비밀가게` 와 `contains,비밀 가게` (겹침) | 8 | 헤더 없이 `contains,비밀가게,기타` 로 시작 |
| 4 | 모르는 `match_type` 인 `비밀가게` | 9 | 파일 이름이 `비밀가게.csv` |
| 5 | `pattern` 이 빈 칸 | | |

qa 필수 시나리오: 재수집 AC5, 잘못된 파일 AC12·AC13, dbt 전체 통과 AC3. Dagster 잡 실행은 2단계에 잡이 없어 해당 없음이다.

qa와 에이전트는 `unclassified` 를 임시 DB로만 실행한다.

## 리스크

| 구분 | 리스크 | 대응 |
| --- | --- | --- |
| 데이터 품질 | 짧은 `contains` 규칙이 엉뚱한 가맹점까지 잡음 | 2자 미만 금지, 긴 규칙 우선, `category_basis` 로 원인 확인 |
| 데이터 품질 | 규칙을 고치면 지난달의 카테고리도 바뀜 | 의도한 동작이다. 항상 지금의 규칙으로 처음부터 다시 만든 결과와 같다. 월 합계는 변하지 않는다 |
| 데이터 품질 | 취소와 원거래의 승인번호가 다른 카드 | 취소가 다른 카테고리나 미분류로 갈 수 있다. 실제 카드를 추가할 때 확인 |
| 데이터 품질 | 규칙만 고치고 수집을 다시 하지 않음 | 규칙이 반영되지 않는다. README에 두 명령을 함께 적는다 |
| 데이터 품질 | 미분류 경고를 계속 무시함 | mart와 5단계 리포트에 `미분류` 가 보인다 |
| 개인정보 | 업종 시드에 실제 가맹점명을 적음 | 가맹점은 개인 규칙에만 적는다. 시드에는 가맹점 일치 방식 자체가 없다. reviewer가 시드 변경을 확인 |
| 개인정보 | 미분류 목록을 AI 도구나 이슈에 붙여 넣음 | README에 주의를 적는다. 도움이 필요하면 가짜 이름으로 바꿔 묻는다 |
| 개인정보 | 가맹점명에 사람 이름이 있음 | 1단계와 같은 한계. marts에는 가맹점명이 없다 |
| 개인정보 | docs 생성물에 저장소의 절대 경로가 들어갈 수 있음 | git 제외, 공유하지 않음 |
| 운영 | 개인 규칙은 git에 없어 지워지면 복구할 수 없음 | `data/raw/` 를 원본과 함께 로컬에 백업한다 |

## 열린 질문

2026-12-22에 모두 (가)로 정했다.

1. **카테고리 12개를 이대로 쓸지**
   - (가) 위 목록 그대로 (나) 이름이나 묶음을 바꿔서 시작 (예: 편의점을 따로, 구독 서비스를 따로)
   - 추천: (가). 나중에 시드와 규칙만 고쳐 전체 기간을 다시 분류할 수 있다.
2. **가맹점 규칙을 시드가 아니라 `data/raw/category_rules/card.csv` 에 둘지** (로드맵 변경)
   - (가) git에서 제외된 파일. 소비 습관이 기록에 남지 않는다. 대신 백업은 직접 해야 한다.
   - (나) 로드맵대로 시드로 커밋. 버전 관리가 되지만 가맹점명이 git에 영구히 남아 개인정보 규칙과 어긋난다.
   - 추천: (가)
3. **시드 2개를 "모든 테이블에 소스 식별자와 `_loaded_at`" 규칙의 예외로 둘지**
   - (가) 예외로 두고 `CLAUDE.md` 에 한 줄 적는다. 시드는 수집한 데이터가 아니라 git으로 관리하는 설정이고, 변경 시각은 git에 있다. 합친 뒤의 `stg_card__category_rules` 에는 `_source` 가 있다.
   - (나) 시드 CSV에 두 열을 손으로 적는다. 실제 적재 시각이 아니라서 의미가 없다.
   - 추천: (가)
