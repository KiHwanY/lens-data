# Stage 4. 소스 확장

> 상태: 완료 (2026-12-23). 열린 질문 3개는 모두 추천안 (가)로 정했다. QA 보고서: [4a](../qa/stage-4a-report.md), [4b](../qa/stage-4b-report.md). 실제 건강 파일(V1)과 월요일 아침의 날씨(V4)는 아직 확인하지 않았다.
> 버전과 도구 근거: `docs/decisions/001-tooling.md`. 외부 링크는 모두 2026-12-22에 확인했다.
> 표기: **[문서]** 공식 문서에서 읽음 / **[조회]** 공개 API를 직접 불러 응답을 봄 / **[소스]** 저장소의 코드에서 읽음 / **[비공식]** 개인 글이나 공개 저장소의 이슈에서 읽음 / **[가정]** 실제 데이터로 확인해야 함 / **[미확인]** 확인하지 못함. 구현하면서 실행으로 확인 (V 항목)
> 실제로 실행해 확인한 내용은 "구현 중 확인할 것"의 결과 열에 적었다.

## 목표

운동, 독서, 날씨, 환율을 수집해 날씨별 운동량과 해외 결제의 추정 원화 금액까지 만든다.

## 범위 / 범위 밖

두 묶음으로 나누고 **각각 검수, QA, 커밋한다.**

| 묶음 | 내용 | 나눈 이유 |
| --- | --- | --- |
| **4a. 파일 소스** | 운동(Apple 건강), 독서. 소스별 잡과 센서 | 네트워크가 없다. 건강 데이터의 개인정보 검수에 집중한다 |
| **4b. API 소스** | 날씨, 환율, 날씨별 운동량, 추정 환산 | 외부 통신이 처음 생긴다. 새어 나가는 정보의 검수에 집중한다. 날씨 조인에는 4a의 운동이 필요하다 |

한꺼번에 하면 성격이 다른 두 위험을 함께 검수해야 하고, API 문제가 파일 소스의 완성을 막는다. 소스 4개로 더 나누면 같은 적재 코드와 잡 구성을 네 번 검수한다.

- 범위 밖: 심박·경로·수면·칼로리, 다른 운동 앱의 파일, 독서 진도의 변화 기록, 날씨 예보, 은행 거래내역, 리포트(5단계), 신선도와 이상치(6단계)
- 바뀌지 않는 것: 카드의 수집 방식, 중복 판별, `spend_krw`, `unconverted_count` 의 값

## 설계

### 핵심 결정

| 번호 | 결정 | 이유 | 버린 안 |
| --- | --- | --- | --- |
| D1 | Apple 건강의 내보내기 zip을 **직접 읽어 운동 요약만 뽑는다** | 다른 앱에 건강 데이터를 맡기지 않는다 | 단축어나 변환 앱으로 만든 CSV·JSON |
| D2 | zip은 `data/raw/` 가 아니라 **임시 보관함 `data/inbox/health/`** 에 둔다. 뽑은 운동만 `data/raw/` 에 남기고 **zip은 사용자가 지운다** | zip에는 건강 기록 전체가 들어 있다. 뽑은 파일만으로 DB를 다시 만들 수 있다 | zip을 원본으로 계속 보관 |
| D3 | 새 raw 표 4개는 **원본의 지금 내용과 같게 맞춘다**(누적하지 않음) | 새 내보내기가 이전 것을 모두 포함하고, 독서 파일은 기존 줄이 바뀐다. 이미 개인 규칙(2단계)이 쓰는 방식이다 | 카드처럼 파일 해시로 누적: 고치거나 지운 기록이 남는다 |
| D4 | 독서는 **열 4개짜리 CSV 하나**. 필수는 제목뿐이다 | 손으로 적는 일이 짧아야 계속 적는다 | 저자, 상태, 별점까지 요구 |
| D5 | 날씨는 **Open-Meteo**, 좌표는 코드가 소수 첫째 자리로 반올림해 보낸다 | 가입과 키가 없고 월요일 아침에 일요일 값이 있다 | 기상청 ASOS (0단계의 추천. 열린 질문 1) |
| D6 | 환율은 **유럽중앙은행(ECB)의 전체 기간 파일**을 그대로 받는다 | 키가 없고 요청에 날짜도 통화도 없어 새어 나갈 것이 없다 | Frankfurter, 수출입은행, ECOS |
| D7 | API는 **고정된 시작일부터 어제까지 전부** 다시 받고, 응답을 `data/raw/` 에 새 파일로 보관한다 | 나중에 바뀐 값이 저절로 반영되고, 요청이 내 기록의 기간을 드러내지 않으며, 네트워크 없이 DB를 다시 만들 수 있다 | 최근 N일만 다시 받기: 창 크기를 추측해야 하고 병합 규칙이 필요하다 |
| D8 | 추정 원화는 **별도 컬럼**에만 둔다. `spend_krw` 에 더하지 않는다 | 실제와 추정이 섞이지 않고 1단계 값이 그대로다 | 합산, 추정하지 않음 (열린 질문 2) |
| D9 | **소스 하나 = 잡 하나.** 각 잡은 "그 소스 수집 → `dbt build` 전체"이다 | 날씨 서버가 죽거나 건강 파일이 틀려도 카드 잡은 돈다 | 잡 하나로 합침: 하나가 실패하면 dbt까지 건너뛴다 |
| D10 | HTTP와 XML 모두 표준 라이브러리를 쓴다. **새로 설치하는 패키지는 없다**(이미 있던 `certifi` 를 직접 의존성으로 선언, V5) | 주 1회 GET 2번뿐이다. `httpx` 는 요청 URL을 INFO 로그에 남기는데 **[문서: [HTTPX](https://www.python-httpx.org/logging/)]** 날씨 URL에는 위치가 있다 | `httpx`, `requests`, `lxml` |
| D11 | 책 제목과 기록 기기의 이름은 개인정보로 다룬다. marts, 로그, Dagster에 없다 | 제목에는 관심사와 신념이, 기기 이름에는 사람 이름이 드러날 수 있다 | 제목을 mart에 포함 (5단계에서 목록이 필요하면 그때 정한다) |

### 카드 코드의 재사용

| 무엇 | 처리 |
| --- | --- |
| `decode_text`, `read_records`, `visible_entries`, `normalize` | 카드 전용이 아니므로 `ingestion/csv_files.py` 로 옮긴다(동작 변화 없음). 독서와 환율이 쓴다 |
| 개인 규칙의 "같으면 두고, 다르면 한 트랜잭션에서 지우고 다시 넣기" | `warehouse.py` 의 함수 하나로 옮겨 규칙과 새 표 4개가 함께 쓴다 |
| DB 열기와 오류 변환, `IngestError`, `describe_unexpected` | 그대로 쓴다 |
| 카드 TOML 매핑, `load_idempotent`, 카드 변환 | 카드 전용으로 둔다 |
| 센서, 스케줄, 잡 | 커서 규칙이 같으므로 소스별로 만드는 함수로 바꾼다. 다른 것은 이름, 감시할 파일, 알림 문구뿐이다 |

소스 공통 클래스나 플러그인 구조는 만들지 않는다. 소스마다 모듈 하나(`workout.py`, `reading.py`, `weather.py`, `fx.py`)를 두고, zip을 읽는 부분은 `health_export.py` 로 나눈다. CSV 읽기는 `csv_files.py`, raw 표의 정의는 `raw_tables.py` 로 카드 코드에서 옮긴다. 새 공통 모듈은 두 개다: 요청을 보내는 `http.py`, "마지막 파일이 지금 상태"인 보관 규칙의 `snapshots.py`(운동, 날씨, 환율이 함께 쓴다).

### 데이터 흐름

```
4a  data/inbox/health/*.zip (사용자가 넣고 나중에 지움)
      → 운동만 추출 → data/raw/workout/apple_health/<시각>.json → raw.workout_sessions
          → stg_workout__sessions → int_workout__sessions(중복 표시) → fct_workout_daily
    data/raw/reading/books.csv → raw.reading_books → stg_reading__books → fct_reading_daily
4b  Open-Meteo → data/raw/weather/open_meteo/<시각>.json → raw.weather_daily → stg_weather__daily ┐
                                                                     int_workout__sessions ─┴→ fct_workout_weather_daily
    ECB → data/raw/fx/ecb/<시각>.zip → raw.fx_rates_daily → stg_fx__rates_daily ┐
          stg_card__transactions, int_card__transactions_categorized ─┴→ int_card__transactions_converted → 카드 mart 2개
```

### 실행

```bash
uv run python -m ingestion workout
uv run python -m ingestion reading
uv run python -m ingestion weather
uv run python -m ingestion fx
uv run dbt build --project-dir transform --profiles-dir transform
```

- 네 명령 모두 카드처럼 `--raw-dir` 를 받는다. `workout` 에는 `--inbox-dir`(기본 `data/inbox/health`)도 있다.
- **데이터가 없는 소스가 있어도 전체 build는 성공해야 한다.** 어느 수집 명령이든 DB를 열 때 raw 표를 **모두** `CREATE TABLE IF NOT EXISTS` 로 만든다. 카드만 쓰는 사람도 지금의 명령 두 개로 끝난다. 수집을 한 번도 하지 않은 DB에서 build가 실패하는 것은 1단계와 같다.
- 운동과 독서는 파일이 없으면 성공하고 0행이 된다. 카드의 "0개는 실패"는 그대로다.

| `.env` 의 새 키 (`.env.example` 에는 이름만) | 뜻 |
| --- | --- |
| `LENS_WEATHER_LOCATION` | `위도,경도`. 없으면 날씨를 받지 않는다. 형식이 틀리면 값을 보여주지 않고 실패한다 |
| `LENS_OFFLINE` | `1`(비었거나 `0` 인 것 외의 모든 값)이면 외부 요청을 하지 않고 저장된 응답만 적재한다. DB 재생성, QA, 외부 통신을 끄고 싶을 때 쓴다 |

### 보관 파일의 규칙 (운동, 날씨, 환율)

1. 새 내용을 `.` 으로 시작하는 임시 이름으로 쓰고 검사한다. 실패하면 임시 파일을 지우고 기존 파일과 표는 그대로 둔다.
2. 통과하면 `<UTC 시각>.json` 또는 `.zip`(예: `20261227T230012Z.json`)으로 이름을 바꾼다. 있는 파일은 덮어쓰지 않는다. 해석한 값이 직전 파일과 같으면 새 파일을 남기지 않는다. 운동은 zip의 해시와 내보낸 시각도 값에 넣으므로, 새로 내보낸 zip이면 운동이 같아도 파일이 하나 생긴다. 그래야 같은 zip을 다시 읽지 않고 더 오래된 내보내기를 알아본다. 시계가 뒤로 가도 새 이름은 항상 직전 파일보다 뒤다.
3. **이름순으로 마지막 파일 하나**를 읽어 표를 맞춘다. 표의 내용이 같으면 `_loaded_at` 도 그대로다. 파일이 없으면 0행이다.

- 처음부터 다시 만들어도 같은 마지막 파일을 읽으므로 결과가 같다.
- `data/raw/` 의 뜻이 "사용자가 넣은 원본"에서 "원본(사용자가 넣은 것, API에서 받은 그대로, 건강 zip에서 뽑은 운동)"으로 넓어진다. 프로그램은 새 파일을 만들 뿐 기존 파일을 고치거나 지우지 않는다.
- 용량은 모두 합쳐 주당 1MB 안팎으로 예상한다 **[가정]**. 오래된 파일은 사용자가 지워도 결과가 같다.

### 운동 (Apple 건강)

#### 입력 방식 비교

CLAUDE.md의 초기 소스는 "CSV 또는 JSON 내보내기 파일"이지만 건강 앱이 직접 내보내는 형식은 XML이다.

| 안 | 장점 | 단점 | 판단 |
| --- | --- | --- | --- |
| **건강 앱의 내보내기를 직접 읽기** | Apple이 안내하는 기능이고 다른 앱이 필요 없다. 매번 전체가 담겨 고친 내용도 따라온다 | 운동만 고를 수 없어 민감한 기록이 모두 담긴다. 파일이 크다. 공개된 형식 명세가 없다 | **채택** |
| 단축어로 CSV·JSON 만들기 | 운동만 뽑을 수 있다. 자동화도 가능해 보인다 | 필요한 값(거리, 시간)을 모두 주는지 공식 문서에서 확인하지 못했다 **[미확인]**. 사용자가 단축어를 만들고 고쳐야 한다 | 내보내기가 번거로우면 다시 검토 |
| 변환 앱으로 CSV·JSON 만들기 | 가장 편하다 | 제3자 앱에 건강 데이터 권한을 준다. 형식이 앱마다 다르고 바뀔 수 있다 | 쓰지 않음 |

#### 알려진 구조와 확실한 정도

| 내용 | 근거 |
| --- | --- |
| 건강 앱 → 사진 또는 이니셜 → "모든 건강 데이터 내보내기". 건강 및 피트니스 데이터 전체가 XML이다 | **[문서: [Apple 지원](https://support.apple.com/ko-kr/guide/iphone/iph5ede58c3d/ios)]** |
| zip 안에 본문 XML, `export_cda.xml`(임상 문서), `workout-routes/`(이동 경로 GPX), `electrocardiograms/`(심전도 CSV)가 있다 | **[비공식: [글 1](https://www.aihealthexport.com/guides/apple-health-xml-format), [글 2](https://stanislas.blog/2025/02/training-vitals-correlation-apple-health-python/)]** |
| 본문은 압축을 풀면 보통 200~500MB, 많으면 1GB 이상. 글 2의 예는 1.9GB | **[비공식]** 위와 같음 |
| 파일 이름이 기기 언어에 따라 다를 수 있다 (`내보내기.zip`) | **[비공식]**, 본문 XML의 한글 이름은 **[미확인]** |
| 최상위 `HealthData` 아래에 `ExportDate`, `Me`, `Record`, `Workout` 등이 있다 | **[비공식: [이슈](https://github.com/gauthier-se/verve/issues/138)]**. `HealthData` 라는 이름도 비공식 자료 |
| `Me` 에 생년월일, 성별, 혈액형이 있다 | **[미확인]**. 있다고 보고 막는다 |
| `Workout` 의 속성: `workoutActivityType`, `sourceName`, `startDate`, `endDate`, `creationDate`, `duration`, `durationUnit`, 옛 형식의 `totalDistance`, `totalDistanceUnit` | **[비공식: [글 3](https://www.tdda.info/extracting-more-apple-health-data)]**. UUID는 목록에 없다 |
| 거리는 옛 형식에서는 `Workout` 의 속성, 새 형식에서는 자식 `WorkoutStatistics` 의 `type`, `sum`, `unit` 에 있다 | **[비공식]** 위의 이슈와 글 2 |
| 시각은 `2026-01-07 07:00:00 +0900` 처럼 시간대 차이가 붙는다 | **[비공식]** 글 1, 이슈 |
| 내장 DTD(형식 선언)에 문법 오류가 있거나, iOS 16에서 `endDate` 가 `startDate` 로 잘못 적힌 사례가 있다 | **[비공식]** Apple 커뮤니티와 [개발자 포럼](https://developer.apple.com/forums/thread/714063)의 검색 결과. 본문은 열지 못했다 |
| 운동 종목의 전체 목록 | **[문서: [HKWorkoutActivityType](https://developer.apple.com/documentation/healthkit/hkworkoutactivitytype)]**. 파일에는 `HKWorkoutActivityTypeRunning` 처럼 적힌다 **[비공식]** |

Apple은 이 XML의 명세를 공개하지 않는다고 여러 글이 말한다. **실제 파일로 확인하기 전까지 속성 이름은 확정이 아니다** (V1).

#### 원본을 어디에 둘지

| 안 | 판단 |
| --- | --- |
| zip을 `data/raw/` 에 계속 보관 | git에는 안 올라가지만, 진단과 신체 기록 전체가 프로젝트 폴더와 백업에 회차마다 쌓인다. 폴더를 압축해 공유하거나 AI 도구가 열면 한꺼번에 나간다 |
| **임시 보관함에 넣고, 뽑은 뒤 사용자가 지움 (채택)** | 노출 시간이 짧다. 형식 해석이 틀렸을 때는 아이폰에서 다시 내보내면 된다 |
| 뽑은 뒤 프로그램이 자동 삭제 | 사용자 파일을 말없이 지우게 된다. 추출이 틀렸을 때 비교할 것이 없다 |

- 추출에 성공하면 `운동 N건을 뽑았습니다. 내보낸 zip을 지워도 됩니다` 라고 알린다. 보관함에 zip이 남아 있으면 수집할 때마다 다시 알린다. 지운 뒤에는 **휴지통도 비우고** 다운로드 폴더의 사본도 지우라고 README에 적는다.
- 아이폰에서 Mac으로는 AirDrop을 쓴다. 메일이나 메신저, 클라우드를 거치지 않는다.

#### 무엇을 읽나

**허용 목록 방식이다.** 아래에 없는 것은 해석하지도, 세지도, 저장하지도 않는다.

| 읽는 것 | 저장하는 값 |
| --- | --- |
| `ExportDate` 의 시각 | 더 오래된 내보내기를 막는 데 쓴다 |
| `Workout`: 종목, 시작, 끝, 운동 시간과 단위, 옛 형식의 거리와 단위 | 아래 표 |
| `Workout` 안의 `WorkoutStatistics` 중 `type` 이 `HKQuantityTypeIdentifierDistance` 로 시작하는 것 | 거리 |
| `Workout` 의 `sourceName` | **이름은 저장하지 않는다.** SHA-256의 앞 12자리만 `recorder_key` 로 남겨 다른 기기의 기록인지 구별한다. "김가짜의 Apple Watch"처럼 사람 이름이 들어갈 수 있다 |

**절대 raw에 넣지 않는 것**: `Me`(생년월일, 혈액형 등), 모든 `Record`(심박, 수면, 체중, 생리 주기 등), 운동의 심박 통계와 칼로리, 메타데이터, 기기 정보, `WorkoutRoute`. zip의 다른 파일(`export_cda.xml`, 경로, 심전도)은 열지 않는다. 칼로리를 빼는 이유는 기기의 추정값이고 리포트에 쓰지 않기 때문이다. 그래서 에너지 단위(kcal, kJ)를 다룰 일도 없다.

#### 읽는 방법

1. 보관함의 zip은 **한 개만** 허용한다. 둘 이상이거나 zip이 아니면 실패한다. 이름은 묻지 않고 출력하지도 않는다.
2. zip의 SHA-256과 추출 규칙 번호(코드의 상수)가 마지막 보관 파일에 적힌 것과 같으면 다시 읽지 않는다. 규칙을 고치면 번호를 올려 다시 읽게 한다.
3. 디스크에 풀지 않고 `ZipFile.open()` 으로 흘려 읽는다 **[문서: [zipfile](https://docs.python.org/3.13/library/zipfile.html)]**. `.xml` 중 최상위가 `HealthData` 인 것이 정확히 하나여야 한다. 이름에 기대지 않으므로 언어가 달라도 된다. 최상위를 알아보려고 다른 XML의 첫 태그까지는 읽을 수 있다. `export_cda.xml` 은 이름으로 걸러 열지 않는다.
4. `xml.parsers.expat` 의 시작·끝 태그 처리기로 64KB씩 읽는다. 트리를 만들지 않아 파일 크기와 메모리가 무관하다. `ElementTree.iterparse` 는 지나간 요소를 직접 지워야 하고 빠뜨리면 메모리가 계속 는다.
5. **`DOCTYPE` 블록은 읽지 않고 잘라낸다.** 블록에 `<!ENTITY` 가 있거나 1MB 안에 끝나지 않으면 실패한다. 이렇게 하면 엔티티 폭탄과 외부 엔티티가 생길 수 없고, DTD의 문법 오류도 문제가 되지 않는다.
6. 압축을 푼 크기가 10GB를 넘으면 멈춘다.

표준 라이브러리로 충분하다. Expat은 기본적으로 로컬 파일이나 네트워크에 접근하지 않고, 2.7.2보다 낮은 버전은 엔티티 폭탄 등에 취약할 수 있다 **[문서: [XML 보안](https://docs.python.org/3.13/library/xml.html)]**. 5번 덕분에 버전에 기대지 않지만 V2에서 버전을 기록한다.

본문의 XML 문법이 깨져 있으면(속성이 두 번 적힌 iOS 16 사례 등) 줄 번호만 알리고 실패한다. 추측으로 고쳐 읽지 않는다. 실제 파일이 그렇다면 V1에서 그 모양만 바로잡는 규칙을 정한다.

#### 변환

| raw 컬럼 | 규칙 |
| --- | --- |
| `activity_type` | `HKWorkoutActivityType` 을 뗀 이름(`Running`). 영문과 숫자만 허용 |
| `started_at`, `ended_at` | 시간대 차이가 반드시 있어야 한다. 시점으로 바꾼 뒤 KST로 저장한다. 끝이 시작보다 빠르면 실패 |
| `duration_seconds` | `duration` × 단위(`s`, `min`, `hr`), 반올림한 정수. 없으면 끝 − 시작. 일시 정지를 뺀 값인지는 **[미확인]** |
| `distance_m` | 단위(`m`, `km`, `mi`, `yd`, `ft`)를 m 정수로. 달리기·걷기·등산은 `DistanceWalkingRunning`, 자전거는 `DistanceCycling`, 수영은 `DistanceSwimming` 을 쓴다. 다른 종목은 거리 통계가 하나일 때만 쓴다. 없으면 옛 형식의 속성, 그것도 없으면 NULL. 거리를 재지 않는 종목에 0이 적힐 수 있어 0도 NULL로 본다 **[가정]**. `Workout` 바로 아래의 통계만 본다. 여러 종목을 묶은 운동은 안쪽에도 통계가 있다 **[가정]** |

- 운동 시간이 31일, 거리가 1만 km를 넘으면 단위를 잘못 읽은 것으로 보고 실패한다.
- 모르는 단위는 실패한다. 마일을 km로 읽는 것보다 낫다.
- 필수 속성이 없는 운동이 하나라도 있으면 전체가 실패한다. 메시지: `건강 데이터: 120345행 Workout - durationUnit을 해석할 수 없음`. 값과 기기 이름은 싣지 않는다.
- zip에 운동이 0건이면 실패한다. 형식이 바뀌어 못 찾은 것일 수 있다.
- 날짜는 한국 시간 기준이다. 해외에서 한 운동은 현지 날짜와 다를 수 있다.

#### 다시 내보냈을 때와 중복

| 경우 | 처리 |
| --- | --- |
| 새 내보내기 (이전 것을 모두 포함) | 전체를 새 상태로 본다. 앱에서 **지운 운동은 사라지고 고친 운동은 바뀐다.** 지난번에 있던 운동이 몇 건 없어졌는지 개수를 알린다 |
| 같은 zip, 이름만 바꾼 사본 | 변화 없음 |
| 더 오래된 내보내기를 나중에 넣음 | `ExportDate` 가 직전 것보다 이르면 실패. 값이 없으면 이 검사는 건너뛰고 알린다 |
| 한 파일 안에 완전히 같은 운동이 두 번 | 하나만 남기고 개수를 알린다. 키: `recorder_key`, `started_at`, `ended_at`, `activity_type`. 키만 같고 시간이나 거리가 다르면 실패 |
| **워치와 다른 앱이 같은 운동을 각각 기록** | 지우지 않고 `int_workout__sessions` 에서 `is_duplicate` 로 표시하고 mart의 합에서 뺀다 |

`is_duplicate` 의 조건: **기록 기기가 다르고, 종목(한글 분류)이 같고, 겹친 시간이 짧은 쪽의 절반 이상**인 더 나은 기록이 있다. 더 나은 순서는 거리가 있는 것, 운동 시간이 긴 것, 먼저 시작한 것, `session_id` 순이다. 같은 기기의 기록끼리는 비교하지 않는다. 기준 50%는 **[가정]** 이고, 뺀 건수는 mart의 `duplicate_count` 에 보인다.

**알려진 한계:** 세 기기가 이어 달리듯 겹치면(A와 B, B와 C는 겹치고 A와 C는 겹치지 않음) B와 C가 모두 빠진다. 드물고 `duplicate_count` 에 보이므로 SQL을 복잡하게 하지 않는다. unit test로 지금 동작을 고정했다.

#### 형식을 미리 확인하는 방법 (선택)

구현 전에 사용자가 실행해 주면 V1의 위험이 크게 준다. **속성 이름, 단위, 숫자를 0으로 바꾼 날짜 모양만** 나오고 기록의 값, 기기 이름, 경로는 나오지 않는다. 출력은 붙여 넣어도 된다. zip은 저장소 밖에 둔 채로 하고, zip 자체는 AI 도구에 주지 않는다.

```bash
uv run python -c '
import re, sys, zipfile
tags = re.compile(rb"<(HealthData|ExportDate|Workout|WorkoutStatistics)\s[^>]*>")
attrs = re.compile(rb"\s([A-Za-z]+)=\"([^\"]*)\"")
found = set()
with zipfile.ZipFile(sys.argv[1]) as archive:
    for member in archive.namelist():
        if not member.lower().endswith(".xml"):
            continue
        with archive.open(member) as file:
            for line in file:
                if b"<!ENTITY" in line:
                    found.add("ENTITY 선언 있음")
                for tag in tags.finditer(line):
                    name, pairs = tag[1].decode(), attrs.findall(tag[0])
                    if len({key for key, _ in pairs}) < len(pairs):
                        found.add(f"{name}: 같은 속성이 두 번 있음")
                    for key, value in pairs:
                        shape = ""
                        if key.endswith((b"Unit", b"unit")) and re.fullmatch(rb"[A-Za-z]{1,6}", value):
                            shape = value.decode()
                        elif key.endswith(b"Date") and re.fullmatch(rb"[0-9 :+.TZ-]+", value):
                            shape = re.sub(rb"[0-9]", b"0", value).decode()
                        found.add(f"{name} {key.decode()} {shape}")
print(*sorted(found), sep="\n")
' "여기에 zip 경로"
```

### 독서

#### 양식

`data/raw/reading/books.csv` **파일 하나**에 책 한 권을 한 줄로 적는다.

```csv
제목,시작일,완독일,쪽수
가짜 소설,2026-01-02,2026-01-10,320
상상 과학책,2026-02-01,,
```

| 열 | 규칙 |
| --- | --- |
| `제목` | **유일한 필수 값** |
| `시작일`, `완독일` | `YYYY-MM-DD`. 비워도 된다. 완독일이 비면 읽는 중이다. 완독일이 시작일보다 빠르거나 오늘(KST)보다 늦으면 실패 |
| `쪽수` | 1 이상의 정수. 모르면 비운다 |

- **적는 순간은 두 번뿐이다**: 책을 시작할 때 한 줄을 더하고, 끝냈을 때 완독일을 채운다. 시작할 때 안 적었다면 끝냈을 때 한 줄만 적어도 된다.
- 저자, 상태, 별점은 두지 않는다. 상태는 완독일로 알 수 있고 나머지는 아직 쓸 곳이 없다. 메모 같은 열을 더해도 되며, 읽지 않고 개수만 알린다. 그만 읽은 책은 그대로 두거나 줄을 지운다.
- 네 열의 이름은 모두 있어야 하고 순서는 무관하다.

| 파일 | 위치 |
| --- | --- |
| 빈 양식 (헤더만. 엑셀에서 한글이 깨지지 않게 UTF-8 BOM) | `ingestion/templates/books.csv` |
| 작성 예시 (지어낸 책) | `tests/fixtures/raw/reading/books.csv`. 테스트와 함께 쓰므로 실제 규칙과 어긋날 수 없다 |

```bash
mkdir -p data/raw/reading && cp -n ingestion/templates/books.csv data/raw/reading/books.csv
```

#### 재수집

- 이 파일이 유일한 진실이고 raw는 그 사본이다. 완독일을 채우면 행이 늘지 않고 바뀐다. 줄을 지우면 표에서도 사라진다. 읽던 도중의 상태는 남지 않으므로 "언제 몇 권을 끝냈는지"만 알 수 있다.
- **키**: 제목의 비교용 문자열(`match_key`)과 시작일. 한 파일에서 겹치면 두 줄 번호를 알리고 실패한다. 시작일이 다르면 다시 읽은 것으로 보고 둘 다 센다.
- **파일이 없거나 헤더만 있으면 0행으로 성공한다.** `reading/` 에 다른 파일이 있거나 0바이트면 실패한다.
- 오류는 `reading/books.csv: 3행 완독일 - 날짜 형식이 아님` 처럼 위치와 이유만 알린다. 제목은 출력하지 않는다.

### 날씨

#### 비교

| | Open-Meteo 과거 날씨 | 기상청 ASOS 일자료 (공공데이터포털) |
| --- | --- | --- |
| 값의 성격 | 관측이 아니라 **재분석·수치모델의 격자값** | 관측소의 **실제 관측값** |
| 키 | 비상업이면 없음. 상업용만 필요 | 필수(`ServiceKey`). 요청 파라미터로 보내므로 URL에 들어간다 |
| 조건 | 비상업만 무료. 광고나 구독이 있는 앱은 상업 | 무료, 공공누리 제1유형 |
| 호출 제한 | 분당 600, 시간당 5,000, 하루 10,000, 월 300,000. 2주를 넘는 기간은 여러 번으로 센다 | [미확인] 페이지에 없음 |
| 과거 범위 | 1940년부터 | 1904년 4월부터, 지점마다 다름 |
| 지연 | ERA5 5일, IFS는 6시간마다 갱신하고 지연 없음. 기본값은 둘을 이어 붙임 | 전일까지. 관련 안내는 "전일 자료는 당일 10시 이후"라 월요일 08:00에는 일요일이 없을 수 있다 (일자료 API에도 적용되는지는 [미확인]) |
| 나중에 바뀌나 | 며칠 뒤 다른 모델의 값으로 바뀔 수 있다 **[가정]**. 시점은 문서에서 찾지 못함 | [미확인] |
| 위치 | 위도·경도. 격자는 수 km 떨어질 수 있음 | 관측소 번호 |
| 출처 표시 | **의무.** CC BY 4.0, 값을 보여주는 곳 옆에 링크 | **의무.** 출처표시 |
| 서버 기록 | 좌표가 로그에 남을 수 있고 무료 API 로그는 90일 뒤 삭제 | [미확인] |

근거: Open-Meteo [과거 날씨](https://open-meteo.com/en/docs/historical-weather-api), [약관](https://open-meteo.com/en/terms), [요금](https://open-meteo.com/en/pricing), [라이선스](https://open-meteo.com/en/licence) / 기상청 [일자료 API](https://www.data.go.kr/data/15059093/openapi.do), [ASOS 안내](https://data.kma.go.kr/data/grnd/selectAsosRltmList.do?pgmNo=36)

0단계는 ASOS를 추천했다. 바꾸는 이유는 월요일 08:00에 지난주가 다 있어야 하고, 좌표를 반올림하면 관측소 번호와 비슷한 수준만 드러나며, 비밀값이 하나 줄기 때문이다. 대가는 관측값이 아니라는 점이다. 국지적인 소나기는 실제와 다를 수 있다.

#### 요청

| 항목 | 값 |
| --- | --- |
| 주소 | `https://archive-api.open-meteo.com/v1/archive` |
| `latitude`, `longitude` | `.env` 값을 **소수 첫째 자리로 반올림**(약 10km). 더 자세히 적어도 코드가 줄여 보낸다 |
| `start_date` / `end_date` | `2020-01-01` 상수 / 어제(KST) |
| `daily` | `temperature_2m_mean`, `temperature_2m_max`, `temperature_2m_min`, `precipitation_sum`, `snowfall_sum` |
| `timezone` | `Asia/Seoul`. 하루의 경계가 KST가 된다 |

- 공개된 예시 도시의 좌표로 같은 요청을 보내 2020-01-01~2026-12-21을 한 번에 받는 것과, 12월 22일에 전날 값이 있는 것을 확인했다 **[조회]**. 월요일 08:00에도 그런지는 V4에서 본다.
- 7년 치는 문서의 계산법으로 호출 약 182번에 해당한다(2,547일 ÷ 14). 주 1회면 제한보다 훨씬 적다.
- 검사: 필요한 항목과 단위(°C, mm, cm), 날짜가 시작일부터 어제까지 빠짐없이 이어짐, 배열 길이가 같음, 20MB 이하. 저장된 파일만 읽을 때는 시작일과 "어제까지"는 보지 않고 이어지는지만 본다.
- 마지막 날짜에서 14일보다 앞에 NULL이 있으면 서버의 문제로 보고 실패한다. 일부만 온 응답이 지난 값을 지우지 않게 하기 위해서다. 14일은 **[가정]** 이다. 기온 ±100°C, 강수량과 적설량 0~3,000을 벗어난 값도 실패한다.
- 최근 값이 NULL이면 NULL로 넣는다. 다음 주에 전체를 다시 받으며 채워진다.
- 위치를 바꾸면 **과거까지 새 위치의 날씨로 바뀐다.** 이사 이력은 다루지 않는다.

### 환율

#### 비교

| | ECB 기준환율 파일 | Frankfurter v2 | 한국수출입은행 | 한국은행 ECOS |
| --- | --- | --- | --- | --- |
| 키 | 없음 | 없음 | [미확인] | 인증키를 URL 경로에 넣음 **[비공식]** |
| KRW | 있음 (1유로당) | 있음. ECB 등 여러 기관을 중계 | 원화 기준 **[가정]** | 원화 기준 **[가정]** |
| 과거 | 전체 기간을 파일 하나로 | ECB 값은 1999-01-04부터 **[조회]** | [미확인] | [미확인] |
| 요청에 드러나는 것 | **없음** | 기간, 통화 | [미확인] | 기간, 통화 **[비공식]** |
| 휴일 | 값이 없음. 평일 16:00(CET)쯤 갱신, TARGET 휴무일 제외 | 기관별 조회는 원본 그대로. 여러 기관을 섞은 값은 주말도 있고 나중에 조금 바뀜 | [미확인] | [미확인] |
| 제한 | 안내를 찾지 못함 | 할당량 없음. 과도한 사용만 제한 | [미확인] | [미확인] |
| 이용 조건 | 출처를 밝히고 정확히 옮기면 무료. 고치면 고쳤다고 표시 | 상업 이용 가능 | 이용허락범위 제한 없음 | [미확인] |

근거: [ECB 기준환율](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html), [ECB 이용 조건](https://www.ecb.europa.eu/services/using-our-site/disclaimer/html/index.en.html), [Frankfurter](https://frankfurter.dev/docs), [Frankfurter 산출 방법](https://frankfurter.dev/methodology/), [수출입은행 (공공데이터포털)](https://www.data.go.kr/data/3068846/openapi.do). 수출입은행의 상세 페이지는 접속하지 못했고 ECOS 공식 안내는 본문을 읽지 못했다.

- 주소: `https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip`. 약 630KB이고 안에 `eurofxref-hist.csv` 가 있다 **[조회]**. CSV의 열이 `Date` 와 통화 코드들이고 없는 값이 `N/A` 라는 것은 압축을 풀어 확인하지 못했다 **[미확인]** (V3).
- 검사: CSV가 하나 있고 `Date` 와 `KRW` 열이 있음, 값이 양수, 오늘보다 뒤의 날짜가 없음, **직전 파일에 있던 (날짜, 통화)가 빠지지 않음**, 20MB 이하.
- 2020-01-01 이후만 적재한다. ECB 값은 모두 유로 기준이므로 교차 계산한다: `1통화당 원 = (1유로당 원) ÷ (1유로당 그 통화)`.
- ECB는 정보 제공용이며 거래 목적의 사용을 강하게 말린다 **[문서]**. 여기서는 어림값으로만 쓴다.
- ECB 파일이 막히면 대안은 Frankfurter의 `/v2/providers/ecb/rates` 다. 같은 ECB 값이고 KRW와 USD가 나오는 것을 확인했다 **[조회]**. 이때는 통화 목록과 시작일을 상수로 고정한다.

#### 추정 환산

원화 금액이 없는 거래(`spend_krw` 가 NULL)에만 적용한다.

- 거래일(KST)과 같거나 앞선 날 중 **가장 최근 환율**을 쓴다. 주말과 휴일은 이전 영업일 값이 된다. 7일을 넘게 거슬러 올라가야 하면 추정하지 않는다.
- `추정액 = round(외화 금액 × 1통화당 원)`, 원 단위 정수. 취소(`refund`)는 음수다. 통화 코드는 앞뒤 공백을 없애고 대문자로 비교한다.
- 원화 금액이 있는 거래는 추정하지 않는다. 나중에 원화가 채워진 파일이 들어와 그 거래의 금액으로 채택되면 추정은 사라진다.
- **카드사가 청구할 금액과 다르다.** 카드사는 자기 기준의 환율과 날짜를 쓰고 수수료가 붙을 수 있다 **[가정]**. 최근 거래의 추정은 다음 환율을 받은 뒤 조금 바뀔 수도 있다.

### HTTP와 외부로 나가는 정보

| 상황 | 처리 |
| --- | --- |
| 연결 실패, 시간 초과(한 번 기다릴 때 30초. 조금씩 계속 보내면 더 걸릴 수 있고 Dagster는 실행 30분 제한으로 끝낸다), 전송이 중간에 끊김, 5xx, 429 | `SourceUnavailableError`(`IngestError` 의 하위). Dagster가 60초 뒤 최대 3번 재시도 |
| 그 밖의 4xx, 리디렉션, 인증서 검증 실패, 검사 실패 | `IngestError`. 재시도하지 않는다. 리디렉션은 따라가지 않아 위치가 다른 서버로 가지 않는다 |
| 메시지 | `날씨: 서버가 응답하지 않음`, `날씨: HTTP 400` 처럼 소스와 상태 코드만. URL, 응답 본문, 원인 예외는 싣지 않고 `from None` 으로 끊는다 |

**요청에 담기는 것은 이것이 전부다.** 날씨: 반올림한 좌표, 고정 시작일, 어제 날짜, 고정 항목. 환율: 없음. 거래·운동·독서의 날짜 범위나 통화로 요청을 만들지 않는다. 두 모듈은 응답을 다 받은 뒤에 DB를 연다. User-Agent는 프로젝트 이름과 연락처가 없는 고정 문자열이다.

pytest는 네트워크를 쓰지 않는다. `http.py` 의 요청 함수 하나를 가짜로 바꾸고, 바꾸지 않은 요청은 항상 실패하게 하는 공통 fixture를 둔다. 요청 주소가 위 목록과 정확히 같은지도 pytest로 고정한다.

### 테이블·컬럼 정의

raw 표 4개의 공통 컬럼: `_source`, `_source_file`(이름만), `_source_file_hash`(SHA-256), `_loaded_at`(TIMESTAMPTZ) 은 NOT NULL. 독서에는 `_source_row_number`(BIGINT, 실제 줄 번호)도 있다. 개인 규칙 표처럼 PRIMARY KEY를 두지 않는다. 유일성은 수집 검사와 dbt `unique` 가 확인한다. 내용이 하나라도 바뀌면 표 전체의 `_loaded_at` 이 새 시각이 된다.

| raw 표 | 컬럼 (타입) |
| --- | --- |
| `workout_sessions` | `activity_type` VARCHAR, `started_at` TIMESTAMPTZ, `ended_at` TIMESTAMPTZ, `duration_seconds` INTEGER, `recorder_key` VARCHAR: NOT NULL. `distance_m` INTEGER. `_source` 는 `apple_health` |
| `reading_books` | `title` VARCHAR NOT NULL. `started_on` DATE, `finished_on` DATE, `pages` INTEGER. `_source` 는 `manual` |
| `weather_daily` | `weather_date` DATE NOT NULL. `temperature_mean_c`, `temperature_max_c`, `temperature_min_c`, `precipitation_mm`, `snowfall_cm` DECIMAL(6,2). `_source` 는 `open_meteo`. **좌표는 넣지 않는다** |
| `fx_rates_daily` | `rate_date` DATE, `currency` VARCHAR, `units_per_eur` DECIMAL(18,6): NOT NULL. `N/A` 는 행을 만들지 않는다. `_source` 는 `ecb` |

#### 모델 (모든 모델과 컬럼에 description)

| 모델 | 한 행 | 컬럼 | 테스트 |
| --- | --- | --- | --- |
| **4a** `stg_workout__sessions` (view) | 운동 1건 | `session_id`(키의 md5), `started_at`, `ended_at`, `workout_date`(시작 시각의 KST 날짜, `timezone` 으로 명시), `activity_type`, `activity`(한글 분류), `duration_seconds`, `distance_m`, `recorder_key`, `_source`, `_loaded_at` | 10: `session_id` unique·not_null, `activity` accepted_values, not_null 7개(`started_at`, `ended_at`, `workout_date`, `activity`, `duration_seconds`, `_source`, `_loaded_at`) |
| `int_workout__sessions` (view) | 운동 1건. 거르지 않음 | `session_id`, `workout_date`, `activity`, `duration_seconds`, `distance_m`, `is_duplicate`, `_source`, `_loaded_at` | 8: `session_id` unique·not_null, `distance_m` 외 not_null 6개 |
| `stg_reading__books` (view) | 책 1번 읽기 | `book_id`(키의 md5), `title`, `started_on`, `finished_on`, `is_finished`, `pages`, `_source`, `_loaded_at` | 6: `book_id` unique·not_null, not_null 4개(`title`, `is_finished`, `_source`, `_loaded_at`) |
| `fct_workout_daily` (table) | 날짜 × 소스 × 종목 | `workout_date`, `_source`, `activity`, `session_count`, `duration_seconds`, `distance_m`(아는 거리의 합, 모두 모르면 NULL), `duplicate_count`(합에서 뺀 건수), `_loaded_at` | 8: 키 unique, `distance_m` 외 not_null 7개 |
| `fct_reading_daily` (table) | 책을 끝낸 날 | `finished_date`, `books_finished`, `pages_finished`(아는 쪽수의 합, 없으면 0), `pages_unknown_count`, `_source`, `_loaded_at` | 7: `finished_date` unique, not_null 6개 |
| **4b** `stg_weather__daily` (view) | 날짜 | raw의 값, `_source`, `_loaded_at` | 4: `weather_date` unique·not_null, not_null 2개 |
| `stg_fx__rates_daily` (view) | 날짜 × 통화 | `rate_date`, `currency`, `krw_per_unit` DOUBLE(EUR 자신도 포함), `_source`, `_loaded_at` | 6: 키 unique, not_null 5개 |
| `int_card__transactions_converted` (view) | 거래 1건 | `transaction_id`, `transacted_date`, `category`, `spend_krw`, `estimated_krw` BIGINT(추정할 때만), `estimate_rate_date`, `_source`, `_loaded_at` | 6: `transaction_id` unique·not_null, not_null 4개 |
| `fct_workout_weather_daily` (table) | 날짜 | `workout_date`, `session_count`, `duration_seconds`, `distance_m`, `temperature_mean_c`, `precipitation_mm`, `is_wet`, `_source`, `_weather_source`, `_loaded_at` | 6: `workout_date` unique·not_null, not_null 4개(`session_count`, `duration_seconds`, `_source`, `_loaded_at`) |

`activity`: `Running` 달리기, `Walking` 걷기, `Cycling`·`HandCycling` 자전거, `Swimming` 수영, `Hiking` 등산, `FunctionalStrengthTraining`·`TraditionalStrengthTraining`·`CoreTraining` 근력, 그 밖은 모두 `기타`. 원래 이름은 `activity_type` 에 남으므로 나중에 나눌 수 있다.

카드 mart 2개에 두 컬럼을 더한다. 기존 컬럼은 이름과 값이 그대로다.

| 컬럼 | 뜻 | 테스트 |
| --- | --- | --- |
| `estimated_krw` BIGINT | 원화 금액이 없는 거래의 추정 합. **`spend_krw` 에 들어 있지 않다.** 없으면 0 | not_null |
| `unestimated_count` BIGINT | `unconverted_count` 중 환율이 없어 추정도 못 한 건수 | not_null |

5단계 표시 예: `289,000원 (+ 추정 150,000원)`. 둘을 합친 컬럼은 만들지 않는다.

#### 날씨별 운동량의 정의

- 중복을 뺀 모든 종목을 합쳐 날짜마다 1행이다. 쉰 날의 거리는 0, 운동했지만 거리를 모르는 날은 NULL이다. **첫 운동일부터 마지막 운동일까지** 모든 날을 만들고 운동이 없는 날은 0이다. 쉰 날이 빠지면 "비 오는 날 덜 했는지"를 알 수 없다. 마지막 운동일 뒤는 쉰 것인지 아직 내보내지 않은 것인지 몰라 만들지 않는다.
- 날씨가 없는 날도 남기고 날씨는 NULL이다. 날씨를 쓰지 않으면 모든 날이 NULL이다.
- `is_wet`: 하루 강수량 1.0mm 이상. 수치모델은 약한 비를 자주 만들 수 있어 0.1mm보다 높게 잡았다 **[가정]**. 강수량이 NULL이면 NULL.
- `_source` 는 `apple_health`, `_weather_source` 는 `open_meteo` 또는 NULL. `_loaded_at` 은 운동 전체와 그날 날씨의 수집 시각 중 늦은 것.
- 날씨는 하루 합계라 **운동한 시각의 날씨가 아니다.** 상관관계이며 원인으로 읽지 않는다.

#### 단독 테스트와 unit test

| 묶음 | 이름 | 확인 |
| --- | --- | --- |
| 4a | `assert_workout_total_matches_sessions` | mart와 intermediate(중복 제외)의 시간과 횟수 합이 같다 |
| 4a | `assert_reading_total_matches_staging` | 완독 권수가 같다 |
| 4b | `assert_estimate_only_when_unconverted` | `spend_krw` 가 있는 거래에 추정이 없다 |
| 4b | `assert_workout_weather_matches_workouts` | 두 운동 mart의 시간과 횟수 합이 같다 |
| 4a | unit `unit_workout_duplicates` | 다른 기기의 겹침, 같은 기기의 겹침, 종목이 다름, 절반 미만 겹침, 거리가 있는 쪽 우선 |
| 4b | unit `unit_estimate_uses_previous_business_day` | 주말, 7일 초과, 모르는 통화, 취소, 이미 원화가 있는 거래 |

`assert_category_total_matches_monthly` 에 새 두 컬럼의 비교를 더한다. 부모가 둘인 테스트는 `meta.dagster.ref` 를 적는다(3단계).

| | 3단계 | 4a | 4b |
| --- | --- | --- | --- |
| 시드 / 모델 | 2 / 5 | 2 / 10 | 2 / 14 |
| 데이터 테스트 (= check) | 56 | 97 | 125 |
| unit test | 2 | 3 | 4 |
| **`dbt build` 합계** | **65** | **112** | **145** |

### 식별·민감 정보

| 정보 | 임시 zip | `data/raw/` | raw 표 | staging | intermediate | marts | Dagster·로그 | 외부 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 심박, 수면, 생년월일, 혈액형, 심전도, 경로 | 있음 | **없음** | 없음 | 없음 | 없음 | 없음 | 없음 | 없음 |
| 기록 기기의 이름 | 있음 | 없음 (해시만) | 해시 | 해시 | 없음 | 없음 | 없음 | 없음 |
| 운동 날짜와 양 | 있음 | 있음 | 있음 | 있음 | 있음 | 있음 | 개수만 | 없음 |
| 책 제목 | - | 있음 | 있음 | 있음 | 없음 | 없음 | 없음 | 없음 |
| 위치 | - | 날씨 응답 파일에 격자 좌표 | 없음 | 없음 | 없음 | 없음 | 없음 | 반올림한 좌표 |

- 자세한 위치는 `.env` 에만 있다. `data/` 와 `.env` 는 모두 git에서 제외되어 있다.
- 기기 이름의 해시는 이름을 짐작해 맞춰 볼 수 있으므로 익명 값이 아니다. 로컬에만 두고 marts에는 넣지 않는다.
- 카드의 식별 정보가 있는 계층은 바뀌지 않는다. `int_card__transactions_converted` 에는 가맹점명을 넣지 않는다.
- 날씨 자체도 위치를 짐작하게 한다. 기온과 강수량을 공개하면 도시를 알아낼 수 있으므로 5·6단계의 공개 범위를 정할 때 함께 본다.
- 문서, 테스트, 이슈에 실제 위치와 건강 기록을 적지 않는다.

### Dagster asset 의존 그래프

```
raw/workout_sessions → stg_workout__sessions → int_workout__sessions ─┬→ fct_workout_daily
raw/weather_daily ───→ stg_weather__daily ────────────────────────────┴→ fct_workout_weather_daily
raw/reading_books ───→ stg_reading__books ───→ fct_reading_daily
raw/fx_rates_daily ──→ stg_fx__rates_daily ───┐
int_card__transactions_categorized ───────────┴→ int_card__transactions_converted → 카드 mart 2개
```

| 잡 | 내용 | 자동 실행 |
| --- | --- | --- |
| `card_refresh` | 카드 수집 → dbt build | 기존 센서, 월 08:00 |
| `workout_refresh` (4a) | 운동 추출·적재 → dbt build | 센서, 월 08:00 |
| `reading_refresh` (4a) | 독서 수집 → dbt build | 센서, 월 08:00 |
| `weather_refresh` (4b) | 날씨 수집 → dbt build | 월 08:00 |
| `fx_refresh` (4b) | 환율 수집 → dbt build | 월 08:00 |

- **API 실패가 카드를 막지 않는 이유**: 잡이 다르고, 실패한 수집은 표를 건드리지 않으며, 카드 잡의 dbt는 지난번에 받은 날씨와 환율로 계산한다. 잡은 여전히 하나씩 돌기 때문에 재시도 중인 잡(소스마다 최대 약 5분: 대기 60초 × 3, 시간 초과 30초 × 4)을 기다릴 수는 있다.
- dbt는 어느 잡에서든 전체를 만든다. 한 소스의 모델이 error 테스트에서 실패하면 다른 잡도 실패로 표시된다. 원본을 적재 전에 검사하므로 정상적으로는 코드 오류일 때만 생긴다. 소스별로 나눠 빌드하지 않는 것은 조인 mart가 어느 잡에서 만들어지는지 복잡해지기 때문이다.
- 메타데이터는 정수뿐이다. 행 수, 새 파일을 저장했는지(0/1)와, 운동에는 거리가 있는 운동 수(형식이 바뀐 것을 알아채기 위해), 사라진 운동 수와 보관함에 남은 zip 수, 독서에는 읽지 않은 열 수, 날씨와 환율에는 외부 요청을 꺼 두었는지(0/1).
- 예외 처리는 3단계와 같다. 재시도 대상에 `SourceUnavailableError` 만 더한다.
- 실패 알림은 다섯 잡을 모두 본다. 문구는 잡마다 **미리 정한 문장**(`운동 데이터 갱신에 실패했습니다. Dagster에서 원인을 확인하세요.` 등)에서 고르며 값을 끼워 넣지 않는다.

#### 센서

`health_export_added`, `reading_files_changed`. 커서와 "두 번 같으면 실행"은 카드와 같다. 큰 zip을 복사하는 중에 읽는 일도 이 규칙이 막는다.

| | 감시 | 비었을 때 |
| --- | --- | --- |
| 운동 | `data/inbox/health/` 바로 아래의 모든 파일과 폴더 | 건너뜀. zip을 지운 것은 할 일을 마친 것이다. 이미 뽑은 운동은 그대로다 |
| 독서 | `data/raw/reading/` 바로 아래의 모든 파일과 폴더 | 처음부터 비었으면 건너뜀. **실행한 적이 있는데 비워졌으면 실행**해 표도 비운다 |

- **수집이 오류로 보는 것을 모두 포함한다**(zip이 둘, zip이 아닌 파일, 하위 폴더, 다른 이름). 고치면 해시가 달라져 다시 실행된다. 파일 이름은 저장하지 않는다.
- 카드 센서는 `data/raw/` 바로 아래의 폴더 이름을 본다 **[소스]**. `workout/` 같은 폴더가 처음 생기면 카드 잡이 한 번 더 돈다. 결과는 같으므로 그대로 둔다. 카드 수집이 알리는 "쓰지 않는 폴더"의 예외 목록에 새 폴더 4개를 더한다.
- 켜져 있는 Dagster는 `.env` 를 다시 읽지 않는다 **[확인: 실행]**. 위치나 `LENS_OFFLINE` 을 바꾸면 껐다 켜야 하며 README에 적었다.
- `.env` 의 위치를 바꾼 것은 감지하지 않는다. `weather_refresh` 를 수동으로 실행한다.

### 스케줄

다섯 잡 모두 `0 8 * * 1`, `execution_timezone="Asia/Seoul"`. 순서는 정하지 않는다. 마지막에 끝난 잡의 dbt가 모든 소스를 반영한다. 놓치면 다시 켰을 때 한 번 실행한다(3단계 V4).

| 잡 | 건너뛰는 경우 |
| --- | --- |
| 운동 | 보관함이 비었고 뽑아 둔 파일도 없음 |
| 독서 | 폴더가 없거나 비어 있음 |
| 날씨 | 위치가 없고 저장된 응답도 없음 |
| 환율 | 없음. 카드만 써도 추정에 필요하다 |

- **운동은 저절로 최신이 되지 않는다.** 아이폰에서 내보내기를 해야 한다. 매주 할 필요는 없고, 다음에 내보낼 때 빠진 기간이 한 번에 채워진다.
- API가 끝내 실패하면 다음 월요일에 전체 기간을 다시 받으므로 빠진 날이 저절로 채워진다. 급하면 잡을 수동으로 실행한다. 매일 실행은 노트북이 오프라인일 때마다 알림이 와서 쓰지 않는다.

## 픽스처와 손 검산

모두 지어낸 값이다. 독서는 `tests/fixtures/raw/` 에, 나머지는 사람이 검토할 수 있게 압축을 푼 채 `tests/fixtures/health/export.xml`, `tests/fixtures/api/weather.json`, `tests/fixtures/api/eurofxref-hist.csv` 에 두고 실행할 때 압축한다. **실제 내보내기를 줄이거나 가려서 만들지 않는다.** 구조만 보고 처음부터 쓴다.

**운동** `export.xml` 의 `Workout` 7개. 거리는 표시한 것 외에는 `WorkoutStatistics` 에 둔다.

| 번호 | 기록 기기 | 시작 (파일에 적힌 대로) | 종목 | 분 | km | 확인하는 것 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 워치 | 2026-01-05 00:30:00 +0900 | Running | 30 | 5.0 | 자정 직후 |
| 2 | 워치 | 2026-01-05 19:00:00 +0900 | TraditionalStrengthTraining | 45 | - | 거리 없음 |
| 3 | 워치 | 위와 완전히 같음 | | | | 하나만 남음 |
| 4 | 워치 | 2026-01-07 07:00:00 +0900 | Running | 42 | 6.5 | |
| 5 | 다른 앱 | 2026-01-07 07:01:00 +0900 | Running | 40 | 6.4 | 4번과 중복 |
| 6 | 워치 | 2026-01-09 22:00:00 +0000 | Walking | 60 | 4.2 (옛 형식의 속성) | 01-10 07:00 KST |
| 7 | 워치 | 2026-02-01 23:50:00 +0900 | Cycling | 90.5 | 25.125 | 자정을 넘김 |

- 문법이 틀린 `DOCTYPE`, 심어 둔 값도 넣는다: `Me` 의 생년월일 `1900-01-02` 와 혈액형 `가짜혈액형`, 심박 `Record` 의 값 `7777777`, 기기 이름 `김가짜의 Apple Watch`.
- raw·staging·intermediate 6행, 그중 `is_duplicate` 1행. `fct_workout_daily` 5행, `duplicate_count` 합 1
- 시간: 1,800 + 2,700 + 2,520 + 3,600 + 5,430 = **16,050초**. 거리: 5,000 + 6,500 + 4,200 + 25,125 = **40,825m**

**독서** `reading/books.csv` (5줄)

| 제목 | 시작일 | 완독일 | 쪽수 |
| --- | --- | --- | --- |
| 가짜 소설 | 2026-01-02 | 2026-01-10 | 320 |
| 없는 역사책 | 2026-01-05 | 2026-01-10 | |
| 상상 과학책 | 2026-02-01 | | 250 |
| 가짜 소설 (다시 읽음. 제목은 같게) | 2026-02-03 | 2026-02-20 | 320 |
| 지루한 책 | 2026-01-20 | | 500 |

- raw와 staging 5행. mart 2행: 01-10은 2권 320쪽 모름 1, 02-20은 1권 320쪽 모름 0. 합계 **3권 640쪽**

**날씨**: 2026-01-04~01-31, 28일. 강수량은 01-05 12.5mm, 01-10 0.9mm, 01-20 1.0mm, 나머지 0.

| `fct_workout_weather_daily` (01-05~02-01, 28행) | 일수 | 운동 시간 |
| --- | --- | --- |
| `is_wet` = true (01-05, 01-20) | 2 | 4,500 |
| `is_wet` = false | 25 | 6,120 (2,520 + 3,600) |
| 날씨 없음 (02-01) | 1 | 5,430 |
| 합계 | 28 | **16,050** |

**환율** (1유로당)

| 날짜 | USD | JPY | KRW |
| --- | --- | --- | --- |
| 2026-12-18 | N/A | 175 | 1500 |
| 2026-12-17 | 1.2 | 175 | 1500 |
| 2026-02-16 (월) | 1.2 | 180 | 1800 |
| 2026-02-13 (금) | 1.2 | 160 | 1500 |
| 2026-01-05 | 1.25 | 160 | 1500 |

- raw 14행(15칸 − N/A 1), staging 19행(EUR 5행 추가)
- `fake_a` 의 02-15(일) 80.00 USD: 금요일 환율 1500 ÷ 1.2 = 1,250원 → **100,000원**. 월요일 값을 잘못 쓰면 120,000원이 된다.
- `sample_card` 의 12-18 120.00 USD: 당일이 `N/A` 라 12-17의 1,250원 → **150,000원**

| 카드 mart | `spend_krw` | `unconverted_count` | `estimated_krw` | `unestimated_count` |
| --- | --- | --- | --- | --- |
| 월별 fake_a 2월, 환율 있음 | 49,900 | 1 | 100,000 | 0 |
| 월별 fake_a 2월, 환율 없음 | 49,900 | 1 | 0 | 1 |
| 전체 합계 (환율 있음) | 550,900 | 1 | 100,000 | 0 |

## 작업 분할

각각 반나절 이내. T1~T6이 4a, T7~T11이 4b이며 **T6 뒤에 검수, QA, 커밋**하고 T7을 시작한다.

| 작업 | 선행 | 산출물 |
| --- | --- | --- |
| T1. 공통 부분 옮기기 | 승인 | `csv_files.py`, 표 맞추기 함수, 모든 raw 표를 만드는 함수. 기존 테스트가 그대로 통과 |
| T2. 건강 zip 읽기 | T1 | `health_export.py` 의 zip 열기, `DOCTYPE` 제거, 순차 파싱, 허용 목록, 픽스처. V1, V2 |
| T3. 운동 보관과 적재 | T2 | `snapshots.py`, 변환과 단위, 중복 검사, `workout` 명령, 노출 테스트 |
| T4. 독서 수집 | T1 | `reading.py`, `reading` 명령, 빈 양식, 픽스처, 규칙마다 테스트 |
| T5. 4a 모델 | T3, T4 | 모델 5개, 단독 테스트 2개, unit test 1개, 손 검산 비교 |
| T6. 4a Dagster와 문서 | T5 | 잡·센서·스케줄을 만드는 함수, 알림 문구, V6, 문서 갱신 |
| T7. HTTP | 4a 커밋 | `http.py`, `SourceUnavailableError`, `LENS_OFFLINE`, 네트워크 차단 fixture. V5 |
| T8. 날씨와 환율 수집 | T7 | `weather.py`, `fx.py`, 명령 2개, `.env.example`, 요청 주소와 노출 테스트. V3, V4 |
| T9. 추정 환산 | T8 | `stg_fx__rates_daily`, `int_card__transactions_converted`, 카드 mart 2개의 컬럼, unit test. V7 |
| T10. 날씨별 운동량 | T8 | `stg_weather__daily`, `fct_workout_weather_daily`, 단독 테스트 |
| T11. 4b Dagster와 문서 | T9, T10 | 잡 2개와 스케줄, V8, 문서 갱신 |

### 기존 테스트에 생기는 변화

| 테스트 | 지금 | 4a | 4b |
| --- | --- | --- | --- |
| `dbt build` 전체, 빈 raw 표 | `PASS=65` | `PASS=112` | `PASS=145` |
| `sample_card` (미분류 경고 1) | `PASS=64 WARN=1` | `PASS=111 WARN=1` | `PASS=144 WARN=1` |
| 수집 없이 빌드 | `ERROR=2` | `ERROR=4` 예상 | `ERROR=6` 예상 |
| `card_refresh` 의 materialization / check | 9 / 56 | 14 / 97 | 18 / 125 |
| 새 잡의 materialization / check | - | 13 / 97 | 17 / 125 |
| marts의 문자열 컬럼 | `_source`, `category` | `activity` 추가 | `_weather_source` 추가 |

### 구현 때 함께 고칠 문서

각 묶음과 같은 커밋에서 고친다. **이 설계 문서의 README 링크는 문서를 추가하는 커밋에서 먼저 넣는다.**

| 문서 | 4a | 4b |
| --- | --- | --- |
| `README.md` | 상태, 건강 앱에서 내보내 AirDrop으로 옮기고 지우는 순서, 독서 양식을 복사해 쓰는 방법, 잡 이름, 알림이 왔을 때 할 일, 가짜 데이터 안내 | 위치 설정(소수 첫째 자리까지만), 처음 한 번 수동 실행, `LENS_OFFLINE`, 추정액의 뜻, **출처 표시**: [Weather data by Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0, 하루 단위로 가공)와 Copernicus 표기, ECB |
| `docs/architecture.md` | 데이터 흐름에 임시 보관함, `data/raw/` 의 뜻, 계층 표, 잡 구성 | "외부 통신"에 좌표 정밀도와 요청 내용 |
| `docs/decisions/001-tooling.md` | XML을 표준 라이브러리로 읽는 이유 | HTTP 클라이언트로 `urllib` 을 고른 이유 |
| `CLAUDE.md` **변경 제안 (사용자 승인 뒤 적용)** | 초기 소스 2번 "운동 기록 CSV 또는 JSON 내보내기 파일"을 "**Apple 건강 내보내기 zip(XML). 운동 요약만 읽는다**"로. 폴더 구조에 `data/inbox/health/` 와 `ingestion/templates/`. 규칙에 "에이전트는 `data/inbox/` 를 열지 않는다". 명령 2개 | 명령 2개, 위치도 `.env` 로만 관리, QA는 `LENS_OFFLINE=1` |

`.gitignore` 는 바꿀 것이 없다. `data/` 전체가 이미 제외되어 있다.

### 구현 중 확인할 것

| 번호 | 확인할 것 | 실패하면 | 결과 |
| --- | --- | --- | --- |
| V1 | 실제 내보내기의 태그와 속성 이름, 날짜 모양, 단위, 중복 속성 유무가 "알려진 구조"와 같음 (사용자가 위의 확인 명령을 실행) | 이름과 단위를 맞춘다. 속성이 두 번 적힌 파일이면 그 태그의 두 번째 `startDate` 만 무시하는 규칙을 더한다. 확인 전에는 가짜 픽스처로 끝내고 README에 "실제 파일 미확인"이라고 적는다 | **미확인.** 확인 명령은 가짜 파일로 시험해 값이 나오지 않는 것을 봤다. 실제 파일은 사용자가 원할 때 확인하며, 그때까지 README에 적어 둔다 |
| V2 | 가짜로 만든 1GB XML을 읽을 때 최대 메모리가 300MB 아래이고 5분 안에 끝남. `pyexpat.EXPAT_VERSION` 기록 | 걸리는 시간을 README에 적고, 30분 제한(3단계)에 가까우면 필요 없는 구간을 건너뛰는 방법을 찾음 | 통과. 가짜 1GB를 8초, 최대 메모리 26MB로 읽음. Expat 2.11.0 |
| V3 | ECB 압축 파일의 CSV가 `Date`, 통화 열과 `N/A` 모양이고 2020년 이후 `KRW` 가 있음 | 모양에 맞춰 파서를 고침. 못 쓰면 Frankfurter의 ECB 값 | 통과. 열은 `Date` 와 통화 코드, 없는 값은 `N/A`, `KRW` 있음. 줄 끝에 쉼표가 하나 더 있어 이름 없는 빈 열이 생긴다 |
| V4 | 월요일 08:00 KST에 일요일 날씨가 NULL이 아님 (사람이 한 번 확인) | NULL로 두고 다음 주에 채운다. 불편하면 날씨만 10:00으로 옮김 | **월요일은 미확인.** 수요일(2026-12-23) 09:55에는 전날 값이 모두 있었다 |
| V5 | uv가 설치한 Python의 `urllib` 이 macOS에서 두 주소의 인증서를 검증하고, 두 서버가 고정 User-Agent를 받아 줌 | `certifi`(이미 `uv.lock` 에 있음)를 직접 의존성으로 선언. **검증을 끄지 않는다** | **실패 → 대안 적용.** `urllib` 의 기본 설정은 인증서를 검증하지 못했다(`CERTIFICATE_VERIFY_FAILED`). `certifi` 의 목록을 넘기면 ECB가 200을 준다. `certifi` 를 직접 의존성으로 선언했고, 외국의 공개 도시 좌표로 Open-Meteo도 200을 확인했다 |
| V6 | 같은 dbt asset을 여러 잡이 함께 쓰고, 두 센서가 비었을 때 표대로 동작 | 잡마다 dbt asset을 고르는 방식을 바꿈 | 함수를 직접 불러 통과. 잡 3개가 같은 dbt asset을 쓰고(카드 14/97, 나머지 13/97) 비었을 때의 동작도 표와 같다. QA에서 실제 `dagster dev` 로 센서 3개와 실패 알림이 동작하는 것도 확인 |
| V7 | dbt-duckdb의 unit test와 view에서 `ASOF LEFT JOIN` 이 동작. DuckDB는 짝이 없는 왼쪽 행을 NULL로 남긴다 **[문서: [ASOF](https://duckdb.org/docs/2.0/guides/sql_features/asof_join)]** | 일반 조인과 `row_number` 로 바꿈 | 통과. unit test와 view에서 `asof left join` 이 동작하고 짝이 없는 거래가 NULL로 남음 |
| V8 | 실패한 API 요청의 주소와 좌표가 터미널, `data/dagster/`, dbt 로그에 없음 | 저장되는 경로를 찾아 막음 | pytest로 통과. 실패한 요청 뒤 저장된 이벤트와 터미널 출력에 주소와 좌표 0건. QA에서 사본의 실제 `data/dagster/` 와 dbt 로그에도 0건 |

## 완료 기준

3단계와 같이 `.env` 와 `data/` 를 뺀 사본에서만 실행한다. 저장소 루트에서 먼저 실행한다.

```bash
export LENS_QA="$(mktemp -d)"
rsync -a --exclude /.git --exclude /.venv --exclude /data --exclude /.env --exclude /transform/target --exclude /transform/logs ./ "$LENS_QA/repo/"
cd "$LENS_QA/repo" && uv sync --locked
mkdir -p data/raw data/inbox/health data/warehouse data/dagster
cp -R tests/fixtures/raw/. data/raw/
cp tests/fixtures/card_mappings/*.toml ingestion/cards/
uv run python -m zipfile -c data/inbox/health/export.zip tests/fixtures/health/export.xml
ln -s ../../dagster.yaml data/dagster/dagster.yaml
printf 'LENS_OFFLINE=1\n' > .env
unset LENS_DUCKDB_PATH DBT_TARGET_PATH DBT_LOG_PATH LENS_WEATHER_LOCATION
export LENS_OFFLINE=1 DAGSTER_HOME="$PWD/data/dagster"
ingest() { uv run python -m ingestion "$1"; }
build() { uv run dbt build --project-dir transform --profiles-dir transform; }
run() { uv run dagster job execute -m orchestration.definitions -j "$1_refresh"; }
sql() { uv run python -c "import sys; from ingestion.warehouse import connect; print(*connect(read_only=True).execute(sys.argv[1]).fetchall(), sep='\n')" "$1"; }
api() {
  mkdir -p data/raw/weather/open_meteo data/raw/fx/ecb
  cp tests/fixtures/api/weather.json data/raw/weather/open_meteo/20261219T000000Z.json
  uv run python -m zipfile -c data/raw/fx/ecb/20261219T000000Z.zip tests/fixtures/api/eurofxref-hist.csv
}
```

`run` 뒤에는 3단계의 확인 명령으로 상태와 개수를 본다(출력: `전체 실행 수, 상태, materialization, check, 통과하지 못한 check`). "새 사본"은 위 과정을 새 폴더에서 다시 하라는 뜻이다.

### 4a

| 번호 | 명령 / 입력 | 기대 결과 |
| --- | --- | --- |
| A1 | `uv sync --locked`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy`, `uv run pytest` | 모두 종료 코드 0. 실패·건너뜀 0건. 테스트 수가 191개보다 많음. `uv.lock` 변경 없음 |
| A2 | `ingest card`, `ingest workout`, `ingest reading`, `build` | 모두 종료 코드 0. `PASS=112 WARN=0 ERROR=0 SKIP=0`. zip을 지워도 된다는 안내가 나옴 |
| A3 | `sql "select count(*), sum(session_count), sum(duration_seconds), sum(distance_m), sum(duplicate_count) from marts.fct_workout_daily"` 와 `sql "select finished_date, books_finished, pages_finished, pages_unknown_count from marts.fct_reading_daily order by 1"` | `(5, 5, 16050, 40825, 1)`. 01-10 `2, 320, 1` 과 02-20 `1, 320, 0`. raw 6행과 5행. 걷기의 날짜는 01-10 |
| A4 | A2를 한 번 더. 이어서 zip을 지우고 한 번 더 | 두 번 모두 값과 행 수, raw의 `_loaded_at` 불변. `data/raw/workout/apple_health/` 의 파일은 1개 |
| A5 | zip을 지운 채 DB를 지우고 A2를 다시 | `_loaded_at` 을 뺀 모든 mart가 A3과 같음 |
| A6 | 7번 운동을 빼고 4번을 43분으로 고친, `ExportDate` 가 하루 뒤인 zip으로 `ingest workout`, `build`. 이어서 처음 zip을 다시 넣고 `ingest workout` | 사라진 운동 1건을 알림(4번은 끝나는 시각을 그대로 둠). raw 5행, 합계 10,680초. 처음 zip은 더 오래된 내보내기라 종료 코드 1, 표 불변 |
| A7 | `books.csv` 의 `상상 과학책` 에 완독일 `2026-02-25` 를 채워 `ingest reading`, `build` | raw 5행 그대로. 합계 4권 890쪽. 되돌리면 A3과 같음 |
| A8 | 새 사본에서 보관함과 `data/raw/reading` 을 비우고 `ingest card`, `ingest workout`, `ingest reading`, `build`. 빈 양식만 복사해 한 번 더 | 모두 종료 코드 0, `PASS=112`. 새 mart 2개는 0행, 카드 합계 550,900 |
| A9 | 아래 "잘못된 입력"을 각각 A2의 DB에 수집 | 종료 코드 1. raw 표와 `data/raw/` 불변, 임시 파일 없음. 위치와 이유가 나오고 심은 값은 출력에 0건 |
| A10 | A2 뒤 `data/raw/workout/`, DB의 모든 문자열 컬럼, 출력, dbt 로그에서 `1900-01-02`, `가짜혈액형`, `7777777`, `김가짜`, `Apple Watch` 검색 | 모두 0건. 픽스처 XML에서는 각각 1건 이상(대조군) |
| A11 | 새 사본에서 `run card`, `run workout`, `run reading` | 모두 종료 코드 0. 차례로 `1 SUCCESS 14 97 0`, `2 SUCCESS 13 97 0`, `3 SUCCESS 13 97 0`. A3과 같은 값 |
| A12 | 보관함의 zip을 깨진 내용으로 바꾸고 `run workout`, 이어서 `run card`. 처음 zip으로 되돌리고 `run workout` | 운동은 `FAILURE 0 0 0`, 재시도 0회. **카드는 `SUCCESS 14 97 0`.** 되돌린 뒤 성공 |
| A13 | 새 사본에서 `uv run dagster dev`. 5분 뒤 확인. 보관함에 두 번째 zip을 넣고 5분, 둘 다 지우고 5분, `books.csv` 를 지우고 5분 | 처음 3건(잡마다 1건). 첫 운동 실행이 `data/raw/workout/` 을 만들어 카드가 한 번 더 실행될 수 있다. 운동 실패 1건과 운동 문구의 알림 1번(사람이 확인). zip을 지운 뒤 새 실행 0건이고 운동 mart 그대로. 독서 성공 1건에 독서 mart 0행 |
| A14 | A11과 A12의 `data/dagster/` 를 3단계 AC10의 방법(원문, `\uXXXX`, 압축 해제)으로 검색 | A10의 값과 `가짜 소설` 0건. 대조군 `fct_reading_daily` 1건 이상 |

잘못된 입력 (운동은 픽스처를 고쳐 만든 zip, 독서는 `books.csv` 사본. 독서에는 `비밀제목` 을 심는다):

| 번호 | 입력 | 번호 | 입력 |
| --- | --- | --- | --- |
| 1 | zip이 아닌 파일 | 8 | 날짜에 시간대 차이가 없음 |
| 2 | 중간에 잘린 XML | 9 | `DOCTYPE` 에 `<!ENTITY` 가 있음 (엔티티 폭탄, 외부 파일 두 가지) |
| 3 | `HealthData` 가 없는 zip | 10 | 독서: 헤더 없이 `비밀제목` 줄만 |
| 4 | 운동이 0건 | 11 | 독서: 날짜가 `2026/01/05` |
| 5 | 모르는 거리 단위 `김가짜` | 12 | 독서: 완독일이 시작일보다 빠름, 완독일이 내일 |
| 6 | `duration` 이 숫자가 아님 | 13 | 독서: 제목과 시작일이 같은 2줄 |
| 7 | `startDate` 가 두 번 적힘 | 14 | 독서: `reading/비밀제목.csv` 를 추가 |

pytest에서 따로 본다: 새 형식과 옛 형식의 거리, 마일과 야드, 본문 XML의 한글 이름, `export_cda.xml` 과 경로 파일이 든 zip에서 그 파일을 열지 않음, 큰 XML에서 메모리가 파일 크기만큼 늘지 않음.

### 4b

| 번호 | 명령 / 입력 | 기대 결과 |
| --- | --- | --- |
| B1 | A1과 같음 | 모두 종료 코드 0. `uv.lock` 변경 없음(V5에서 `certifi` 를 선언했다면 새로 설치되는 패키지 없음) |
| B2 | `api`, 다섯 소스를 모두 `ingest`, `build` | 종료 코드 0, `PASS=145 WARN=0 ERROR=0 SKIP=0`. raw 날씨 28행, 환율 14행 |
| B3 | `sql "select is_wet, count(*), sum(duration_seconds) from marts.fct_workout_weather_daily group by 1 order by 1 nulls last"` | `(False, 25, 6120)`, `(True, 2, 4500)`, `(None, 1, 5430)` |
| B4 | `sql "select sum(spend_krw), sum(unconverted_count), sum(estimated_krw), sum(unestimated_count) from marts.fct_card_spending_monthly"` 와 같은 조회를 카테고리 mart에 | 둘 다 `(550900, 1, 100000, 0)`. 1단계의 월별 5행과 2단계의 17행은 그대로 |
| B5 | B2를 한 번 더 | 값, 행 수, raw의 `_loaded_at` 불변. `data/raw/` 에 새 파일 없음 |
| B6 | DB를 지우고 B2를 다시 | 네트워크 없이 `_loaded_at` 을 뺀 모든 mart가 같음 |
| B7 | 새 사본에서 `api` 없이 보관함을 비우고 `ingest card`, `ingest weather`, `ingest fx`, `build` | 종료 코드 0, `PASS=145`. 추정 0, `unestimated_count` 1. `fct_workout_weather_daily` 0행 |
| B8 | 강수량 하나를 바꾼 응답을 더 늦은 이름으로 추가하고 `ingest weather`, `build` | raw 28행 그대로, 바뀐 값이 반영됨. 앞의 파일은 불변 |
| B9 | 새 사본에서 `api` 뒤 다섯 잡을 `run` | 모두 `SUCCESS`. 카드 `18 125 0`, 나머지 `17 125 0`. B3, B4와 같은 값 |
| B10 | 마지막 환율 파일을 깨진 내용으로 바꾸고 `run fx`, 이어서 `run card` | 환율 `FAILURE`, 재시도 0회. 카드 `SUCCESS 18 125 0`, `estimated_krw` 100,000 유지 |
| B11 | pytest: 시간 초과, 5xx, 429, 400, 리디렉션, 큰 응답, 기간이 짧아진 응답을 흉내 냄 | 앞의 셋은 재시도 3회, 나머지는 0회. 표와 기존 파일 불변, 임시 파일 없음. 같은 DB에서 카드 잡 성공 |
| B12 | pytest: 지어낸 위치 `12.3456,98.7654` 로 성공과 실패를 각각 실행 | 요청 주소가 설계의 목록과 정확히 같고 좌표는 `12.3`, `98.8`. DB, 저장된 이벤트, 출력에 `12.3456`, `98.7654`, `98.8`, `latitude=` 0건 |
| B13 | pytest: 운동·카드·독서 데이터를 바꿔 가며 요청을 만듦 | 요청 주소가 모두 같음 |
| B14 | 새 사본에서 외부 요청을 한 번 허용(`.env` 와 셸의 `LENS_OFFLINE` 을 지움): `ingest fx`, `LENS_WEATHER_LOCATION=52.5,13.4` 로 `ingest weather`. 좌표는 외국의 공개된 도시이며 **실제 위치를 쓰지 않는다** | 종료 코드 0. 응답 파일이 하나씩 생기고 날씨는 어제까지. 바로 다시 실행하면 표의 `_loaded_at` 불변 |
| B15 | 전체 과정 전후로 원래 저장소의 `data/`, `tests/fixtures/`, `transform/target/` 의 SHA-256과 `git status --porcelain` 비교 | 변화 없음. git에 `.env`, `data/` 0건. **4a의 QA에서도 확인한다** |

qa 필수 시나리오: 재수집 A4·B5, 잘못된 파일 A9·A12·B10, dbt 전체 통과 A2·B2, Dagster 잡 A11·B9, 자동 실행 A13.

## 리스크

| 구분 | 리스크 | 대응 |
| --- | --- | --- |
| 데이터 품질 | **실제 `export.xml` 이 알려진 구조와 다름** | 모르는 모양은 조용히 넘기지 않고 실패한다. V1의 확인 명령을 먼저 실행하면 구현 전에 알 수 있다 |
| 데이터 품질 | iOS가 올라가며 형식이 바뀜 | 필수 속성이 없거나 0건이면 실패하고 지난 기록은 남는다 |
| 데이터 품질 | 중복 판정이 진짜 운동을 빼거나 중복을 놓침 | 기록은 지우지 않고 표시만 한다. `duplicate_count` 로 보이고 기준을 고치면 dbt만 다시 돌리면 된다 |
| 데이터 품질 | 내보내기를 오래 하지 않아 최근 주가 비어 보임 | 마지막 운동일 뒤는 0으로 채우지 않는다 |
| 데이터 품질 | 독서 파일을 실수로 지우거나 비우면 표도 빈다 | 되살리면 복구된다. git에 없으므로 직접 백업한다. README에 적는다 |
| 데이터 품질 | 날씨가 관측이 아니라 모델값이고 집에서 먼 격자일 수 있음 | 날씨별 비교에만 쓴다. 불만족스러우면 기상청으로 바꾼다. staging 뒤는 그대로다 |
| 데이터 품질 | 추정액을 실제 지출로 오해함 | 컬럼을 나누고 이름에 `estimated` 를 쓴다. 5단계는 항상 "추정"이라고 표시한다 |
| 데이터 품질 | ECB에 없는 통화로 결제 | `unestimated_count` 에 남는다 |
| 운영 | API의 형식이나 조건이 바뀜 | 적재 전 검사로 실패하고 알린다. 지난 값은 남는다 |
| 운영 | 월요일마다 잡 5개가 dbt를 5번 실행함 | 하나씩 차례로 돈다. 불편하게 느려지면 6단계에서 합친다 |
| 운영 | 오프라인이면 알림이 2번 옴 | 날씨와 환율이 따로 알린다. 다음 주에 저절로 채워진다 |
| 개인정보 | **건강 zip을 지우지 않고 잊음** | 수집할 때마다 알리고 메타데이터에 남은 개수를 적는다. 백업(Time Machine 등)에 이미 들어간 사본은 따로 지워야 한다 |
| 개인정보 | 에이전트나 AI 도구가 건강 zip을 열어 외부로 전송됨 | 형식 확인은 사용자가 직접 실행하는 명령으로만 한다. `CLAUDE.md` 에 규칙을 제안한다 |
| 개인정보 | 나중에 심박이나 경로를 읽게 고침 | A10의 검사를 pytest로 고정하고 reviewer가 허용 목록의 변경을 확인 |
| 개인정보 | 위치가 커밋되거나 로그에 남음 | `.env` 로만 받고, 값과 URL을 출력하지 않으며, B12로 고정한다 |
| 개인정보 | 나중에 "내 거래가 있는 기간만" 받게 고침 | B13이 실패한다 |
| 개인정보 | `data/raw/weather/` 를 공유함 | 격자 좌표가 있다. 공유하지 않는다고 README에 적는다 |

## 열린 질문

2026-12-22에 모두 (가)로 정했다. 운동 앱(Apple 건강)과 독서 기록(아직 없음)은 2026-12-22에 확인했다.

1. **날씨를 어디서 받을지**
   - (가) Open-Meteo. 가입이 없고 월요일 아침에 지난주가 다 있다. 대신 약 10km로 뭉갠 위치가 해외 서버에 전달되고, 관측이 아니라 계산된 값이다.
   - (나) 기상청. 실제 관측값이고 관측소 번호만 보낸다. 직접 가입해 키를 발급받아야 하고, 월요일 실행을 오전 늦게로 옮겨야 할 수 있다.
   - (다) 날씨를 쓰지 않는다. 위치가 나가지 않지만 날씨별 운동량이 비어 있게 된다.
   - 추천: **(가)**. 위치는 직접 `.env` 에 적고 저장소나 대화에는 적지 않는다. 적기 전까지는 (다)와 같다.
2. **원화 금액이 아직 없는 해외 결제를 어림해서 보여줄지**
   - (가) 따로 보여준다: `289,000원 (+ 추정 150,000원)`. 큰 해외 결제를 놓치지 않는다. 실제 청구액과는 다르다.
   - (나) 지금처럼 "1건 빠짐"이라고만 보여준다. 환율 수집이 필요 없어져 4b의 작업이 줄어든다.
   - 추천: **(가)**. 실제 지출 숫자는 어느 쪽이든 바뀌지 않는다.
3. **건강 앱에서 내보낸 zip을 어떻게 할지**
   - (가) 운동만 뽑은 뒤 직접 지운다. 심박, 수면, 혈액형, 이동 경로가 컴퓨터에 남지 않는다. 나중에 다른 항목이 필요하면 아이폰에서 다시 내보내면 된다.
   - (나) 지우지 않고 보관한다. 다시 내보낼 필요는 없지만 민감한 기록 전체가 컴퓨터와 백업에 계속 쌓인다.
   - 추천: **(가)**. 프로그램이 대신 지우지는 않고, 지워도 될 때 알려준다.
