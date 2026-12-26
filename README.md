# 가상 반도체 팹 실시간 생산 모니터링 파이프라인

메타코드 데이터엔지니어링 8기 프로젝트 "안정적인 파이프라인 구축 및 로드 테스트" (4주, 8회).

## 프로젝트 목표

> 공개 반도체 팹 모델(SMT2020)로 lot 이동·측정·장비 고장 이벤트를 실시간으로 만들어
> **Kafka → Spark → 저장 → Airflow**로 흘리고, Q-time 초과·규격 이탈·장비 고장을 바로 잡아내는
> 파이프라인을 만든 뒤, 투입량을 키워 가며 **어디까지 견디는지 로드 테스트**한다.

## 지금 상태 (2026-12-26)

| 부분 | 상태 |
|---|---|
| 데이터: SMT2020 엑셀 → `model/lvhm.json` | 완료 |
| 생성기 [`generator/fab_sim.py`](generator/fab_sim.py) | 완료. 이산 사건 시뮬레이션, 팹 61일을 약 10초에 계산. 측정은 웨이퍼 단위, lot 번호는 투입 시각 |
| Kafka 3 broker + 토픽 3개 + Kafka UI (로컬 Docker) | 완료. 브로커 1대가 멈춰도 유실 0 |
| 수집기 [`consumer/collect.py`](consumer/collect.py) → 로컬 JSONL | 완료. 품질 검사, 이어받기. lot 이동과 장비 고장 기록을 저장(측정은 아직) |
| 검사 consumer [`consumer/check_consumer.py`](consumer/check_consumer.py) | 완료. 유실·중복·순서 확인 |
| Spark 배치 [`jobs/daily_area.py`](jobs/daily_area.py) | 완료. 저장된 7일치 906,443건 → 중복 제거 865,481건 → 날짜·구역 집계 91행 (Parquet) |
| Spark 배치 [`jobs/daily_tool.py`](jobs/daily_tool.py) | 완료. 장비 고장 기록 → 구역별 고장 횟수·멈춘 시간. 12/1, 12/2 이틀치 |
| **Airflow [`dags/fab_daily.py`](dags/fab_daily.py)** | **완료. 날짜를 받아 수집 → Spark → 건수 확인. 데이터가 없는 날짜는 실패로 끝난다** |
| 실시간 화면 [`viewer/live.py`](viewer/live.py) | 완료 |
| 로드 테스트 / FastAPI | 다음 |

### 회차별 기록

README는 지금 상태만 적는다. 회차마다 실행한 기록과 건수는 따로 둔다.

| 회차 | 내용 | 기록 |
|---|---|---|
| 1 | 주제·데이터 선정 | — |
| 2 | 데이터 · 구성도 · 플랫폼 선정 이유, 수집기 | [데이터 명세서](docs/data-spec.md), [2차시 수집 실행](docs/02-collect-run.md) |
| 3 | Kafka producer · 메시지 JSON · 토픽, 같은 데이터 다시 보내기 | [3차시 Kafka·다시 보내기](docs/03-kafka-resend.md) |
| 4 | Spark 처리 · 저장 스키마 · 포맷 | [4차시 Spark 실행](docs/04-spark-run.md) |
| 5 | Airflow DAG, 날짜별 실행, 빈 날짜 확인 | [**5차시 Airflow 실행**](docs/05-airflow-run.md) |
| 6 | 로드 테스트 · fallback/alert · 지연 측정 | 브로커 장애 시험만 미리 해 봄 |
| 7 | (선택) FastAPI 서빙 | |
| 8 | 최종 발표 | |

발표 피드백과 반영: [docs/feedback.md](docs/feedback.md) (3회차 웨이퍼 구분, 4회차 lot 번호 겹침, 5회차 장비 데이터)

## 실행

Docker Desktop만 있으면 된다. Python, Java, Spark, Airflow는 이미지 안에 있다.

```bash
docker compose --profile tools build                       # 1. 생성기·수집기 이미지 (처음 한 번, 코드를 고쳤을 때)
docker compose up -d                                       # 2. Kafka 3대, 토픽 생성, Kafka UI (http://localhost:8085)
docker compose run --rm collector --follow                 # 3. 수집기 켜기 (다른 창에서. Ctrl+C로 멈춤)
docker compose run --rm generator --speed 0 --days 1       # 4. 팹 하루치를 최대 속도로 Kafka에 보내기
docker compose run --rm spark jobs/daily_area.py           # 5. Spark: 중복 제거 → 날짜·구역 집계 → output/ (Parquet)
docker compose run --rm spark jobs/daily_area.py --date 2026-12-01   #    하루만
docker compose --profile airflow up -d --build             # 6. Airflow (http://localhost:8087): 3·5번을 날짜마다 대신 돌린다
docker compose run --rm checker                            # (검사) Kafka 토픽의 유실·중복·순서
docker compose --profile live up -d --build                # (화면) 실시간 화면 http://localhost:8086
docker compose --profile live --profile airflow down       # 전부 끄기 (데이터는 볼륨에 남는다)
```

- 생성기 옵션: `--warmup-days`(출력 전 팹 채우기, 기본 60), `--days`(출력할 팹 일수, 0=끝없이),
  `--speed`(배속, 0=최대, 60=실제 1초에 팹 1분), `--release-scale`(lot 투입량 배수), `--seed`(기본 42), `--start`(출력 시작 시각),
  `--out <폴더>`(Kafka 대신 JSONL로 쓰기)
- 같은 시드·같은 `--start`로 다시 돌리면 같은 데이터가 그대로 나온다(다시 보내기 시험에 쓴다).
- 호스트에서 Kafka에 붙을 때: `localhost:9092,localhost:9093,localhost:9094`
- 엑셀은 저장소에 없다(18 MB). 모델을 다시 만들려면 아래 링크에서 받아 `data/smt2020/`에 두고
  `python generator/build_model.py data/smt2020/SMT_2020_Model_Data_-_LVHM.xlsx model/lvhm.json`

| 저장 위치 | 내용 |
|---|---|
| `storage/raw/fab.lot-events/p<파티션>/<첫 offset>-<끝 offset>.jsonl` | 수집기가 받은 그대로 (중복 포함) |
| `storage/raw/fab.tool-status/…` | 장비 고장·복구 기록. 모양은 위와 같다 |
| `storage/rejected/` | 수집기가 거부한 메시지와 이유 |
| `output/daily_area/date=YYYY-MM-DD/` | Spark 집계 (Parquet) |
| `output/rejected/lot-events/date=…/` | Spark 규칙 검사에서 거부한 행 (JSON) |
| `output/daily_tool/date=YYYY-MM-DD/` | 장비 고장 집계 (Parquet) |
| `output/runs.csv`, `output/runs_tool.csv` | Spark 실행마다 건수 한 줄 |

`storage/`와 `output/`은 GitHub에 올리지 않는다(원본 약 400 MB). 건수와 결과는 [4차시](docs/04-spark-run.md)·[5차시](docs/05-airflow-run.md) 기록에 있다.

## 파이프라인 흐름

```mermaid
flowchart TB
    X["SMT2020 엑셀<br/>제품 route · 장비 · 고장 규칙"] ==>|"build_model.py (1회)"| M["model/lvhm.json"]
    M ==> G["생성기 fab_sim.py<br/>이산 사건 시뮬레이션"]
    G ==>|"acks=all + idempotence"| K[("Kafka 3 broker<br/>lot-events · measurements · tool-status")]
    K --> S["Spark Structured Streaming<br/>Q-time 짝 맞추기 · 시간 창 집계"]
    S --> AL["실시간 알림<br/>Q-time 초과 · 규격 이탈 · 고장"]
    K ==>|"JSON 그대로 + offset"| C["수집기 collect.py<br/>품질 검사 · 이어받기"]
    C ==> R[("로컬 파일 JSONL<br/>storage/raw · rejected")]
    K ==>|"읽기만"| V["실시간 화면 live.py<br/>localhost:8086"]
    R ==> SB["Spark 배치 daily_area.py · daily_tool.py<br/>event_id 중복 제거 · 날짜×구역 집계"]
    SB ==> PQ[("Parquet<br/>output/daily_area · daily_tool")]
    S --> P[("Parquet<br/>원본 · 이력")]
    S --> PG[("PostgreSQL<br/>최신 상태 · 집계")]
    AF["Airflow fab_daily<br/>날짜마다 수집 → Spark → 건수 확인"] ==>|"1. 실행"| C
    AF ==>|"2. --date 날짜"| SB
    PQ ==>|"3. 건수 확인"| AF
    PG --> API["FastAPI<br/>조회 API"]
    PG --> DASH["대시보드"]
    LT["로드 테스트<br/>투입량 ×N · 브로커 장애"] -.-> G

    classDef done fill:#FBEBD0,stroke:#E8A33D,color:#101A2B
    class X,M,G,K,C,R,V,SB,PQ,AF done
```

**노란 칸과 굵은 화살표가 지금 실제로 돌아가는 경로다**: 엑셀 → 모델 → 생성기 → Kafka → 수집기 → 로컬 JSONL → Spark 배치 → Parquet, 그리고 Kafka → 실시간 화면. 수집과 Spark는 Airflow가 날짜마다 순서대로 부른다.
나머지(스트리밍 처리, PostgreSQL, FastAPI)는 앞으로 만든다.

- 원본 JSONL은 받은 그대로 둔다(중복 포함). 처리 코드가 틀려도 원본에서 다시 돌릴 수 있게 하기 위해서다.
- 중복 제거와 집계는 Spark 배치가 날짜 단위로 한다. 날짜 단위라 Airflow가 날짜마다 부르고, 실패한 날만 다시 돌리기 쉽다.

| 단계 | 하는 일 | 기술 | 고른 이유 |
|---|---|---|---|
| 수집 | 규칙대로 lot을 움직여 이벤트 생성 | Python 생성기 (SMT2020) | 실제 팹 구조를 담은 공개 모델. 속도와 양을 조절할 수 있어 로드 테스트에 맞다. SECOM 같은 공개 실측 데이터는 시간 흐름이 없는 단발 표다 |
| 메시지 버스 | 이벤트를 받아 두고 나눠 준다 | Kafka 3대 (KRaft), 복제 3, `min.insync.replicas=2` | key=`lot_id`로 lot별 순서 보장. 7일 보관이라 처리 쪽이 죽어도 다시 읽는다. 브로커 1대가 죽어도 유실 0. RabbitMQ는 지난 메시지를 다시 읽기 어렵다 |
| 원본 저장 | 검사한 이벤트를 그대로 파일로 남긴다 | Python 수집기 + JSONL | 메시지 모양 그대로라 변환이 없고 바로 열어 볼 수 있다. 끝 offset을 파일 이름에 남겨 이어받는다 |
| 처리 (지금) | `event_id` 중복 제거, 날짜·공정 구역별 집계 | Spark 4.3 배치 (PySpark, Docker) | 날짜 폴더 단위로 덮어써서 몇 번 돌려도 같은 결과. 데이터가 커져도 같은 코드로 나눠 처리한다 |
| 처리 (다음) | Q-time 판정, 규격 이탈·고장 감지, 시간 창 집계 | Spark Structured Streaming | TRACK_OUT과 다음 TRACK_IN을 짝 맞추려면 상태 유지가 필요하다. 체크포인트로 이어서 재시작. 배치와 같은 코드로 쓴다 |
| 저장 | 원본·이력 / 최신 상태 | Parquet + PostgreSQL | Parquet: 열 저장·압축이라 이력 분석에 싸다. PostgreSQL: 대시보드와 API가 "지금 상태"를 바로 조회 |
| 오케스트레이션 | 날짜마다 수집 → Spark → 건수 확인, 한 날짜만 다시 실행 | Airflow 3.4 (Docker) | 순서·재시도·실행 이력을 관리. cron에는 재시도와 실패 기록이 없다 |
| 로드 테스트·모니터링 | 투입량을 늘리며 지연·유실 측정, 브로커 장애 | 생성기 `--release-scale`, Kafka 지표 | 같은 생성기로 부하를 정확히 몇 배로 올릴 수 있다 |
| 서빙 (선택) | 최신 상태·알림 조회 | FastAPI | 가볍고 문서(Swagger)가 자동으로 생긴다 |
| 실행 환경 | 전체 기동 | Docker Compose | 명령 하나로 전부 뜨고 누가 돌려도 같다. 비용이 들지 않는다 |

## Spark 처리: 중복 거르기 → 날짜·공정 구역별 집계

[`jobs/daily_area.py`](jobs/daily_area.py)

| 항목 | 내용 |
|---|---|
| 실행 명령 | `docker compose run --rm spark jobs/daily_area.py [--date YYYY-MM-DD]` (이미지 `apache/spark:4.3.0-python3`) |
| 입력 | `storage/raw/fab.lot-events/p*/*.jsonl`. 수집기가 받은 그대로라 다시 보낸 중복이 남아 있다 |
| 스키마 | 직접 지정(29개 필드, `StructType`). `event_time` timestamp, `wafers` int, `queue_min`·`process_min` double, `qtime` struct … [전체](docs/04-spark-run.md#스키마-직접-지정) |
| 중복 제거 | `event_id` 기준 `dropDuplicates` |
| 집계 | **하루 동안 공정 구역마다 끝난 처리 수·웨이퍼 수·lot 수, 평균 대기·처리 시간, 재작업 수를 센다** |
| 출력 | `output/daily_area/date=YYYY-MM-DD/` Parquet. 날짜는 `event_time`(KST) 기준 |
| 빈 날짜 | 입력이 0건이면 저장하지 않고 실패로 끝낸다(이유를 로그에 남김) |
| 다시 돌리기 | 덮어쓰기(`partitionOverwriteMode=dynamic`): 이번에 만든 날짜 폴더만 바꾼다. 같은 입력이면 같은 결과 |
| 규칙 위반 | 스키마대로 안 읽힘, `event_id`·`event_time` 없음, 모르는 종류 → `output/rejected/` (이유 포함) |

출력 스키마:

| 열 | 타입 | 뜻 |
|---|---|---|
| `area` | string | 공정 구역 (Litho, Diffusion, Wet_Etch … 13개) |
| `moves` | long | 끝난 처리(TRACK_OUT) 수 |
| `wafer_moves` | long | 그 처리의 웨이퍼 수 합 |
| `lots` | long | 처리한 서로 다른 lot 수 |
| `avg_queue_min` | double | 처리 시작(TRACK_IN)까지 기다린 시간 평균(분) |
| `avg_process_min` | double | 처리 시간 평균(분) |
| `reworks` | long | 재작업 수 |
| `date` | date | 폴더 이름 (`date=2026-12-01`) |

결과 요약 (4차시 6일치, [자세히](docs/04-spark-run.md)):

| 입력 | 거른 뒤 | 집계 행 | 같은 입력으로 다시 실행 |
|---:|---:|---:|---|
| 864,841 | 823,879 | 78 (6일 × 13구역) | 864,841 / 823,879 / 78 그대로, 값 차이 0행 |

예: 2026-12-01 확산로(Diffusion)는 처리 782건, 평균 대기 367분으로 가장 오래 기다린다(여러 lot을 모아 굽는 배치 장비).

## Airflow: 날짜마다 돌리기

[`dags/fab_daily.py`](dags/fab_daily.py), 화면 http://localhost:8087

| 항목 | 내용 |
|---|---|
| DAG | `fab_daily`. 날짜를 지정해 수동으로 실행한다(스케줄 없음) |
| task 순서 | `collect`(Kafka에 새로 쌓인 것을 파일로) → `spark`(그 날짜만 중복 제거·집계) → `check`(건수 확인) |
| 장비 기록 | 같은 순서로 따로 간다: `collect_tool` → `spark_tool` → `check_tool`. 한쪽이 실패해도 다른 쪽은 끝까지 간다 |
| 날짜 | Airflow의 **logical date**를 KST 날짜로 바꿔 `spark`·`spark_tool` task의 `--date`로 넘긴다. 코드에 날짜를 적지 않는다 |
| 시간대 | **KST**. `event_time`과 출력 폴더 `date=`도 KST다. UTC 날짜인 `{{ ds }}`는 쓰지 않는다 |
| 빈 날짜 | 입력이 0건이면 `spark`(장비는 `spark_tool`)가 **실패**하고 이유가 로그에 남는다 |
| 건수 확인 | 거른 뒤가 입력보다 많거나 집계가 비면 `check`가 실패한다 |
| 재시도 | `collect`·`collect_tool`만 2번(30초부터 간격을 늘려 가며). `spark`는 다시 돌려도 같은 결과라 하지 않는다 |
| 다시 실행 | 화면에서 그 날짜의 실행을 Clear. 그 날짜 폴더만 새로 써진다 |

결과 요약 (2026-12-26, [자세히](docs/05-airflow-run.md)):

| 논리적 날짜 | Airflow 결과 | 입력 | 거른 뒤 | 집계 행 |
|---|---|---:|---:|---:|
| 2026-12-01 | 성공 | 81,924 | 40,962 | 13 |
| 2026-12-01 (Clear 후) | 성공 | 81,924 | 40,962 | 13 |
| 2026-12-02 | 성공 | 41,602 | 41,602 | 13 |
| 2026-12-26 (데이터 없음) | 실패 | 0 | – | – |

### 장비 고장 집계

[`jobs/daily_tool.py`](jobs/daily_tool.py). 구역마다 `downs`(고장 횟수), `tools_down`(멈춘 적 있는 장비 수), `down_min`(그날 0시~24시 안에서 멈춘 시간 합, 분)을 센다.

확산로(Diffusion)는 12/2에 멈춘 시간이 12/1의 네 배 가까이 되었지만 평균 대기는 367분으로 그대로다. 이틀만 보면 긴 대기는 고장으로 설명되지 않는다. [자세히](docs/feedback.md#5회차-장비-데이터도-넣어-보기-2026-12-26-반영)

## 데이터

### 출처

| 무엇 | 링크 |
|---|---|
| SMT2020 (Semiconductor Manufacturing Testbed 2020) 원 배포처 | https://p2schedgen.fernuni-hagen.de/index.php/downloads/simulation |
| 같은 엑셀 파일의 GitHub 사본 (실제로 받은 곳) | https://github.com/kwoo-lee/SMAT2022 (`General Data/dataset 2/SMT_2020_Model_Data_-_LVHM.xlsx`) |
| 논문 | Kopp, Hassoun, Kalir, Mönch, "SMT2020 — A Semiconductor Manufacturing Testbed", *IEEE Transactions on Semiconductor Manufacturing*, 2020 |

SMT2020은 **기록이 아니라 규칙**이다. 제품 10종의 공정 순서(제품별 242~583단계), 장비 1,313대, 처리 시간 분포,
대기 시간 한도(Q-time), 재작업 확률, 고장 간격이 들어 있다. 실제 lot 이력이나 측정값은 없다.

그래서 **생성기(`generator/fab_sim.py`)가 이 규칙대로 lot을 움직이며 이벤트를 만든다.**
측정값·규격·장비 드리프트는 원본에 없어 생성기가 만든 가상 값이다.
자세한 내용: [data/smt2020/README.md](data/smt2020/README.md)

### 배치인가 실시간인가

**실시간(스트리밍).** 생성기가 이벤트를 만들 때마다 Kafka로 바로 보낸다.
`--speed 60`이면 실제 1초에 팹 1분이 흐르고, `--release-scale`로 lot 투입량을 몇 배로 늘릴 수 있다(로드 테스트용).
SMT2020 엑셀은 처음에 한 번만 JSON으로 바꾼다(`generator/build_model.py`).

### 샘플

토픽마다 하루치(2026-12-08, 시드 42)에서 일부를 뽑아 [`sample/`](sample/)에 두었다.
하루치 전체는 약 5만 건, 20 MB라 올리지 않았다(생성기로 다시 만들 수 있다).

| 파일 | 줄 수 | 내용 |
|---|---|---|
| [`fab.lot-events.sample.jsonl`](sample/fab.lot-events.sample.jsonl) | 24 | 처음 10건 + lot `L20261120T025432`의 마지막 6시간(출하까지) |
| [`fab.measurements.sample.jsonl`](sample/fab.measurements.sample.jsonl) | 6 | 처음 측정 1회(웨이퍼 3장) + `L20261120T025432`의 규격 이탈 1회(웨이퍼 3장) |
| [`fab.tool-status.sample.jsonl`](sample/fab.tool-status.sample.jsonl) | 6 | 장비 고장·복구 |

공정 끝(TRACK_OUT) — 다음 단계까지 Q-time 한도가 걸린 경우:

```json
{"event_type": "TRACK_OUT", "event_time": "2026-12-08T05:57:53.847+09:00", "lot_id": "L20261202T175645",
 "product": "Product_2", "lot_type": "Regular", "priority": 10, "wafers": 25,
 "step": 87, "step_name": "108_Wet_Etch", "area": "Wet_Etch", "toolgroup": "WE_FE_108",
 "tool": "WE_FE_108-09", "process_min": 11.85, "batch_id": null,
 "qtime": {"to_step": 88, "to_step_name": "109_Diffusion", "limit_min": 600.0},
 "event_id": "L20261202T175645-TRACK_OUT-87-20261208T055753847", "seq": "20261208T000000-l0000012779"}
```

측정 — **웨이퍼 한 장 = 기록 한 건.** lot마다 1·13·25번 슬롯 3장을 골라 장마다 5지점을 잰다.
아래는 13번 웨이퍼의 정렬 오차가 규격(±6 nm)을 벗어난 경우다(같은 lot의 1번은 규격 안, 25번은 밖):

```json
{"event_time": "2026-12-08T14:05:34.485+09:00", "lot_id": "L20261120T025432", "product": "Product_6",
 "wafer_id": "L20261120T025432-W13", "slot": 13,
 "step": 286, "step_name": "652_Litho_Met", "area": "Litho_Met", "tool": "Litho_REG_BE_63-03",
 "item": "overlay_nm", "unit": "nm", "value": -6.469, "site_values": [-5.25, -7.136, -6.859, -5.343, -7.756],
 "target": 0.0, "lsl": -6.0, "usl": 6.0, "process_step": 284, "process_step_name": "650_Litho",
 "process_tool": "Litho_BE_110-23", "oos": true,
 "event_id": "L20261120T025432-W13-286-20261208T140534485", "seq": "20261208T000000-m0000030056"}
```

장비 상태:

```json
{"event_time": "2026-12-08T00:03:19.296+09:00", "tool": "DE_BE_65-07", "toolgroup": "DE_BE_65",
 "area": "Dry_Etch", "status": "DOWN", "reason": "BREAKDOWN",
 "event_id": "DE_BE_65-07-DOWN-20261208T000319296", "seq": "20261208T000000-t0000000116"}
```

## Kafka 설계

### producer 코드 흐름

[`generator/fab_sim.py`](generator/fab_sim.py)

```mermaid
flowchart TB
    A["main()<br/>model/lvhm.json 읽기, 실행 이름(run_id) 정하기"] --> B["Fab.run()<br/>가장 이른 사건을 하나 꺼내 시계를 그 시각으로"]
    B --> C["on_release · start · on_done · go_down · on_repair<br/>투입 · 공정 시작 · 공정 끝 · 고장 · 복구"]
    C --> D["emit()<br/>event_id 붙이기"]
    D --> E["KafkaSink.send()<br/>JSON으로 바꿔 key와 함께 produce()"]
    E --> F[("Kafka")]
    E -.->|"버퍼가 차면 poll() 후 다시"| E
    F -.->|"_cb(): 전송 결과, 실패하면 셈"| E
    C --> B
    B -->|"정한 기간이 끝나면"| G["close(): flush(30)<br/>남은 메시지를 보내고, 못 보낸 것도 실패로 셈"]
```

| 설정 | 값 | 이유 |
|---|---|---|
| `acks` | `all` | 동기 복제본이 모두 받아야 성공으로 친다. 토픽의 `min.insync.replicas=2`와 함께 브로커 1대 장애를 견딘다 |
| `enable.idempotence` | `true` | 재전송으로 생기는 중복과 순서 뒤바뀜을 막는다 |
| `linger.ms` | 20 | 20 ms 동안 모아 한 번에 보낸다. 지연을 조금 주고 처리량을 얻는다 |
| `compression.type` | `lz4` | 필드 이름이 반복되는 JSON이라 잘 줄고 CPU를 적게 쓴다 |

### 토픽 구성

| 토픽 | 파티션 | key | 내용 | 하루 건수(기본 투입량) |
|---|---|---|---|---|
| `fab.lot-events` | 6 | `lot_id` | RELEASE, TRACK_IN(대기 시간), TRACK_OUT(처리 시간, Q-time 한도), REWORK, SHIP(cycle time) | 40,962 |
| `fab.measurements` | 3 | `lot_id` | 웨이퍼 한 장의 측정값(CD, overlay, 두께, 결함 수), 규격, 직전 공정 장비 | 9,048 |
| `fab.tool-status` | 3 | `tool` | 고장(DOWN) / 복구(UP) | 274 |

모두 복제 3, `min.insync.replicas=2`, 보관 7일. 자동 생성은 꺼 두고 `kafka-init`이 만든다.

- **토픽을 셋으로 나눈 이유**: 양, 필드, 쓰는 곳이 다르다. 고장 알림은 하루 274건만 읽으면 되고 4만 건을 거를 필요가 없다.
- **key가 `lot_id`인 이유**: Kafka는 파티션 안에서만 순서를 보장한다. Q-time은 같은 lot의 TRACK_OUT과 뒤의 TRACK_IN을 짝 맞추므로 lot별 순서가 필요하다. 제품이나 장비를 key로 쓰면 lot 하나가 여러 파티션에 흩어지거나 양이 한쪽에 몰린다.
- **파티션이 6과 3인 이유**: 지금 양에는 1개로도 충분하다. 로드 테스트에서 Spark 작업을 늘릴 여유를 둔 것이다. 나중에 늘리면 key가 가는 파티션이 바뀌어 순서가 깨지므로 처음부터 넉넉히 잡았다. 브로커 3대에 고르게 나뉘도록 3의 배수로 했다.

### 메시지 공통 규칙

JSON 한 건이 이벤트 하나다. 예시는 위 [샘플](#샘플)에 있다.

| 필드 | 뜻 |
|---|---|
| `lot_id` | **lot이 투입된 팹 시각(초까지).** 예: `L20261120T025432`. 같은 초에 두 번째 lot이면 `-2`. 생성기를 여러 개 돌려도 겹치지 않고, 다시 만들면 같은 번호가 나온다([4회차 피드백](docs/feedback.md#4회차-lot-번호가-겹친다)) |
| `event_id` | **데이터 안의 값으로 만든 고유 번호.** lot 이동 = lot+종류+단계+시각(`L20261202T175645-TRACK_OUT-87-20261208T055753847`), 측정 = 웨이퍼+단계+시각, 장비 = 장비+상태+시각. 같은 시드·같은 시작 시각이면 같은 값이 나와 중복 제거 기준이 된다 |
| `seq` | `실행 이름-토픽 글자+번호`. 번호는 세 토픽을 통틀어 1씩 커진다. 빈 번호로 유실을, 거꾸로 된 번호로 순서 어긋남을 찾는다. 12/15 전에는 이것이 `event_id`였다 |
| `event_time` | 팹에서 일이 일어난 시각(KST). Kafka에 들어온 시각이 아니다. `--speed 0`이면 실제 시각보다 앞서갈 수 있다 |
| `qtime` (TRACK_OUT) | 몇 번 단계를 몇 분 안에 시작해야 하는지. 처리 쪽이 기준 표 없이 판정한다 |
| `process_tool` (측정) | 직전 공정 장비. 어느 장비를 거친 lot의 값이 밀리는지 집계한다 |
| `wafer_id`, `slot` (측정) | 잰 웨이퍼. `L20261120T025432-W13` = lot `L20261120T025432`의 13번 슬롯. 같은 lot의 같은 측정은 `event_time`과 `step`이 같다 |

### 검사 consumer

[`consumer/check_consumer.py`](consumer/check_consumer.py)는 세 토픽을 읽어 형식, 유실, 중복, lot별 순서를 확인한다.
자동 커밋을 끄고, 묶음을 처리한 뒤 직접 커밋한다(at-least-once). 시험 결과는 [3차시 기록](docs/03-kafka-resend.md#검사-consumer-2026-12-12).

## 실시간 화면

생성기, 수집기, 화면을 한 번에 켜고 브라우저에서 팹이 돌아가는 모습을 본다.

```bash
docker compose --profile live up -d --build      # 켜기 → http://localhost:8086
docker stop fab-collector                        # 수집기만 끄면 "저장을 기다리는 기록 수"가 올라간다
docker start fab-collector                       # 다시 켜면 밀린 것을 이어서 받아 내려간다
docker start fab-generator                       # 끝난 뒤 새로 돌리기
docker compose --profile live stop generator-live collector-live viewer    # 이 셋만 끄기
```

![실시간 화면 위쪽: 단계별 건수와 장비 지도](docs/live-1.jpg)

아래쪽. 가운데 그래프가 솟은 곳이 수집기를 강제로 끈 구간이다(40초 동안 5,748건이 밀렸고, 다시 켜자 바로 따라잡았다).

![실시간 화면 아래쪽: 대기 시간, 저장 대기, 사건 목록](docs/live-2.jpg)

- 실제 1초에 팹 5분이 흐르고, 팹 이틀치(약 10분)를 만든 뒤 저절로 멈춘다. 환경 변수 `FAB_SPEED`, `FAB_DAYS`로 바꾼다.
- 보이는 것: 단계별 건수(생성기 → Kafka → 수집기 → 파일), 살아 있는 브로커 수, 장비 913대의 상태, Q-time이 급한 lot,
  구역별 대기 시간, 고장·재작업·규격 이탈.
- 화면([`viewer/live.py`](viewer/live.py))은 Kafka를 읽기만 하고 아무것도 저장하지 않는다. Q-time은 화면용 간이 계산이고, 정식 집계와 저장은 Spark가 맡는다.

## 예상되는 장애와 대응

| 상황 | 대응 | 확인 |
|---|---|---|
| Kafka 브로커 1대가 멈춤 | 복제 3 + 최소 동기 복제 2라 남은 2대로 계속 쓴다 | 시험함 (위 표) |
| 수집기가 죽음 | 다시 켜면 파일 이름의 offset부터 이어서 받는다 | 시험함 |
| 잘못된 메시지가 섞임 | `storage/rejected/`로 떼어 두고 수집은 계속한다 | 시험함 |
| 수집기가 7일 넘게 멈춤 | Kafka에서 지워진 구간은 받을 수 없다. 놓친 건수를 로그에 남기고 남은 것부터 받는다 | 시험하지 않음 |
| Spark 작업을 같은 날짜로 다시 돌림 | 그 날짜 폴더만 덮어쓴다. 건수가 두 배가 되지 않는다 | 시험함 ([4차시](docs/04-spark-run.md#다시-돌려도-같은-결과)) |
| 데이터가 없는 날짜를 돌림 | Spark 작업이 실패로 끝나고 이유가 로그에 남는다 | 시험함 ([5차시](docs/05-airflow-run.md#데이터가-없는-날짜)) |
| 브로커 2대가 멈춤 | 쓰기가 멈춘다. 생성기가 로컬에 쌓아 뒀다 다시 보내는 방법을 6회차에 검토한다 | 시험하지 않음 |

## 생성기 규칙 요약

- lot 투입: `Lotrelease` 시트 간격대로 (제품마다 약 4.3시간에 1 lot, 25장). Hot/SuperHot은 우선 처리.
- 장비 배정: 장비 그룹마다 대기열, 우선순위 → 먼저 온 순. 확산로(배치)는 같은 제품·같은 단계를 최소 장 수만큼 모아서(또는 2시간 기다리면) 처리.
- 처리 시간: 시트의 uniform(평균 ± offset). Wafer 단위는 첫 장 + (25-1) × 투입 간격.
- 측정 단계: 시트의 샘플링 확률만큼만 거친다. lot에서 웨이퍼 3장(1·13·25번 슬롯)을 골라 장마다 5지점을 재고, 한 장씩 기록한다.
  한 장이라도 규격을 벗어나거나 재작업 확률에 걸리면 지정 단계로 되돌아간다(지정 단계가 있는 측정만).
- 측정값: lot 평균(장비 드리프트 + lot 간 차이) → 웨이퍼 평균(웨이퍼 간 차이) → 지점 값(웨이퍼 안 차이) 순으로 흩어진다. 측정 전용 난수를 따로 써서, 측정 방식을 바꿔도 lot 흐름은 바뀌지 않는다.
- 고장: 구역별 평균 고장 간격(1주)·평균 수리 시간대로 장비마다 무작위로. 수리 뒤 30%는 조건이 틀어져 그 장비를 거친 lot의 측정값이 밀린다.
- **가상 값**: 측정값, 규격, 장비 드리프트는 SMT2020에 없어 이 프로그램이 만든다.
- v1에서 뺀 것: 정기 정비(PM), 셋업, 장비 전용, 로딩 시간.

## 기본 투입량에서 나온 숫자 (시드 42, 팹 60일 준비 후 하루)

2026-12-15 측정을 웨이퍼 단위로 바꾼 뒤 다시 센 값이다. 난수를 쓰는 순서가 바뀌어 lot 흐름 숫자도 조금 달라졌다
(이전: lot 이동 40,430 · 측정 2,995 · 장비 상태 221건. [2차시 실행 로그](docs/02-collect-run.md)와 검사 결과는 이전 숫자로 돌린 것이다. 12/20 lot 번호 변경은 번호만 바꿔 숫자에 영향이 없다).

- 하루 이벤트 50,284건: lot 이동 40,962 · 측정 9,048(3,016회 × 웨이퍼 3장) · 장비 상태 274.
- 투입 56 lot, 출하 53 lot, 재공 약 1,360 lot. cycle time 14 ~ 35일.
- 가장 오래 기다리는 곳: 확산로(배치) 장비 그룹별 평균 3 ~ 13시간.
- Q-time 지킴 1,305건, 넘김 57건(약 4%).
- 측정 규격 이탈: 웨이퍼 100장(1.1%). lot 기준으로는 측정 3,016회 중 56회(1.9%)이고, 그중 41회는 3장 중 일부만 벗어났다.
- 장비 고장 134건.
