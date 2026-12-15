# 가상 반도체 팹 실시간 생산 모니터링 파이프라인

메타코드 데이터엔지니어링 8기 프로젝트 "안정적인 파이프라인 구축 및 로드 테스트" (4주, 8회).

## 프로젝트 목표

> 공개 반도체 팹 모델(SMT2020)로 lot 이동·측정·장비 고장 이벤트를 실시간으로 만들어
> **Kafka → Spark → 저장 → Airflow**로 흘리고, Q-time 초과·규격 이탈·장비 고장을 바로 잡아내는
> 파이프라인을 만든 뒤, 투입량을 키워 가며 **어디까지 견디는지 로드 테스트**한다.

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
| [`fab.lot-events.sample.jsonl`](sample/fab.lot-events.sample.jsonl) | 24 | 처음 10건 + lot `L0002411`의 마지막 6시간(출하까지) |
| [`fab.measurements.sample.jsonl`](sample/fab.measurements.sample.jsonl) | 6 | 처음 측정 1회(웨이퍼 3장) + `L0002411`의 규격 이탈 1회(웨이퍼 3장) |
| [`fab.tool-status.sample.jsonl`](sample/fab.tool-status.sample.jsonl) | 6 | 장비 고장·복구 |

공정 끝(TRACK_OUT) — 다음 단계까지 Q-time 한도가 걸린 경우:

```json
{"event_type": "TRACK_OUT", "event_time": "2026-12-08T05:57:53.847+09:00", "lot_id": "L0003133",
 "product": "Product_2", "lot_type": "Regular", "priority": 10, "wafers": 25,
 "step": 87, "step_name": "108_Wet_Etch", "area": "Wet_Etch", "toolgroup": "WE_FE_108",
 "tool": "WE_FE_108-09", "process_min": 11.85, "batch_id": null,
 "qtime": {"to_step": 88, "to_step_name": "109_Diffusion", "limit_min": 600.0},
 "event_id": "L0003133-TRACK_OUT-87-20261208T055753847", "seq": "20261208T000000-l0000012779"}
```

측정 — **웨이퍼 한 장 = 기록 한 건.** lot마다 1·13·25번 슬롯 3장을 골라 장마다 5지점을 잰다.
아래는 13번 웨이퍼의 정렬 오차가 규격(±6 nm)을 벗어난 경우다(같은 lot의 1번은 규격 안, 25번은 밖):

```json
{"event_time": "2026-12-08T14:05:34.485+09:00", "lot_id": "L0002411", "product": "Product_6",
 "wafer_id": "L0002411-W13", "slot": 13,
 "step": 286, "step_name": "652_Litho_Met", "area": "Litho_Met", "tool": "Litho_REG_BE_63-03",
 "item": "overlay_nm", "unit": "nm", "value": -6.469, "site_values": [-5.25, -7.136, -6.859, -5.343, -7.756],
 "target": 0.0, "lsl": -6.0, "usl": 6.0, "process_step": 284, "process_step_name": "650_Litho",
 "process_tool": "Litho_BE_110-23", "oos": true,
 "event_id": "L0002411-W13-286-20261208T140534485", "seq": "20261208T000000-m0000030056"}
```

장비 상태:

```json
{"event_time": "2026-12-08T00:03:19.296+09:00", "tool": "DE_BE_65-07", "toolgroup": "DE_BE_65",
 "area": "Dry_Etch", "status": "DOWN", "reason": "BREAKDOWN",
 "event_id": "DE_BE_65-07-DOWN-20261208T000319296", "seq": "20261208T000000-t0000000116"}
```

## 데이터 수집 실행 (2차시 과제)

lot 이벤트(`fab.lot-events`) 한 종류를 생성기가 만들어 Kafka로 보내고, 수집기가 읽어 로컬 파일로 저장한다.
필드와 품질 규칙은 **[데이터 명세서](docs/data-spec.md)**에 있다.

| 항목 | 내용 |
|---|---|
| 실행 환경 | Docker Desktop(Compose v2). 시험한 곳: Windows 11. Python 3.11과 라이브러리는 이미지 안에 있어 따로 설치하지 않는다 |
| 코드 | 생성 [`generator/fab_sim.py`](generator/fab_sim.py), 수집 [`consumer/collect.py`](consumer/collect.py) |
| 저장 위치 | `storage/raw/fab.lot-events/p<파티션>/<첫 offset>-<끝 offset>.jsonl` |
| 거절한 것 | `storage/rejected/` 아래 같은 구조. 이유와 원문 |
| 로그 | `storage/logs/collect.log` |
| 저장된 샘플 | [`sample/collected.lot-events.sample.jsonl`](sample/collected.lot-events.sample.jsonl) (6건, 이벤트 종류별) |

```bash
docker compose --profile tools build                       # 1. 이미지 만들기 (처음 한 번, 코드를 고쳤을 때)
docker compose up -d                                       # 2. Kafka 켜기
docker compose logs -f kafka-init                          #    토픽 3개가 만들어지면 저절로 끝난다
docker compose run --rm generator --speed 0 --days 1       # 3. 팹 하루치를 만들어 Kafka로
docker compose run --rm collector                          # 4. 지금 끝까지 받아 저장하고 멈춤
docker compose run --rm collector --follow                 #    또는 계속 받기 (1분마다 저장, Ctrl+C로 멈춤)
```

### 실행 로그 (2026-12-12)

```
11:34:26 시작 토픽=fab.lot-events 처음 받을 메시지=80860
11:34:29 끝 결과=완료 저장=80860 실패=0 소요=3.0초          ← 하루치를 두 번 보내 둔 것
11:34:32 시작 토픽=fab.lot-events 이어서 받을 메시지=0       ← --follow 로 켜고 생성기 시작
11:34:42 받는 중 저장=3000 실패=0
11:34:48 받는 중 저장=10000 실패=0
                                                         ← 11:34:51 수집기를 강제 종료
11:35:11 시작 토픽=fab.lot-events 이어서 받을 메시지=30430
11:35:14 끝 결과=완료 저장=30430 실패=0 소요=2.3초          ← 10,000 + 30,430 = 하루치 40,430
```

(날짜와 일부 줄을 빼고, 오른쪽에 설명을 붙였다.)

### 멈췄다 다시 켜면 이어서 받는다

- 어디까지 받았는지를 **저장된 파일 이름**(끝 offset)에서 읽는다. 저장과 위치 기록이 한 번에 끝나므로 둘이 어긋나지 않는다.
- 파일은 임시 이름으로 다 쓴 뒤 이름을 바꾼다. 쓰다가 죽으면 그 묶음만 다시 받는다.
- 위처럼 강제 종료한 뒤 저장된 121,290건을 확인했다: 빠진 offset 0, 겹친 offset 0, 중복 `event_id` 0.
- 품질 규칙 시험: 시험용 토픽에 정상 18건과 잘못된 15건을 넣었다 → 저장 18, 거절 15.

## 3차시 과제: Kafka를 거쳐 저장하고, 같은 데이터 다시 보내기

### 1) 수집 → Kafka → 저장

| 항목 | 내용 |
|---|---|
| Producer | 생성기 [`generator/fab_sim.py`](generator/fab_sim.py). 이벤트가 생길 때마다 Kafka로 보낸다 (`acks=all`, idempotence) |
| 토픽 | `fab.lot-events`(6 파티션) · `fab.measurements`(3) · `fab.tool-status`(3) |
| key | lot 이동·측정은 `lot_id`, 장비는 `tool`. 같은 lot의 기록이 한 파티션에 모여 순서가 지켜진다. Q-time은 같은 lot의 "공정 끝 → 다음 공정 시작" 순서로 계산하기 때문이다 |
| Consumer | 수집기 [`consumer/collect.py`](consumer/collect.py). `fab.lot-events`를 읽어 검사한 뒤 `storage/raw/`에 JSONL로 저장한다 |
| 세기 | [`consumer/count_raw.py`](consumer/count_raw.py). 저장 건수와 고유 건수(`event_id` 기준)를 센다 |

```bash
docker compose --profile tools build                                     # 이미지 (코드를 고쳤을 때도)
docker compose up -d                                                     # Kafka 3대 + 토픽
docker compose run --rm collector --follow                               # 수집기 켜기 (다른 창에서)
docker compose run --rm generator --start 2026-12-01T00:00:00+09:00 --days 1 --speed 0   # 하루치 보내기
python consumer/count_raw.py --run 20261201T000000                       # 저장 건수 · 고유 건수
```

**`event_id`를 바꿨다.** 전에는 `20261208T000000-l0000000001`(생성기를 시작한 시각 + 일련번호)였다.
데이터에 있는 값이 아니고, 시작 시각만 같으면 시드가 달라도 겹친다. 지금은 **데이터 안의 값**으로 만든다.

| 토픽 | `event_id` | 예 |
|---|---|---|
| lot 이동 | lot + 종류 + 단계 + 시각(ms) | `L0003133-TRACK_OUT-87-20261201T055753847` |
| 측정 | 웨이퍼 + 단계 + 시각 | `L0002411-W13-286-20261208T140534485` |
| 장비 | 장비 + 상태 + 시각 | `DE_BE_65-07-DOWN-20261208T000319296` |

- 합성 데이터라 **시드(`--seed`, 기본 42)와 시작 시각(`--start`)을 고정하면 같은 데이터가 그대로 다시 나온다.** 두 번 만든 파일이 바이트 단위로 같은 것을 확인했다.
- 하루치 50,284건, 5일치 25만 건, 투입량 3배 하루치에서 `event_id`가 겹친 것은 0건이었다.
- 예전 번호는 `seq` 필드로 남겨 유실·순서 검사에만 쓴다.

| 실제로 돌려 본 것 | 앞으로 할 일 |
|---|---|
| 생성기 → Kafka 3대 → 수집기 → `storage/raw/` (lot 이동) | 측정·장비 토픽도 저장 (4회차 Spark가 Kafka에서 바로 읽을 예정) |
| 수집기 강제 종료 뒤 이어받기, 잘못된 메시지 떼어 두기 (2차시) | 저장할 때 중복 거르기 → Spark에서 (아래 3) |
| 같은 하루치 두 번 보내기 (아래 2) | Parquet 저장, Airflow로 매일 돌리기 (4 · 5회차) |

### 2) 같은 데이터 다시 보내기 (2026-12-15)

같은 시드·같은 시작 시각(`--start 2026-12-01T00:00:00+09:00`)으로 하루치를 두 번 보냈다. 수집기는 켜 둔 채로 두었다.

| | 보낸 건수 | 저장된 건수 | 고유 건수 (`event_id`) |
|---|---:|---:|---:|
| 첫 번째 보내기 뒤 | 40,962 | 40,962 | 40,962 |
| **두 번째 보내기 뒤 (합계)** | **81,924** | **81,924** | **40,962** |

- 보낸 건수는 생성기가 출력한 `fab.lot-events` 전송 건수다(두 번 모두 전송 실패 0). 저장 건수와 고유 건수는 `count_raw.py`로 셌다.
- 예: `L0003133-TRACK_OUT-87-20261201T055753847`이 파티션 0의 offset 152,691과 159,867에 한 번씩, 두 번 저장되었다.
- Kafka 쪽 검사기(`checker --run 20261201T000000`)도 같은 실행의 50,284건(토픽 3개) 전부를 중복으로 잡았다. 유실 0, 순서 어긋남 0.
- 저장 건수와 Kafka 위치(파티션·offset) 수가 같다. 수집기가 같은 메시지를 두 번 저장한 것이 아니라, **Kafka에 같은 내용이 두 번 들어갔다.** producer의 idempotence는 한 번 실행하는 동안의 재전송만 막고, 새로 실행해서 다시 보낸 것은 막지 못한다.

### 3) 중복을 어디서 거를까

**Spark(4회차)에서 `event_id`로 거른다.** `storage/raw/`는 받은 그대로 두고(감사·재처리용), Spark가 raw를 읽어
`event_id`가 같으면 Kafka offset이 가장 작은 것 하나만 남겨 Parquet으로 쓴다. 수집기는 지금처럼 빠르고 단순하게 받기만 한다.
수집기에서 거르려면 지금까지 본 `event_id`를 계속 들고 있어야 해서, 껐다 켤 때마다 다시 읽어야 하는 부담이 있다.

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
- 화면([`viewer/live.py`](viewer/live.py))은 Kafka를 읽기만 하고 아무것도 저장하지 않는다. Q-time은 화면용 간이 계산이고, 정식 판정과 저장은 4회차에 Spark가 맡는다.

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
    S --> P[("Parquet<br/>원본 · 이력")]
    S --> PG[("PostgreSQL<br/>최신 상태 · 집계")]
    P --> AF["Airflow<br/>일일 리포트 · 재처리"]
    PG --> API["FastAPI<br/>조회 API"]
    PG --> DASH["대시보드"]
    LT["로드 테스트<br/>투입량 ×N · 브로커 장애"] -.-> G

    classDef done fill:#FBEBD0,stroke:#E8A33D,color:#101A2B
    class X,M,G,K,C,R,V done
```

**노란 칸과 굵은 화살표가 이번에 실제로 실행한 경로다** (엑셀 → 모델 → 생성기 → Kafka → 수집기 → 로컬 파일, Kafka → 실시간 화면).
엑셀 → 모델 변환은 12/7에 한 번 해 둔 것을 그대로 썼다. 나머지는 앞으로 만든다.

바뀐 것 (2026-12-12): 수집기와 로컬 JSONL 저장을 더했다. 처리 코드가 틀려도 다시 돌릴 수 있게, 가공하지 않은 원본을 먼저 남기기 위해서다.
JSONL을 고른 이유는 메시지를 그대로 담고 눈으로 확인하기 쉬워서다. 다른 기술 선택은 그대로다.
이력은 4회차에 Spark가 Parquet으로 저장하므로, 그때 JSONL을 계속 둘지 다시 정한다.

| 단계 | 하는 일 | 기술 | 고른 이유 |
|---|---|---|---|
| 수집 | 규칙대로 lot을 움직여 이벤트 생성 | Python 생성기 (SMT2020) | 실제 팹 구조를 담은 공개 모델. 속도와 양을 조절할 수 있어 로드 테스트에 맞다. SECOM 같은 공개 실측 데이터는 시간 흐름이 없는 단발 표다 |
| 메시지 버스 | 이벤트를 받아 두고 나눠 준다 | Kafka 3대 (KRaft), 복제 3, `min.insync.replicas=2` | key=`lot_id`로 lot별 순서 보장. 7일 보관이라 처리 쪽이 죽어도 다시 읽는다. 브로커 1대가 죽어도 유실 0. RabbitMQ는 지난 메시지를 다시 읽기 어렵다 |
| 원본 저장 | 검사한 이벤트를 그대로 파일로 남긴다 | Python 수집기 + JSONL | 메시지 모양 그대로라 변환이 없고 바로 열어 볼 수 있다. 끝 offset을 파일 이름에 남겨 이어받는다 |
| 처리 | Q-time 판정, 규격 이탈·고장 감지, 시간 창 집계 | Spark Structured Streaming | TRACK_OUT과 다음 TRACK_IN을 짝 맞추려면 상태 유지가 필요하다. 체크포인트로 이어서 재시작. 배치와 같은 코드로 쓴다 |
| 저장 | 원본·이력 / 최신 상태 | Parquet + PostgreSQL | Parquet: 열 저장·압축이라 이력 분석에 싸다. PostgreSQL: 대시보드와 API가 "지금 상태"를 바로 조회 |
| 오케스트레이션 | 일일 리포트, 실패 구간 재처리 | Airflow (로컬) | 의존성·재시도·backoff·실행 이력을 관리. cron에는 재시도와 실패 기록이 없다 |
| 로드 테스트·모니터링 | 투입량을 늘리며 지연·유실 측정, 브로커 장애 | 생성기 `--release-scale`, Kafka 지표 | 같은 생성기로 부하를 정확히 몇 배로 올릴 수 있다 |
| 서빙 (선택) | 최신 상태·알림 조회 | FastAPI | 가볍고 문서(Swagger)가 자동으로 생긴다 |
| 실행 환경 | 전체 기동 | Docker Compose | 명령 하나로 전부 뜨고 누가 돌려도 같다. 비용이 들지 않는다 |

## 회차 계획

| 회차 | 내용 | 상태 |
|---|---|---|
| 1 | 주제·데이터 선정 | 완료 |
| 2 | 데이터 · 구성도 · 플랫폼 선정 이유 | 완료 |
| 3 | Kafka producer · 메시지 JSON · 토픽 | 완료 ([Kafka 수집 설계](#kafka-수집-설계-3회차)) |
| 4 | Spark 처리 · 저장 스키마 · 포맷 | |
| 5 | Airflow DAG · retry/backoff · 스케줄 | |
| 6 | 로드 테스트 · fallback/alert · 지연 측정 | 브로커 장애 시험만 미리 해 봄 |
| 7 | (선택) FastAPI 서빙 | |
| 8 | 최종 발표 | |

미리 해 본 장애 시험: 생성기가 보내는 도중 브로커 1대를 약 17초 멈췄다 → 전송 실패 0, 유실·중복 0, 복구 후 복제 부족 0.

## 지금 된 것 (2026-12-15)

| 부분 | 상태 |
|---|---|
| 데이터: SMT2020 엑셀 → `model/lvhm.json` | 완료 |
| 생성기 `generator/fab_sim.py` | 완료. 이산 사건 시뮬레이션, 팹 61일을 약 10초에 계산. 측정은 웨이퍼 단위(12/15) |
| Kafka 3 broker + 토픽 3개 + Kafka UI (로컬 Docker) | 완료. 하루치 43,646건 전송, 유실 0 |
| 수집기 `consumer/collect.py` → 로컬 JSONL | 완료. 품질 검사, 이어받기 |
| 검사 consumer `consumer/check_consumer.py` | 완료. 유실·중복·순서 확인 |
| 같은 데이터 다시 보내기 (3차시) | 완료. 보낸 81,924 = 저장 81,924, 고유 40,962. 중복은 Spark에서 거를 예정 |
| 실시간 화면 `viewer/live.py` | 완료. 수집기 강제 종료와 브로커 1대 중단이 화면에 보이는 것을 확인 |
| Spark / Airflow / 로드 테스트 / FastAPI | 다음 |

## 실행

Docker Desktop이 필요하다.

```bash
docker compose --profile tools build                       # 생성기·검사기 이미지 (코드를 고쳤을 때도)
docker compose up -d                                       # Kafka 3대, 토픽 생성, Kafka UI
docker compose run --rm generator --speed 60 --days 0      # 실제 1초 = 팹 1분, Ctrl+C로 멈춤
docker compose run --rm generator --speed 0 --days 1       # 팹 하루치를 최대 속도로
docker compose run --rm checker                            # 유실·중복·순서 검사
docker compose --profile live down                         # 전부 끄기 (데이터는 볼륨에 남는다)
```

- 수집기 실행은 [데이터 수집 실행](#데이터-수집-실행-2차시-과제)에, 화면은 [실시간 화면](#실시간-화면)에 있다.
- Kafka UI: http://localhost:8085
- 호스트에서 Kafka에 붙을 때: `localhost:9092,localhost:9093,localhost:9094`
- 생성기 옵션: `--warmup-days`(출력 전 팹 채우기, 기본 60), `--days`(출력할 팹 일수, 0=끝없이),
  `--speed`(배속, 0=최대), `--release-scale`(lot 투입량 배수), `--seed`, `--out <폴더>`(Kafka 대신 JSONL로 쓰기)
- 엑셀은 저장소에 없다(18 MB). 모델을 다시 만들려면 위 링크에서 받아 `data/smt2020/`에 두고
  `python generator/build_model.py data/smt2020/SMT_2020_Model_Data_-_LVHM.xlsx model/lvhm.json`

## Kafka 수집 설계 (3회차)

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
| `event_id` | **데이터 안의 값으로 만든 고유 번호.** lot 이동 = lot+종류+단계+시각(`L0003133-TRACK_OUT-87-20261208T055753847`), 측정 = 웨이퍼+단계+시각, 장비 = 장비+상태+시각. 같은 시드·같은 시작 시각이면 같은 값이 나와 중복 제거 기준이 된다 |
| `seq` | `실행 이름-토픽 글자+번호`. 번호는 세 토픽을 통틀어 1씩 커진다. 빈 번호로 유실을, 거꾸로 된 번호로 순서 어긋남을 찾는다. 12/15 전에는 이것이 `event_id`였다 |
| `event_time` | 팹에서 일이 일어난 시각(KST). Kafka에 들어온 시각이 아니다. `--speed 0`이면 실제 시각보다 앞서갈 수 있다 |
| `qtime` (TRACK_OUT) | 몇 번 단계를 몇 분 안에 시작해야 하는지. 처리 쪽이 기준 표 없이 판정한다 |
| `process_tool` (측정) | 직전 공정 장비. 어느 장비를 거친 lot의 값이 밀리는지 집계한다 |
| `wafer_id`, `slot` (측정) | 잰 웨이퍼. `L0002411-W13` = lot `L0002411`의 13번 슬롯. 같은 lot의 같은 측정은 `event_time`과 `step`이 같다 |

### 검사 consumer

[`consumer/check_consumer.py`](consumer/check_consumer.py)는 세 토픽을 읽어 형식, 유실, 중복, lot별 순서를 확인한다.
자동 커밋을 끄고, 묶음을 처리한 뒤 직접 커밋한다(at-least-once).

```bash
docker compose run --rm checker                            # 처음부터 지금 끝까지
docker compose run --rm checker --run 20261212T113029      # 생성기 실행 하나만 (생성기가 끝날 때 이름을 알려 준다)
```

2026-12-12에 확인한 것:

| 시험 | 결과 |
|---|---|
| 하루치 43,646건 전송 | 유실 0, 중복 0, 순서 어긋남 0. key 2,649개가 모두 파티션 하나에만 있음 |
| 전송 중 브로커 1대를 11초 중지 | 전송 실패 0, 유실 0, 중복 0, 순서 어긋남 0. 복구 뒤 복제 부족 파티션 0 |
| 5만 건에서 멈췄다 같은 group으로 다시 실행 | 나머지 80,938건부터 이어서 읽음 |

이 검사로 고친 것: 처음에는 `event_id`가 실행마다 1번부터 시작해, 생성기를 두 번 돌리면 43,646건이 전부 중복으로 잡혔다.
그래서 앞에 실행 이름을 붙였다(지금의 `seq`).

한계: 번호의 빈틈으로 유실을 찾으므로 맨 끝 메시지가 빠진 것은 알 수 없다. 이것은 생성기가 출력하는 전송 건수와 비교해 확인한다.

## 예상되는 장애와 대응

| 상황 | 대응 | 확인 |
|---|---|---|
| Kafka 브로커 1대가 멈춤 | 복제 3 + 최소 동기 복제 2라 남은 2대로 계속 쓴다 | 시험함 (위 표) |
| 수집기가 죽음 | 다시 켜면 파일 이름의 offset부터 이어서 받는다 | 시험함 |
| 잘못된 메시지가 섞임 | `storage/rejected/`로 떼어 두고 수집은 계속한다 | 시험함 |
| 수집기가 7일 넘게 멈춤 | Kafka에서 지워진 구간은 받을 수 없다. 놓친 건수를 로그에 남기고 남은 것부터 받는다 | 시험하지 않음 |
| 브로커 2대가 멈춤 | 쓰기가 멈춘다. 생성기가 로컬에 쌓아 뒀다 다시 보내는 방법을 6회차에 검토한다 | 시험하지 않음 |

## 3회차 피드백 반영: lot 안의 웨이퍼 구분 (2026-12-15)

**받은 질문**: lot에는 웨이퍼가 여러 장 있는데 따로 구분하지 않나?

**전**: lot 하나를 한 덩어리로 다뤘다. 웨이퍼는 `"wafers": 25`처럼 장 수만 있었고, 측정 기록도 lot당 한 건(값 5개)이라
그 5개가 웨이퍼 한 장의 다섯 지점인지 웨이퍼 다섯 장인지 정해져 있지 않았다.

**정한 것**

| 기록 | 단위 | 이유 |
|---|---|---|
| lot 이동 (`fab.lot-events`) | lot (그대로) | 실제 팹에서도 25장이 한 통(FOUP)에 담겨 같이 움직인다. SMT2020도 lot 단위 모델이다 |
| 측정 (`fab.measurements`) | **웨이퍼** | 실제로는 몇 장을 골라 장마다 잰다. 웨이퍼별 값이 있어야 "어느 웨이퍼, 어느 지점이 벗어났나"를 계산할 수 있다 |

**바뀐 것**: 측정 기록에 `wafer_id`, `slot`이 붙고, 측정 한 번에 웨이퍼 3장 = 기록 3건이 나온다(하루 2,995 → 9,048건).
lot 판정(재작업)은 3장 중 한 장이라도 벗어나면 이탈로 본다. key는 그대로 `lot_id`라 한 lot의 웨이퍼 기록은 한 파티션에 모인다.

**하지 않은 것**: 모든 이동 기록을 웨이퍼 단위로 바꾸면 하루 약 100만 건(25배)이 된다. 지금은 필요 없고,
6회차 로드 테스트에서 "웨이퍼 단위 추적" 부하 시나리오로 쓴다. lot 나누기(split)·불량 웨이퍼 폐기(scrap)도 아직 없다.

Kafka에는 7일 동안 예전 형식(웨이퍼 번호 없음) 측정 기록이 남아 있으므로, 검사기는 `wafer_id`가 **있을 때만** 형식을 확인한다.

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
(이전: lot 이동 40,430 · 측정 2,995 · 장비 상태 221건. 위 실행 로그와 검사 결과는 이전 숫자로 돌린 것이다).

- 하루 이벤트 50,284건: lot 이동 40,962 · 측정 9,048(3,016회 × 웨이퍼 3장) · 장비 상태 274.
- 투입 56 lot, 출하 53 lot, 재공 약 1,360 lot. cycle time 14 ~ 35일.
- 가장 오래 기다리는 곳: 확산로(배치) 장비 그룹별 평균 3 ~ 13시간.
- Q-time 지킴 1,305건, 넘김 57건(약 4%).
- 측정 규격 이탈: 웨이퍼 100장(1.1%). lot 기준으로는 측정 3,016회 중 56회(1.9%)이고, 그중 41회는 3장 중 일부만 벗어났다.
- 장비 고장 134건.
