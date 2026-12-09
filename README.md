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
하루치 전체는 약 4만 4천 건, 16 MB라 올리지 않았다(생성기로 다시 만들 수 있다).

| 파일 | 줄 수 | 내용 |
|---|---|---|
| [`fab.lot-events.sample.jsonl`](sample/fab.lot-events.sample.jsonl) | 18 | 처음 10건 + lot `L0001773`의 마지막 6시간(출하까지) |
| [`fab.measurements.sample.jsonl`](sample/fab.measurements.sample.jsonl) | 6 | 처음 5건 + `L0001773`의 규격 이탈 1건 |
| [`fab.tool-status.sample.jsonl`](sample/fab.tool-status.sample.jsonl) | 6 | 장비 고장·복구 |

공정 끝(TRACK_OUT) — 다음 단계까지 Q-time 한도가 걸린 경우:

```json
{"event_type": "TRACK_OUT", "event_time": "2026-12-07T19:59:18.365+09:00", "lot_id": "L0003133",
 "product": "Product_2", "lot_type": "Regular", "priority": 10, "wafers": 25,
 "step": 87, "step_name": "108_Wet_Etch", "area": "Wet_Etch", "toolgroup": "WE_FE_108",
 "tool": "WE_FE_108-03", "process_min": 11.87, "batch_id": null,
 "qtime": {"to_step": 88, "to_step_name": "109_Diffusion", "limit_min": 600.0}}
```

측정 — 정렬 오차가 규격(±6 nm)을 벗어난 경우:

```json
{"event_time": "2026-12-08T00:02:32.544+09:00", "lot_id": "L0001773", "product": "Product_1",
 "step": 518, "step_name": "663_Litho_Met", "area": "Litho_Met", "tool": "Litho_REG_BE_63-02",
 "item": "overlay_nm", "unit": "nm", "value": -7.462, "site_values": [-7.022, -7.39, -7.274, -7.029, -8.597],
 "target": 0.0, "lsl": -6.0, "usl": 6.0, "process_step": 516, "process_step_name": "661_Litho",
 "process_tool": "Litho_BE_110-19", "oos": true, "event_id": "m0000000085"}
```

장비 상태:

```json
{"event_time": "2026-12-08T00:21:51.646+09:00", "tool": "DE_FE_70-02", "toolgroup": "DE_FE_70",
 "area": "Dry_Etch", "status": "DOWN", "reason": "BREAKDOWN", "event_id": "t0000000676"}
```

## 파이프라인 흐름

```mermaid
flowchart LR
    X["SMT2020 엑셀<br/>제품 route · 장비 · 고장 규칙"] -->|"build_model.py (1회)"| M["model/lvhm.json"]
    M --> G["생성기 fab_sim.py<br/>이산 사건 시뮬레이션"]
    G -->|"acks=all + idempotence"| K[("Kafka 3 broker<br/>lot-events · measurements · tool-status")]
    K --> S["Spark Structured Streaming<br/>Q-time 짝 맞추기 · 시간 창 집계"]
    S --> AL["실시간 알림<br/>Q-time 초과 · 규격 이탈 · 고장"]
    S --> P[("Parquet<br/>원본 · 이력")]
    S --> PG[("PostgreSQL<br/>최신 상태 · 집계")]
    P --> AF["Airflow<br/>일일 리포트 · 재처리"]
    PG --> API["FastAPI<br/>조회 API"]
    PG --> DASH["대시보드"]
    LT["로드 테스트<br/>투입량 ×N · 브로커 장애"] -.-> G

    classDef done fill:#FBEBD0,stroke:#E8A33D,color:#101A2B
    class M,G,K done
```

노란 칸은 지금 동작하는 부분이다.

| 단계 | 하는 일 | 기술 | 고른 이유 |
|---|---|---|---|
| 수집 | 규칙대로 lot을 움직여 이벤트 생성 | Python 생성기 (SMT2020) | 실제 팹 구조를 담은 공개 모델. 속도와 양을 조절할 수 있어 로드 테스트에 맞다. SECOM 같은 공개 실측 데이터는 시간 흐름이 없는 단발 표다 |
| 메시지 버스 | 이벤트를 받아 두고 나눠 준다 | Kafka 3대 (KRaft), 복제 3, `min.insync.replicas=2` | key=`lot_id`로 lot별 순서 보장. 7일 보관이라 처리 쪽이 죽어도 다시 읽는다. 브로커 1대가 죽어도 유실 0. RabbitMQ는 지난 메시지를 다시 읽기 어렵다 |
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
| 2 | 데이터 · 구성도 · 플랫폼 선정 이유 | 이 README |
| 3 | Kafka producer · 메시지 JSON · 토픽 | 동작함 (아래) |
| 4 | Spark 처리 · 저장 스키마 · 포맷 | |
| 5 | Airflow DAG · retry/backoff · 스케줄 | |
| 6 | 로드 테스트 · fallback/alert · 지연 측정 | 브로커 장애 시험만 미리 해 봄 |
| 7 | (선택) FastAPI 서빙 | |
| 8 | 최종 발표 | |

미리 해 본 장애 시험: 생성기가 보내는 도중 브로커 1대를 약 17초 멈췄다 → 전송 실패 0, 유실·중복 0, 복구 후 복제 부족 0.

## 지금 된 것 (2026-12-08)

| 부분 | 상태 |
|---|---|
| 데이터: SMT2020 엑셀 → `model/lvhm.json` | 완료 |
| 생성기 `generator/fab_sim.py` | 완료. 이산 사건 시뮬레이션, 팹 61일을 약 10초에 계산 |
| Kafka 3 broker + 토픽 3개 + Kafka UI (로컬 Docker) | 완료. 하루치 43,646건 전송, 유실 0 |
| Spark / Airflow / 로드 테스트 / FastAPI | 다음 |

## 실행

Docker Desktop이 필요하다.

```bash
docker compose up -d                                       # Kafka 3대, 토픽 생성, Kafka UI
docker compose run --rm generator --speed 60 --days 0      # 실제 1초 = 팹 1분, Ctrl+C로 멈춤
docker compose run --rm generator --speed 0 --days 1       # 팹 하루치를 최대 속도로
docker compose down                                        # 끄기
```

- Kafka UI: http://localhost:8085
- 호스트에서 Kafka에 붙을 때: `localhost:9092,localhost:9093,localhost:9094`
- 생성기 옵션: `--warmup-days`(출력 전 팹 채우기, 기본 60), `--days`(출력할 팹 일수, 0=끝없이),
  `--speed`(배속, 0=최대), `--release-scale`(lot 투입량 배수), `--seed`, `--out <폴더>`(Kafka 대신 JSONL로 쓰기)
- 엑셀은 저장소에 없다(18 MB). 모델을 다시 만들려면 위 링크에서 받아 `data/smt2020/`에 두고
  `python generator/build_model.py data/smt2020/SMT_2020_Model_Data_-_LVHM.xlsx model/lvhm.json`

## 토픽

| 토픽 | 파티션 | key | 내용 | 하루 건수(기본 투입량) |
|---|---|---|---|---|
| `fab.lot-events` | 6 | lot_id | RELEASE, TRACK_IN(대기 시간), TRACK_OUT(처리 시간, Q-time 한도), REWORK, SHIP(cycle time) | 약 40,000 |
| `fab.measurements` | 3 | lot_id | 측정 단계의 측정값(CD, overlay, 두께, 결함 수), 규격, 직전 공정 장비 | 약 3,000 |
| `fab.tool-status` | 3 | 장비 | 고장(DOWN) / 복구(UP) | 약 220 |

## 생성기 규칙 요약

- lot 투입: `Lotrelease` 시트 간격대로 (제품마다 약 4.3시간에 1 lot, 25장). Hot/SuperHot은 우선 처리.
- 장비 배정: 장비 그룹마다 대기열, 우선순위 → 먼저 온 순. 확산로(배치)는 같은 제품·같은 단계를 최소 장 수만큼 모아서(또는 2시간 기다리면) 처리.
- 처리 시간: 시트의 uniform(평균 ± offset). Wafer 단위는 첫 장 + (25-1) × 투입 간격.
- 측정 단계: 시트의 샘플링 확률만큼만 거친다. 재작업 확률/규격 이탈이면 지정 단계로 되돌아간다.
- 고장: 구역별 평균 고장 간격(1주)·평균 수리 시간대로 장비마다 무작위로. 수리 뒤 30%는 조건이 틀어져 그 장비를 거친 lot의 측정값이 밀린다.
- **가상 값**: 측정값, 규격, 장비 드리프트는 SMT2020에 없어 이 프로그램이 만든다.
- v1에서 뺀 것: 정기 정비(PM), 셋업, 장비 전용, 로딩 시간.

## 기본 투입량에서 나온 숫자 (시드 42, 팹 60일 준비 후 하루)

- 투입 56 lot, 출하 58 lot, 재공 약 1,360 lot. cycle time 14 ~ 34일.
- 가장 오래 기다리는 곳: 확산로(배치) 평균 5 ~ 11시간.
- Q-time 지킴 1,287건, 넘김 85건(약 6%). 측정 규격 이탈 35건(1.2%). 장비 고장 116건.
