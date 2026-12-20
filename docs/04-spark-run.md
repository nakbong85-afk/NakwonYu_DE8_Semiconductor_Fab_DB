# 4차시: Spark로 중복을 거르고 집계해 저장하기 (2026-12-20)

[README로 돌아가기](../README.md)

## 요약

```
[실행 명령] docker compose run --rm spark jobs/daily_area.py [--date 2026-12-01]
[입력]     수집기가 저장한 JSONL storage/raw/fab.lot-events/ (3차시에 12/1 하루치 40,962건을 다시 보낸 상태)
[스키마]   29개 필드를 StructType으로 직접 지정 (event_time timestamp, wafers int, queue_min double, qtime struct …)
[중복 제거] event_id 기준 dropDuplicates
[집계]     날짜 × 공정 구역별 처리 수·웨이퍼 수·lot 수·평균 대기/처리 시간·재작업 수
           → output/daily_area/date=2026-12-01/ (Parquet, event_time 기준 KST 날짜)
```

## 실행 환경

| 항목 | 내용 |
|---|---|
| 이미지 | `apache/spark:4.3.0-python3` (Spark 4.3.0, Java 21, Python 3.10) |
| 실행 | Docker Desktop, Windows 11. `local[*]`, driver 메모리 3 GB. 호스트에 Java·Spark를 설치하지 않는다 |
| 코드 | [`jobs/daily_area.py`](../jobs/daily_area.py), compose 서비스 `spark` (profile `tools`) |

```bash
docker compose run --rm spark jobs/daily_area.py                      # 저장된 날짜 전부
docker compose run --rm spark jobs/daily_area.py --date 2026-12-01    # 하루만
```

`storage/`는 읽기 전용으로, `output/`만 쓰기로 컨테이너에 붙인다.

## 입력

3차시까지 수집기가 Kafka에서 받아 그대로 저장한 lot 이동 기록이다. 중복을 거르지 않은 원본이다.

| event_time 날짜 | 저장된 줄 | 고유 `event_id` | 설명 |
|---|---:|---:|---|
| 2026-12-01 | 81,924 | 40,962 | 3차시에 같은 하루치를 두 번 보낸 날 |
| 2026-12-12 | 61,967 | 61,967 | 2차시·3차시 실행 |
| 2026-12-13 | 81,238 | 81,238 | |
| 2026-12-14 | 117,309 | 117,309 | |
| 2026-12-15 | 270,922 | 270,922 | 실시간 화면 실행 (팹 이틀치씩) |
| 2026-12-16 | 251,481 | 251,481 | |
| **합계** | **864,841** | **823,879** | 파일 2,761개, 394 MB |

(이 표는 Spark와 따로 Python으로 원본을 한 줄씩 읽어 센 값이다.)

## 스키마 (직접 지정)

`spark.read.schema(SCHEMA).json(...)`. 추측(inferSchema)하지 않는다. 필드 뜻은 [데이터 명세서](data-spec.md).

| 필드 | 타입 | 필드 | 타입 |
|---|---|---|---|
| `event_id` | string | `queue_min` | double |
| `event_type` | string | `process_min` | double |
| `event_time` | timestamp | `batch_id` | string |
| `lot_id`, `product`, `lot_type` | string | `qtime` | struct<to_step int, to_step_name string, limit_min double> |
| `priority`, `wafers` | int | `rework_to_step`, `count` | int |
| `step` | int | `reason` | string |
| `step_name`, `area`, `toolgroup`, `tool` | string | `route_steps` | int |
| `due_time` | timestamp | `cycle_time_hr` | double |
| `late` | boolean | `seq` | string |
| `kafka_partition` | int | `kafka_offset` | long |
| `kafka_time` | timestamp | `_corrupt_record` | string (스키마대로 읽히지 않은 줄의 원문) |

- 시간대는 `Asia/Seoul`로 두고 `event_time`의 날짜를 `date`로 만든다. 폴더는 이 날짜로 나눈다.
  수집 시각(`kafka_time`)으로 나누면 12/15에 다시 보낸 12/1 기록이 다른 폴더로 가서 중복을 못 거른다.

## 처리 순서

1. **규칙 검사**: 스키마대로 읽히지 않은 줄, `event_id`·`event_time` 없음, 모르는 `event_type`, 이동 기록인데 `area` 없음 → `output/rejected/lot-events/date=…/` (JSON, 이유 포함)
2. **중복 제거**: `dropDuplicates(["event_id"])`. 다시 보낸 기록은 `kafka_*` 값만 다르고 내용이 같다.
3. **집계**: 날짜 × 공정 구역(`area`). RELEASE·SHIP은 구역이 없어 빠진다.

| 출력 열 | 뜻 |
|---|---|
| `moves` | 그날 그 구역에서 끝난 처리(TRACK_OUT) 수 |
| `wafer_moves` | 그 처리의 웨이퍼 수 합 |
| `lots` | 처리한 서로 다른 lot 수 |
| `avg_queue_min` | 처리를 시작할 때(TRACK_IN)까지 기다린 시간 평균(분) |
| `avg_process_min` | 처리 시간 평균(분) |
| `reworks` | 재작업(REWORK) 수 |
| `date` | 폴더 이름(`date=2026-12-01`) |

4. **저장**: `mode("overwrite")` + `partitionOverwriteMode=dynamic`. 이번에 만든 날짜 폴더만 통째로 바꾸고 다른 날짜는 그대로 둔다.
   날짜 폴더마다 파일 하나(`repartition("date")`).
5. **실행 기록**: 건수를 `output/runs.csv`에 한 줄씩 남긴다.

## 건수

`output/runs.csv` 그대로다.

| 실행 | 범위 | 입력 | 규칙 위반 | 거른 뒤 | 집계 행 | 걸린 시간 |
|---|---|---:|---:|---:|---:|---:|
| 1회차 | 전체 | 864,841 | 0 | **823,879** | 78 | 33.8초 |
| 2회차 (같은 입력) | 전체 | 864,841 | 0 | **823,879** | 78 | 32.3초 |
| `--date 2026-12-01` | 하루 | 81,924 | 0 | **40,962** | 13 | 32.2초 |

- 입력 864,841 > 거른 뒤 823,879. 줄어든 40,962건이 정확히 12/1에 다시 보낸 건수다.
- 집계 78행 = 6일 × 공정 구역 13개.
- 규칙 위반 0건: 수집기가 저장하기 전에 같은 규칙으로 이미 걸러 냈기 때문이다(아래에서 일부러 잘못된 줄로 시험).

## 다시 돌려도 같은 결과

- 2회차 뒤에도 행 수 78, 파일 수 6(날짜마다 하나)으로 그대로였다. 덮어쓰기라 두 배가 되지 않는다.
- 값까지 같은지 1회차 결과를 복사해 두고 2회차 결과와 비교했다: `exceptAll` 양쪽 모두 **0행**.
- `--date 2026-12-01`로 돌리면 `date=2026-12-01/` 파일만 새로 바뀌고 나머지 5일의 파일은 이름까지 그대로였다.

## 집계 한 줄을 원본에서 직접 확인

**2026-12-01, Litho_Met (노광 뒤 측정 구역)**. Spark를 쓰지 않고 Python으로 원본 JSONL을 한 줄씩 읽어, `event_id`가 처음 나온 것만 세었다.

| | Spark 결과 | 원본에서 직접 계산 |
|---|---:|---:|
| 원본 줄 → 중복 거른 뒤 | | 8,712 → 4,356 |
| `moves` | 2,168 | 2,168 |
| `wafer_moves` | 54,200 | 54,200 |
| `lots` | 862 | 862 |
| `avg_queue_min` | 1.63 | 1.63 |
| `avg_process_min` | 23.18 | 23.18 |
| `reworks` | 9 | 9 |

모두 같다. 중복을 거르지 않았다면 `moves`가 4,336으로 두 배가 되었을 것이다.

## 규칙에 맞지 않는 행 따로 저장 (선택)

저장된 원본에는 잘못된 줄이 없어서, 시험용 폴더에 정상 3줄과 잘못된 3줄을 넣고 돌렸다(`--input`으로 폴더 지정).

| 넣은 줄 | 결과 |
|---|---|
| 정상 3줄 | 집계 |
| `"wafers": "스물다섯"` (숫자 자리에 글자) | 거부: 스키마대로 읽히지 않음 (원문 보관) |
| `event_id` 없음 | 거부: event_id 없음 |
| JSON이 아닌 줄 | 거부: 스키마대로 읽히지 않음 (원문 보관) |

건수: 입력 6 · 규칙 위반 3 · 거른 뒤 3 · 집계 2.

## 2026-12-01 결과

| area | moves | wafer_moves | lots | avg_queue_min | avg_process_min | reworks |
|---|---:|---:|---:|---:|---:|---:|
| Def_Met | 601 | 15,025 | 460 | 7.2 | 17.95 | 0 |
| Delay | 46 | 1,150 | 40 | 0.0 | 159.88 | 0 |
| Delay_32 | 817 | 20,425 | 531 | 0.0 | 167.34 | 0 |
| Dielectric | 1,222 | 30,550 | 573 | 6.66 | 45.12 | 0 |
| **Diffusion** | 782 | 19,550 | 695 | **367.21** | 454.53 | 0 |
| Dry_Etch | 2,912 | 72,800 | 1,113 | 16.15 | 119.98 | 0 |
| Implant | 1,210 | 30,250 | 679 | 7.49 | 20.23 | 0 |
| Litho | 2,864 | 71,600 | 1,031 | 16.68 | 63.42 | 0 |
| Litho_Met | 2,168 | 54,200 | 862 | 1.63 | 23.18 | 9 |
| Planar | 488 | 12,200 | 442 | 15.42 | 58.09 | 0 |
| TF | 1,124 | 28,100 | 548 | 10.74 | 73.75 | 0 |
| TF_Met | 247 | 6,175 | 210 | 1.83 | 8.01 | 0 |
| Wet_Etch | 5,953 | 148,825 | 1,338 | 2.07 | 17.51 | 0 |

- 확산로(Diffusion)가 평균 6시간 넘게 기다린다. 여러 lot을 모아 한 번에 굽는 배치 장비라서다. Q-time 초과가 가장 많이 날 곳이다.
- 재작업은 측정 구역(Litho_Met)에서만 나온다. 측정에서 벗어나면 앞 공정으로 되돌리기 때문이다.
- Delay·Delay_32는 정해진 시간만큼 두는 단계다. SMT2020이 이를 가상 장비 400대(`Delay_32`)로 표현해 대기가 0이고, 처리 시간이 곧 두는 시간이다. 두 이름은 route 표의 구역 표기가 달라서 생겼다.

## 고친 것과 남은 것

- 처음에는 결과 파일이 날짜마다 13개씩(행 하나에 파일 하나) 생겼다. 정렬(`orderBy`) 때문에 데이터가 잘게 나뉘었기 때문이다. `repartition("date")`로 날짜마다 하나로 줄였다.
- 12/12~12/16 기록은 `event_id`가 예전 형식(실행 이름 + 번호)이다. 이 날들은 다시 보낸 적이 없어 중복 0으로 나온다.
- 예전 lot 번호는 실행마다 1부터 셌기 때문에, 한 날짜에 생성기를 여러 번 돌린 날(12/15, 12/16)은 `lots`에서 서로 다른 lot이 하나로 셀 수 있다.
  4회차 피드백으로 lot 번호를 투입 시각으로 바꿨으므로([반영 기록](feedback.md#4회차-lot-번호가-겹친다)) 새로 쌓는 데이터부터는 생기지 않는다.
- 측정(`fab.measurements`)과 장비(`fab.tool-status`)는 아직 저장하지 않아 이번 집계에 없다. Q-time 초과 판정(TRACK_OUT과 다음 TRACK_IN 짝 맞추기)도 다음에 한다.
- 다음 회차: Airflow가 `--date {{ ds }}`로 날짜마다 이 작업을 부른다.
