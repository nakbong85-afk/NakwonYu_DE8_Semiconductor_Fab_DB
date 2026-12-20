# 데이터 명세서 초안: lot 이벤트 (`fab.lot-events`) · 측정 (`fab.measurements`)

2026-12-12 작성, 2026-12-15 측정 기록(웨이퍼 단위)을 [6절](#6-측정-기록-fabmeasurements)에 더함, 2026-12-20 lot 번호를 투입 시각으로 바꿈.
숫자는 기본 투입량, 시드 42로 만든 팹 하루치를 센 것이다(2026-12-15 생성기로 다시 셈).

**한 줄 설명**: 반도체 팹에서 lot(웨이퍼 25장 묶음)이 들어오고, 공정을 시작하고 끝내고, 나갈 때마다 한 건씩 생기는 기록.
실제 공장 기록이 아니라 공개 팹 모델 SMT2020의 규칙으로 생성기가 만든 **합성 데이터**다.

## 1. 데이터 사전

### 예시 1건 (저장된 그대로)

```json
{"event_type": "TRACK_OUT", "event_time": "2026-12-01T05:57:53.847+09:00", "lot_id": "L0003133",
 "product": "Product_2", "lot_type": "Regular", "priority": 10, "wafers": 25,
 "step": 87, "step_name": "108_Wet_Etch", "area": "Wet_Etch", "toolgroup": "WE_FE_108",
 "tool": "WE_FE_108-09", "process_min": 11.85, "batch_id": null,
 "qtime": {"to_step": 88, "to_step_name": "109_Diffusion", "limit_min": 600.0},
 "event_id": "L0003133-TRACK_OUT-87-20261201T055753847", "seq": "20261201T000000-l0000012779",
 "kafka_partition": 0, "kafka_offset": 152691, "kafka_time": "2026-12-15T23:02:36.038+09:00"}
```

뜻: lot L0003133이 87번 습식 식각을 끝냈다. 88번 확산을 600분 안에 시작해야 한다.
이 기록은 lot 번호를 바꾸기 전(12/15)에 저장된 것이다. 지금 생성기로 만들면 같은 lot이 `L20261125T175645`가 된다.
종류별 예시는 [`sample/collected.lot-events.sample.jsonl`](../sample/collected.lot-events.sample.jsonl)에 있다.

### 이벤트 종류

| `event_type` | 언제 생기나 | 하루 건수 |
|---|---|---|
| `RELEASE` | lot이 팹에 들어옴 | 56 |
| `TRACK_IN` | 장비에서 공정 시작 | 20,410 |
| `TRACK_OUT` | 공정 끝 | 20,434 |
| `REWORK` | 측정 뒤 앞 단계로 되돌아감 | 9 |
| `SHIP` | 모든 공정을 마치고 나감 | 53 |

### 필드

"원본"은 SMT2020 엑셀(LVHM)의 `시트.열`이다. "생성기"는 원본에 없어 `fab_sim.py`가 만든 값이다.

**모든 이벤트에 있는 필드 (모두 필수)**

| 이름 | 타입 | 설명 | 원본 |
|---|---|---|---|
| `event_id` | string | 이벤트 고유 번호. **데이터 안의 값**으로 만든다: `lot_id-event_type-step-시각`. RELEASE·SHIP은 단계가 없어 `lot_id-event_type-시각`. 시각은 `event_time`을 밀리초까지 붙여 쓴 것 | 생성기 (12/15부터. 전에는 `seq` 형식) |
| `seq` | string | 생성기 실행 안의 일련번호 `실행 이름-l번호`. 유실·순서 검사용. 12/15 이전 기록에는 없다 | 생성기 |
| `event_type` | string | 위 표의 5가지 | 생성기 |
| `event_time` | string (ISO 8601, +09:00) | 팹에서 일이 일어난 시각 | 생성기 |
| `lot_id` | string | lot 번호 = **투입된 팹 시각(초까지).** 예: `L20261120T025432`. 같은 초에 두 번째 lot이면 `-2`를 붙인다. Kafka 메시지 key | 생성기 (12/20부터. 전에는 `L숫자 7자리`라 생성기를 여러 개 돌리면 겹쳤다) |
| `product` | string | 제품 10종 | `Lotrelease.PRODUCT NAME` |
| `lot_type` | string | Regular / Hot / SuperHot | `Lotrelease.LOT NAME/TYPE` |
| `priority` | int | 10 / 20 / 30. 클수록 먼저 처리 | `Lotrelease.PRIORITY` |
| `wafers` | int | lot의 웨이퍼 장 수. 지금은 모두 25. 이동은 lot 단위라 웨이퍼 번호는 없다(측정 기록에만 있음) | `Lotrelease.WAFERS PER LOT` |

**일부 이벤트에만 있는 필드**

| 이름 | 타입 | 설명 | 필수인 이벤트 | 원본 |
|---|---|---|---|---|
| `step` | int | 공정 단계 번호. 1부터 | TRACK_IN, TRACK_OUT, REWORK | `Route_*.STEP` |
| `step_name` | string | 공정 이름 | 〃 | `Route_*.STEP DESCRIPTION` |
| `area` | string | 공정 구역 | 〃 | `Route_*.AREA` |
| `toolgroup` | string | 장비 그룹 | 〃 | `Route_*.TOOLGROUP` |
| `tool` | string | 장비. `장비 그룹-번호` | TRACK_IN, TRACK_OUT | 생성기 (`Toolgroups.NUMBER OF TOOLS`만큼 번호를 붙임) |
| `queue_min` | float (분) | 장비 앞에서 기다린 시간 | TRACK_IN | 생성기 |
| `process_min` | float (분) | 처리에 걸린 시간 | TRACK_OUT | 생성기 (`Route_*.MEAN`, `OFFSET` 범위에서 뽑음) |
| `batch_id` | string 또는 null | 여러 lot을 함께 처리했을 때의 묶음 번호. 혼자면 null | 선택 | 생성기 |
| `qtime.to_step` | int | 시간 한도가 걸린 다음 단계 번호 | 선택 (TRACK_OUT, 하루 1,476건) | `Route_*.STEP FOR CRITICAL QUEUE TIME` |
| `qtime.to_step_name` | string | 그 단계 이름 | 선택 | `Route_*.STEP DESCRIPTION` |
| `qtime.limit_min` | float (분) | 그 단계를 시작해야 하는 시간 한도 | 선택 | `Route_*.CQT` (시간 → 분) |
| `route_steps` | int | 이 제품의 전체 단계 수 | RELEASE | `Route_*` 행 수 |
| `due_time` | string (ISO 8601) | 납기 | RELEASE | `Lotrelease.DUE DATE` - `START DATE` 간격 |
| `rework_to_step` | int | 되돌아갈 단계 번호 | REWORK | `Route_*.STEP FOR REWORK` |
| `reason` | string | OOS(규격 이탈) / RANDOM(원본의 재작업 확률) | REWORK | 생성기 |
| `count` | int | 같은 단계에서 몇 번째 재작업인지 | REWORK | 생성기 |
| `cycle_time_hr` | float (시간) | 투입부터 출하까지 걸린 시간 | SHIP | 생성기 |
| `late` | bool | 납기를 넘겼는지 | SHIP | 생성기 |

**수집기가 저장할 때 붙이는 필드 (모두 필수)**

| 이름 | 타입 | 설명 |
|---|---|---|
| `kafka_partition` | int | 들어 있던 파티션 |
| `kafka_offset` | int | 파티션 안의 위치 |
| `kafka_time` | string (ISO 8601, +09:00) | 생성기가 Kafka로 보낸 시각 |

## 2. 발생과 식별

| 항목 | 값 |
|---|---|
| 발생 방식 | 실시간. lot이 움직일 때마다 1건. 일정한 주기는 없다 |
| 양 | 팹 하루에 40,962건. 시간당 1,612 ~ 1,813건, 평균 약 2.1초에 1건 |
| 크기 | 1건 평균 372바이트(JSON), 하루 약 15 MB. 저장할 때 Kafka 필드가 붙어 약 19 MB |
| 같은 기록을 구분하는 필드 | `event_id` |
| 순서 | 같은 `lot_id`는 같은 파티션에 들어가 순서가 지켜진다. 서로 다른 lot 사이의 순서는 `event_time`으로 본다 |

- 같은 시드(`--seed`)와 같은 시작 시각(`--start`)으로 다시 만들면 내용과 `event_id`가 그대로 같다. 같은 데이터를 다시 보낸 것은 `event_id`로 알아낼 수 있다.
- 시드가 같고 시작 시각만 다르면 `lot_id`와 공정 흐름은 같고 시각만 밀린다. `event_id`에 시각이 들어 있어 이 둘은 다른 데이터로 구분된다.
- 하루치 50,284건, 5일치 25만 건, 투입량 3배 하루치에서 `event_id`가 겹친 것은 0건이었다(2026-12-15 확인).
- `event_time`은 팹 안의 시각이다. 생성기 배속을 올리면 실제 시각(`kafka_time`)보다 앞선다.

## 3. 변환 흐름

| 단계 | 바뀌는 것 |
|---|---|
| 엑셀 → `model/lvhm.json` (한 번) | 필요한 시트와 열만 남긴다. `CQT`는 시간에서 분으로, 투입·납기 날짜는 분 간격으로 바꾼다 |
| 모델 → 이벤트 (생성기) | 규칙대로 lot을 움직여 이벤트를 만든다. 새로 생기는 필드는 위 표의 "생성기" |
| 이벤트 → Kafka | JSON(UTF-8). key = `lot_id`. 값은 그대로 |
| Kafka → `storage/raw/` (수집기) | **원래 필드는 그대로 저장.** `kafka_partition`, `kafka_offset`, `kafka_time`을 덧붙인다 |

## 4. 품질 규칙

수집기([`consumer/collect.py`](../consumer/collect.py)의 `check()`)가 저장 전에 확인한다.

| 규칙 | 이유 |
|---|---|
| JSON 객체이고, 위 표의 필수 필드가 있고 타입이 맞다 | 빠지면 뒤에서 계산할 수 없다 |
| `event_type`은 5가지 중 하나 | 모르는 종류는 처리 방법이 없다 |
| `event_id`는 `lot_id-event_type-…-날짜T시각9자리`이고 이 기록의 `lot_id`·`event_type`과 맞는다. `lot_id`는 `L날짜T시각6자리`(같은 초면 `-2`…) | 중복 제거와 lot 추적의 기준이다. 예전 형식(`event_id` = `날짜T시각-l숫자 10자리`, `lot_id` = `L숫자 7자리`)도 받는다 |
| `event_time`은 시간대가 붙은 ISO 8601 | 시간대가 없으면 Q-time 계산이 9시간 어긋날 수 있다 |
| `wafers`는 1 ~ 25, `step`은 1 이상 | lot 하나는 최대 25장이다 |
| `queue_min`, `process_min`, `cycle_time_hr`은 0 이상 | 시간은 음수가 될 수 없다 |
| `qtime`이 있으면 `to_step` > `step`, `limit_min` > 0 | 한도는 뒤 단계에 걸린다 |

**어기면**: 버리지 않고 이유, 위치, 원문을 `storage/rejected/`에 남기고 실패로 센다. 수집은 계속한다.
전체가 멈추는 것보다 틀린 것만 떼어 두고 나중에 확인하는 편이 낫다고 봤다.

**아직 검사하지 않는 것**
- 중복된 `event_id`: 저장할 때는 막지 않는다. 토픽 검사기(`check_consumer.py`)와 `count_raw.py`로 확인하고, 4회차 Spark에서 `event_id`로 거른다(README 3차시 과제 3).
- 여러 이벤트를 함께 봐야 아는 것: TRACK_IN 없는 TRACK_OUT 등. 수집을 시작하기 전에 공정에 들어간 lot은 TRACK_OUT만 남으므로 오류로 보면 안 된다.

## 5. 출처 · 보안 · 보관

| 항목 | 내용 |
|---|---|
| 출처 | SMT2020: https://p2schedgen.fernuni-hagen.de/index.php/downloads/simulation (실제로 받은 곳: https://github.com/kwoo-lee/SMAT2022) |
| 논문 | Kopp, Hassoun, Kalir, Mönch, "SMT2020 — A Semiconductor Manufacturing Testbed", *IEEE Transactions on Semiconductor Manufacturing*, 2020 |
| 이용 조건 | **미확인.** 두 페이지 모두 라이선스나 이용 조건이 적혀 있지 않다(2026-12-12 확인). 엑셀 원본은 이 저장소에 올리지 않고 출처를 밝힌다 |
| 개인정보 · 민감한 값 | 없음. lot, 제품, 장비 이름이 모두 가상이고 사람에 대한 필드가 없다. 실제 회사 데이터를 쓰지 않았다 |
| Kafka 보관 | 7일(`KAFKA_LOG_RETENTION_HOURS=168`) 뒤 자동 삭제 |
| 로컬 파일 보관 | 자동으로 지우지 않는다. 기간은 미정(Airflow를 붙이는 5회차에 정할 예정). 같은 시드와 시작 시각으로 다시 만들 수 있다 |
| GitHub | 샘플 몇 건만 올린다. `storage/`는 `.gitignore`로 제외했다 |

## 6. 측정 기록 (`fab.measurements`)

2026-12-15 추가(3회차 피드백: "lot 안의 웨이퍼는 구분하지 않나?").

**한 줄 설명**: 측정 단계에서 lot의 웨이퍼 몇 장을 골라 잰 값. **웨이퍼 한 장 = 기록 한 건.**
lot마다 1·13·25번 슬롯 3장을 고르고(실제 팹에서 흔한 고정 샘플링), 장마다 5지점을 잰다.
측정값과 규격은 SMT2020에 없어 생성기가 만든 **가상 값**이다. 수집기는 아직 이 토픽을 저장하지 않는다(4회차 Spark에서 읽는다).

### 예시 1건

```json
{"event_time": "2026-12-08T14:05:34.485+09:00", "lot_id": "L20261120T025432", "product": "Product_6",
 "wafer_id": "L20261120T025432-W13", "slot": 13,
 "step": 286, "step_name": "652_Litho_Met", "area": "Litho_Met", "tool": "Litho_REG_BE_63-03",
 "item": "overlay_nm", "unit": "nm", "value": -6.469, "site_values": [-5.25, -7.136, -6.859, -5.343, -7.756],
 "target": 0.0, "lsl": -6.0, "usl": 6.0, "process_step": 284, "process_step_name": "650_Litho",
 "process_tool": "Litho_BE_110-23", "oos": true,
 "event_id": "L20261120T025432-W13-286-20261208T140534485", "seq": "20261208T000000-m0000030056"}
```

뜻: lot L20261120T025432의 13번 웨이퍼를 286번 단계에서 재 보니 정렬 오차 평균이 -6.469 nm로 규격(±6 nm)을 벗어났다.
같은 측정에서 1번 웨이퍼(-5.923)는 규격 안, 25번 웨이퍼(-6.307)는 밖이었다. 세 건은 [`sample/fab.measurements.sample.jsonl`](../sample/fab.measurements.sample.jsonl) 4~6번째 줄이다.

### 필드 (모두 있음)

| 이름 | 타입 | 설명 |
|---|---|---|
| `event_id` | string | `wafer_id-step-시각`. 웨이퍼마다 다르다 |
| `seq` | string | 생성기 실행 안의 일련번호 `실행 이름-m번호` |
| `event_time` | string (ISO 8601, +09:00) | 측정 시각. 같은 lot의 같은 측정 3건은 값이 같다 |
| `lot_id` | string | lot 번호. Kafka 메시지 key (같은 lot의 웨이퍼 기록이 한 파티션에 모인다) |
| `product` | string | 제품 |
| `wafer_id` | string | `lot_id-W슬롯 2자리`. 예: `L20261120T025432-W13` |
| `slot` | int | lot 통(FOUP) 안의 자리 번호. 1 ~ `wafers` |
| `step`, `step_name`, `area` | int, string, string | 측정 단계 |
| `tool` | string | 측정 장비 |
| `item`, `unit` | string | 측정 항목: `cd_nm`(선폭), `overlay_nm`(정렬 오차), `thickness_nm`(두께), `defect_count`(결함 수, 단위 ea) |
| `value` | float 또는 int | 웨이퍼 대표값. 결함 수는 5지점의 합, 나머지는 5지점의 평균 |
| `site_values` | 숫자 5개 | 한 웨이퍼 안의 5지점 값 |
| `target`, `lsl`, `usl` | float 또는 null | 목표값, 하한, 상한. 결함 수는 하한이 없어 `lsl`이 null |
| `process_step`, `process_step_name`, `process_tool` | | 측정 직전에 거친 공정 단계와 장비. 어느 장비가 값을 밀어냈는지 찾을 때 쓴다 |
| `oos` | bool | 이 웨이퍼의 `value`가 규격을 벗어났는지 |

### 양과 판정

| 항목 | 값 |
|---|---|
| 양 | 하루 9,048건 = 측정 3,016회 × 웨이퍼 3장. 1건 평균 516바이트, 하루 약 4.7 MB |
| 규격 이탈 | 웨이퍼 100장(1.1%). lot 기준 56회(1.9%), 그중 41회는 3장 중 일부만 벗어남 |
| lot 판정 | 3장 중 **한 장이라도** 벗어나면 lot 이탈로 보고, 재작업 단계가 정해진 측정이면 되돌린다(`REWORK`, `reason=OOS`) |
| 같은 측정 묶기 | (`lot_id`, `step`, `event_time`)이 같은 기록 |

### 품질 규칙

검사기(`check_consumer.py`)가 확인한다: 필수 필드, key = `lot_id`, `wafer_id`가 `lot_id-W`로 시작하고 `slot`이 정수.
12/15 이전 기록에는 `wafer_id`가 없으므로(Kafka 보관 7일), `wafer_id`가 있을 때만 형식을 본다.
