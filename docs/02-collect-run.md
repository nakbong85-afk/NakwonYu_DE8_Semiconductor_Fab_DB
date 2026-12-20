# 2차시: 데이터 수집 실행 기록 (2026-12-12)

[README로 돌아가기](../README.md)


lot 이벤트(`fab.lot-events`) 한 종류를 생성기가 만들어 Kafka로 보내고, 수집기가 읽어 로컬 파일로 저장한다.
필드와 품질 규칙은 **[데이터 명세서](data-spec.md)**에 있다.

| 항목 | 내용 |
|---|---|
| 실행 환경 | Docker Desktop(Compose v2). 시험한 곳: Windows 11. Python 3.11과 라이브러리는 이미지 안에 있어 따로 설치하지 않는다 |
| 코드 | 생성 [`generator/fab_sim.py`](../generator/fab_sim.py), 수집 [`consumer/collect.py`](../consumer/collect.py) |
| 저장 위치 | `storage/raw/fab.lot-events/p<파티션>/<첫 offset>-<끝 offset>.jsonl` |
| 거절한 것 | `storage/rejected/` 아래 같은 구조. 이유와 원문 |
| 로그 | `storage/logs/collect.log` |
| 저장된 샘플 | [`sample/collected.lot-events.sample.jsonl`](../sample/collected.lot-events.sample.jsonl) (6건, 이벤트 종류별) |

```bash
docker compose --profile tools build                       # 1. 이미지 만들기 (처음 한 번, 코드를 고쳤을 때)
docker compose up -d                                       # 2. Kafka 켜기
docker compose logs -f kafka-init                          #    토픽 3개가 만들어지면 저절로 끝난다
docker compose run --rm generator --speed 0 --days 1       # 3. 팹 하루치를 만들어 Kafka로
docker compose run --rm collector                          # 4. 지금 끝까지 받아 저장하고 멈춤
docker compose run --rm collector --follow                 #    또는 계속 받기 (1분마다 저장, Ctrl+C로 멈춤)
```

## 실행 로그 (2026-12-12)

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

## 멈췄다 다시 켜면 이어서 받는다

- 어디까지 받았는지를 **저장된 파일 이름**(끝 offset)에서 읽는다. 저장과 위치 기록이 한 번에 끝나므로 둘이 어긋나지 않는다.
- 파일은 임시 이름으로 다 쓴 뒤 이름을 바꾼다. 쓰다가 죽으면 그 묶음만 다시 받는다.
- 위처럼 강제 종료한 뒤 저장된 121,290건을 확인했다: 빠진 offset 0, 겹친 offset 0, 중복 `event_id` 0.
- 품질 규칙 시험: 시험용 토픽에 정상 18건과 잘못된 15건을 넣었다 → 저장 18, 거절 15.
