"""토픽 검사 consumer: Kafka에 들어간 이벤트가 빠짐없이, 겹치지 않고, lot별 순서대로 있는지 확인한다.

검사 항목
  형식   필수 필드가 다 있는가
  유실   생성기가 붙인 일련번호 seq(세 토픽 통틀어 1, 2, 3, ...)에 빈 번호가 있는가
  중복   같은 seq(= 같은 event_id)가 두 번 들어왔는가. 같은 데이터를 다시 보내면 여기에 잡힌다
  순서   같은 key(lot/장비)의 이벤트가 한 파티션에 있고, 번호가 커지는 순서인가

offset은 자동으로 커밋하지 않고, 읽은 묶음을 처리한 뒤에 직접 커밋한다(at-least-once).
중간에 멈춰도 같은 --group 으로 다시 켜면 이어서 읽는다.
유실·중복·순서는 이번 실행에서 읽은 범위만 본다. 전체를 검사하려면 새 --group 으로 돌린다.

예)
  docker compose run --rm checker                           # 처음부터 지금 끝까지 읽고 검사
  docker compose run --rm checker --run 20261212T120000     # 생성기 실행 한 번만 검사
  docker compose run --rm checker --group demo --max 20000  # 2만 건만 읽고 멈춤. 다시 돌리면 이어서
"""
import argparse
import json
import re
import sys
import time
import uuid
from collections import defaultdict

from confluent_kafka import Consumer, KafkaException, TopicPartition

KEY_FIELD = {"fab.lot-events": "lot_id", "fab.measurements": "lot_id", "fab.tool-status": "tool"}
REQUIRED = {
    "fab.lot-events": ("event_id", "event_type", "event_time", "lot_id", "product"),
    "fab.measurements": ("event_id", "event_time", "lot_id", "step", "item", "value", "oos", "process_tool"),
    "fab.tool-status": ("event_id", "event_time", "tool", "status"),
}
SEQ = re.compile(r"^(?:(?P<run>[0-9T]+)-)?[lmt](?P<no>\d+)$")           # 예: 20261212T120000-l0000000001
OLD = "(실행 표시 없음)"                                                 # 12/12 이전 형식


class Check:
    def __init__(self):
        self.count = defaultdict(int)              # 토픽 -> 건수
        self.bad = 0
        self.seen = defaultdict(set)               # 실행 -> 이벤트 번호들
        self.dup = defaultdict(int)
        self.key_parts = defaultdict(set)          # (토픽, key) -> 파티션들
        self.last_no = {}                          # (실행, 토픽, key) -> 마지막 번호
        self.disorder = defaultdict(int)

    def add(self, msg, only_run):
        topic = msg.topic()
        key = (msg.key() or b"").decode("utf-8")
        try:
            v = json.loads(msg.value())
            m = SEQ.match(v.get("seq") or v["event_id"])             # 12/15 이전에는 event_id가 seq 형식
            ok = m and all(f in v for f in REQUIRED[topic]) and v[KEY_FIELD[topic]] == key
            if ok and topic == "fab.measurements" and "wafer_id" in v:     # 12/15부터: 웨이퍼 한 장 = 한 건
                ok = str(v["wafer_id"]).startswith(v["lot_id"] + "-W") and isinstance(v.get("slot"), int)
        except (ValueError, KeyError, TypeError):
            ok = False
        if not ok:
            self.bad += 1
            return
        run, no = m["run"] or OLD, int(m["no"])
        if only_run and run != only_run:
            return
        self.count[topic] += 1
        self.key_parts[(topic, key)].add(msg.partition())
        if no in self.seen[run]:
            self.dup[run] += 1
            return
        self.seen[run].add(no)
        if no < self.last_no.get((run, topic, key), 0):
            self.disorder[run] += 1
        self.last_no[(run, topic, key)] = no

    def report(self, whole):
        for t in KEY_FIELD:
            print(f"  {t:<18}{self.count[t]:>8,}건")
        split = sum(len(p) > 1 for p in self.key_parts.values())
        print(f"형식이 틀린 메시지 {self.bad}건, 두 파티션 이상에 흩어진 key {split}개 / {len(self.key_parts):,}개")
        fail = self.bad + split
        for run in sorted(self.seen):
            s = self.seen[run]
            lost = max(s) - len(s)
            text = f"유실 {lost}" if whole else "유실 (일부만 읽어 판정 안 함)"
            print(f"실행 {run}: {len(s):,}건 | {text} | 중복 {self.dup[run]} | 순서 어긋남 {self.disorder[run]}")
            fail += (lost if whole else 0) + self.dup[run] + self.disorder[run]
        return fail


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--kafka", default="localhost:9092,localhost:9093,localhost:9094")
    ap.add_argument("--group", default=None, help="consumer group. 안 주면 새 이름이라 처음부터 읽는다")
    ap.add_argument("--run", default=None, help="생성기 실행 하나만 검사 (seq 앞부분)")
    ap.add_argument("--max", type=int, default=0, help="이만큼 읽고 멈춤. 0이면 끝까지")
    a = ap.parse_args()

    group = a.group or f"check-{uuid.uuid4().hex[:8]}"
    c = Consumer({"bootstrap.servers": a.kafka, "group.id": group,
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    # 시작할 때의 끝 위치를 적어 두고 거기까지만 읽는다 (생성기가 계속 보내고 있어도 끝나도록)
    parts = [TopicPartition(t, p) for t in KEY_FIELD for p in c.list_topics(t, timeout=15).topics[t].partitions]
    start, end = {}, {}
    for tp in c.committed(parts, timeout=15):
        low, high = c.get_watermark_offsets(tp, timeout=15)
        start[(tp.topic, tp.partition)] = max(tp.offset, low) if tp.offset >= 0 else low
        end[(tp.topic, tp.partition)] = high
    todo = {k for k in end if start[k] < end[k]}
    resumed = any(tp.offset >= 0 for tp in c.committed(parts, timeout=15))
    print(f"group {group}: {'이어서' if resumed else '처음부터'}, 읽을 메시지 {sum(end[k] - start[k] for k in end):,}건")

    c.subscribe(list(KEY_FIELD))
    chk, n, t0, last = Check(), 0, time.time(), time.time()
    try:
        while todo and not (a.max and n >= a.max):
            msgs = c.consume(min(1000, a.max - n) if a.max else 1000, timeout=1.0)
            for m in msgs:
                if m.error():
                    raise KafkaException(m.error())
                chk.add(m, a.run)
                k = (m.topic(), m.partition())
                if m.offset() + 1 >= end[k]:
                    todo.discard(k)
            if msgs:
                n += len(msgs)
                last = time.time()
                c.commit(asynchronous=False)          # 처리한 뒤에 커밋
            elif time.time() - last > 60:
                sys.exit("60초 동안 메시지가 오지 않아 멈춥니다. 브로커 상태를 확인하세요.")
    finally:
        c.close()
    print(f"읽은 메시지 {n:,}건, {time.time() - t0:.1f}초")
    fail = chk.report(whole=not todo and not resumed)
    print("결과: 이상 없음" if fail == 0 else f"결과: 문제 {fail}건")
    sys.exit(1 if fail else 0)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
