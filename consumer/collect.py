"""수집기: Kafka 토픽(기본 fab.lot-events, --topic fab.tool-status)을 읽어 로컬 JSONL 파일로 저장한다.

  저장  storage/raw/<토픽>/p<파티션>/<첫 offset>-<끝 offset>.jsonl        품질 규칙을 지킨 메시지
  거절  storage/rejected/<토픽>/p<파티션>/<첫 offset>-<끝 offset>.jsonl   어긴 메시지. 이유와 원문을 남긴다
  로그  storage/logs/collect.log                                         실행마다 저장·실패 건수, 걸린 시간

멈췄다 다시 켜면 이어서 받는다. 어디까지 받았는지는 저장된 파일 이름(끝 offset)에서 읽는다.
파일은 임시 이름(.tmp)으로 다 쓴 뒤 이름을 바꾸므로, 쓰다가 죽으면 그 묶음을 처음부터 다시 받는다.

예)
  docker compose run --rm collector                              # 지금 끝까지 받고 멈춤
  docker compose run --rm collector --follow                     # 계속 받음. Ctrl+C로 멈춤
  docker compose run --rm collector --since 2026-12-12T11:00     # 처음 한 번: 이 시각 뒤에 들어온 것부터
"""
import argparse
import json
import os
import re
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaException, TopicPartition

KST = timezone(timedelta(hours=9))
FILE = re.compile(r"^(\d{12})-(\d{12})\.jsonl$")
LOT = r"L(\d{8}T\d{6}(-\d+)?|\d{7})"                                  # L20261208T003441(-2) · 12/20 이전 L0001658
EVENT_ID = re.compile(rf"^{LOT}-[A-Z_]+(-\d+)?-\d{{8}}T\d{{9}}$")    # L20261208T003441-TRACK_OUT-286-20261208T140534485
OLD_EVENT_ID = re.compile(r"^\d{8}T\d{6}-l\d{10}$")                   # 12/15 이전 형식 (Kafka에 7일 남음)
LOT_ID = re.compile(rf"^{LOT}$")

COMMON = {"event_id": str, "event_type": str, "event_time": str, "lot_id": str, "product": str,
          "lot_type": str, "priority": int, "wafers": int}
STEP = {"step": int, "step_name": str, "area": str, "toolgroup": str}
NUM = (int, float)
REQUIRED = {                                  # event_type -> 공통 필드에 더해 꼭 있어야 하는 필드
    "RELEASE": {"route_steps": int, "due_time": str},
    "TRACK_IN": {**STEP, "tool": str, "queue_min": NUM},
    "TRACK_OUT": {**STEP, "tool": str, "process_min": NUM},
    "REWORK": {**STEP, "rework_to_step": int, "reason": str, "count": int},
    "SHIP": {"cycle_time_hr": NUM, "late": bool},
}


TOOL = {"event_id": str, "event_time": str, "tool": str, "toolgroup": str, "area": str, "status": str, "reason": str}


def check_tool(raw):
    """fab.tool-status: 장비 고장(DOWN)·복구(UP). (메시지, None) 또는 (None, 어긴 이유)."""
    try:
        v = json.loads(raw)
    except (ValueError, TypeError):
        return None, "JSON이 아님"
    if not isinstance(v, dict):
        return None, "JSON 객체가 아님"
    for name, typ in TOOL.items():
        if not isinstance(v.get(name), typ):
            return None, f"필수 필드 없음 또는 타입이 다름: {name}={v.get(name)!r}"
    if v["status"] not in ("DOWN", "UP"):
        return None, f"모르는 status: {v['status']!r}"
    try:
        if datetime.fromisoformat(v["event_time"]).tzinfo is None:
            return None, f"event_time에 시간대 없음: {v['event_time']!r}"
    except ValueError:
        return None, f"event_time 형식: {v['event_time']!r}"
    t = re.sub(r"[-:.]", "", v["event_time"][:23])
    if v["event_id"] != f"{v['tool']}-{v['status']}-{t}":
        return None, f"event_id가 내용과 다름: {v['event_id']!r}"
    d = v.get("down_min")
    if v["status"] == "UP" and (not isinstance(d, NUM) or isinstance(d, bool) or d < 0):
        return None, f"down_min(멈춘 시간, 0 이상): {d!r}"
    return v, None


def check(raw):
    """fab.lot-events. (메시지, None) 또는 (None, 어긴 이유). 규칙 설명은 docs/data-spec.md 4절."""
    try:
        v = json.loads(raw)
    except (ValueError, TypeError):
        return None, "JSON이 아님"
    if not isinstance(v, dict):
        return None, "JSON 객체가 아님"
    if not isinstance(v.get("event_type"), str) or v["event_type"] not in REQUIRED:
        return None, f"모르는 event_type: {v.get('event_type')!r}"
    for name, typ in {**COMMON, **REQUIRED[v["event_type"]]}.items():
        x = v.get(name)
        if x is None:
            return None, f"필수 필드 없음: {name}"
        if not isinstance(x, typ) or (typ is not bool and isinstance(x, bool)):
            return None, f"타입이 다름: {name}={x!r}"
    eid = v["event_id"]
    if not (OLD_EVENT_ID.match(eid) or (EVENT_ID.match(eid) and eid.startswith(f"{v['lot_id']}-{v['event_type']}-"))):
        return None, f"event_id 형식: {eid!r}"
    if not LOT_ID.match(v["lot_id"]):
        return None, f"lot_id 형식: {v['lot_id']!r}"
    try:
        if datetime.fromisoformat(v["event_time"]).tzinfo is None:
            return None, f"event_time에 시간대 없음: {v['event_time']!r}"
    except ValueError:
        return None, f"event_time 형식: {v['event_time']!r}"
    if not 1 <= v["wafers"] <= 25:
        return None, f"wafers 범위(1~25): {v['wafers']}"
    for name, low in (("step", 1), ("queue_min", 0), ("process_min", 0), ("cycle_time_hr", 0)):
        if name in v and not v[name] >= low:
            return None, f"{name} 범위({low} 이상): {v[name]}"
    q = v.get("qtime")
    if q is not None:
        ok = isinstance(q, dict) and isinstance(q.get("to_step"), int) and isinstance(q.get("limit_min"), NUM)
        if not ok or q["to_step"] <= v["step"] or q["limit_min"] <= 0:
            return None, f"qtime: {q!r}"
    return v, None


CHECKS = {"fab.lot-events": check, "fab.tool-status": check_tool}


class Store:
    """파티션 하나의 묶음을 모았다가 파일로 쓴다."""

    def __init__(self, root, topic, part):
        self.check = CHECKS[topic]
        self.dirs = {k: os.path.join(root, k, topic, f"p{part}") for k in ("raw", "rejected")}
        for d in self.dirs.values():
            os.makedirs(d, exist_ok=True)
        # raw 파일은 묶음마다 꼭 하나 생긴다(모두 거절됐으면 빈 파일) → 이름만 보면 어디까지 받았는지 안다
        ends = [int(m[2]) for m in map(FILE.match, os.listdir(self.dirs["raw"])) if m]
        self.next = max(ends) + 1 if ends else None
        self.clear()

    def clear(self):
        self.good, self.bad, self.first, self.last = [], [], None, None

    def add(self, msg):
        off = msg.offset()
        self.first = off if self.first is None else self.first
        self.last = off
        v, why = self.check(msg.value())
        if why is None:
            t = datetime.fromtimestamp(msg.timestamp()[1] / 1000, KST).isoformat(timespec="milliseconds")
            v.update(kafka_partition=msg.partition(), kafka_offset=off, kafka_time=t)
            self.good.append(v)
        else:
            raw = (msg.value() or b"").decode("utf-8", "replace")
            self.bad.append({"reason": why, "kafka_partition": msg.partition(), "kafka_offset": off, "raw": raw})

    def flush(self):
        if self.first is None:
            return 0, 0
        name = f"{self.first:012d}-{self.last:012d}.jsonl"
        if self.bad:                                        # 거절을 먼저: raw 파일이 생기면 그 묶음은 끝난 것
            self.write(os.path.join(self.dirs["rejected"], name), self.bad)
        self.write(os.path.join(self.dirs["raw"], name), self.good)
        n = len(self.good), len(self.bad)
        self.next = self.last + 1
        self.clear()
        return n

    @staticmethod
    def write(path, rows):
        with open(path + ".tmp", "w", encoding="utf-8", newline="\n") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(path + ".tmp", path)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--kafka", default="localhost:9092,localhost:9093,localhost:9094")
    ap.add_argument("--topic", default="fab.lot-events", choices=sorted(CHECKS))
    ap.add_argument("--storage", default="storage")
    ap.add_argument("--follow", action="store_true", help="끝까지 받은 뒤에도 새 메시지를 계속 기다린다")
    ap.add_argument("--since", default=None, help="저장된 파일이 없는 파티션은 이 시각(KST) 뒤에 들어온 것부터 받는다")
    ap.add_argument("--batch", type=int, default=5000, help="파티션마다 이만큼 모이면 파일로 쓴다")
    ap.add_argument("--flush-sec", type=float, default=60, help="--follow: 덜 모였어도 이 간격으로 쓴다")
    a = ap.parse_args()

    os.makedirs(os.path.join(a.storage, "logs"), exist_ok=True)
    log_file = open(os.path.join(a.storage, "logs", "collect.log"), "a", encoding="utf-8", newline="\n")

    def log(text):
        line = f"{datetime.now(KST):%Y-%m-%d %H:%M:%S} {text}"
        print(line, flush=True)
        log_file.write(line + "\n")
        log_file.flush()

    stop = []
    for s in (signal.SIGINT, signal.SIGTERM):               # Ctrl+C, docker stop: 모은 것을 쓰고 끝낸다
        signal.signal(s, lambda *_: stop.append(1))

    t0 = time.time()
    # group은 쓰지 않는다(위치는 파일 이름이 기억). group.id는 라이브러리가 요구해서 넣는다
    c = Consumer({"bootstrap.servers": a.kafka, "group.id": "collector", "enable.auto.commit": False,
                  "auto.offset.reset": "error"})
    meta = c.list_topics(a.topic, timeout=15).topics[a.topic]
    if meta.error:
        sys.exit(f"토픽을 읽을 수 없음: {meta.error}")
    parts = sorted(meta.partitions)
    stores = {p: Store(a.storage, a.topic, p) for p in parts}
    since = {}
    if a.since:
        dt = datetime.fromisoformat(a.since)
        ms = int((dt if dt.tzinfo else dt.replace(tzinfo=KST)).timestamp() * 1000)
        since = {tp.partition: tp.offset for tp in c.offsets_for_times([TopicPartition(a.topic, p, ms) for p in parts], 15)}

    end, begin, missed = {}, {}, 0
    for p in parts:
        low, high = c.get_watermark_offsets(TopicPartition(a.topic, p), timeout=15)
        pos = stores[p].next
        if pos is None:
            pos = since.get(p, low)
            pos = high if pos < 0 else pos                  # 그 시각 뒤에 들어온 것이 아직 없음
        elif pos > high:
            sys.exit(f"파티션 {p}: 저장된 위치({pos})가 토픽 끝({high})보다 뒤입니다. 토픽을 새로 만들었다면 "
                     f"{a.storage} 폴더를 다른 이름으로 옮기고 다시 실행하세요.")
        elif pos < low:                                     # 멈춘 사이 보관 기간(7일)이 지나 지워진 구간
            missed += low - pos
            pos = low
        begin[p], end[p] = pos, high
    resumed = any(s.next is not None for s in stores.values())
    log(f"시작 토픽={a.topic} {'이어서' if resumed else '처음'} 받을 메시지={sum(end[p] - begin[p] for p in parts)}"
        + (f" 보관 기간이 지나 놓친 메시지={missed}" if missed else ""))

    c.assign([TopicPartition(a.topic, p, begin[p]) for p in parts])
    todo = {p for p in parts if begin[p] < end[p]}
    saved = failed = 0
    last_flush = last_msg = time.time()

    def flush(which):
        nonlocal saved, failed
        for p in which:
            g, b = stores[p].flush()
            saved, failed = saved + g, failed + b

    result = "완료"
    try:
        while not stop and (a.follow or todo):
            for m in c.consume(1000, timeout=1.0):
                if m.error():
                    raise KafkaException(m.error())
                last_msg = time.time()
                p = m.partition()
                if not a.follow and m.offset() >= end[p]:
                    continue                                # 시작할 때의 끝까지만
                stores[p].add(m)
                if len(stores[p].good) + len(stores[p].bad) >= a.batch:
                    flush([p])
                if m.offset() + 1 >= end[p]:
                    todo.discard(p)
            if a.follow and time.time() - last_flush >= a.flush_sec:
                before = saved + failed
                flush(parts)
                last_flush = time.time()
                if saved + failed > before:
                    log(f"받는 중 저장={saved} 실패={failed}")
            if todo and time.time() - last_msg > 60:
                raise RuntimeError("60초 동안 메시지가 오지 않음")
        if stop:
            result = "중지"
    except (KafkaException, RuntimeError) as e:
        result = f"오류({e})"
    finally:
        flush(parts)                                        # 여기까지 받은 것은 남긴다
        c.close()
        log(f"끝 토픽={a.topic} 결과={result} 저장={saved} 실패={failed} 소요={time.time() - t0:.1f}초")
        log_file.close()
    sys.exit(1 if result.startswith("오류") else 0)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
