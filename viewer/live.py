"""실시간 화면: Kafka의 세 토픽을 읽어 지금 팹의 상태를 브라우저에 보여 준다.

  docker compose --profile live up -d --build      # 생성기 + 수집기 + 이 화면
  http://localhost:8086

읽기만 한다. Kafka에 쓰지 않고, 수집기가 저장한 폴더는 파일 이름만 본다(어디까지 저장했는지).
Q-time과 대기 시간은 화면용 간이 계산이다. 정식 계산과 저장은 Spark(4회차)가 맡는다.
"""
import argparse
import json
import os
import re
import threading
import time
from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from confluent_kafka import Consumer, KafkaException, TopicPartition

LOT, MET, TOOL = "fab.lot-events", "fab.measurements", "fab.tool-status"
TOPICS = (LOT, MET, TOOL)
FILE = re.compile(r"^(\d{12})-(\d{12})\.jsonl$")
LOOKBACK = 6 * 3600             # 화면을 다시 켰을 때 이만큼 앞에서부터 읽어 상태를 되살린다
QUEUE_WINDOW = timedelta(hours=2)
AREAS = ["Litho", "Litho_Met", "Dry_Etch", "Wet_Etch", "Diffusion", "Dielectric", "TF", "TF_Met",
         "Implant", "Planar", "Def_Met"]


def when(v):
    return datetime.fromisoformat(v["event_time"])


class State:
    """한 번의 생성기 실행(run)에 대한 상태. 새 실행의 기록이 오면 처음부터 다시 만든다."""

    def __init__(self, model):
        self.lock = threading.Lock()
        self.tools = []                                       # (이름, 구역). Delay_*는 장비가 아니라 정해진 대기라 뺀다
        for area in AREAS:
            for name, g in model["toolgroups"].items():
                if g["area"] == area:
                    self.tools += [(f"{name}-{i + 1:02d}", area) for i in range(g["tools"])]
        self.known = {name for name, _ in self.tools}
        self.arrivals = deque()                               # 최근 메시지가 Kafka에 들어온 시각
        self.pipe = {"brokers": None, "lag": None, "rejected": 0}
        self.lag_hist = deque(maxlen=150)
        self.last_msg = 0.0
        self.reset("")

    def reset(self, run):
        self.run = run
        self.now = None
        self.count = Counter()
        self.kinds = Counter()
        self.busy = defaultdict(dict)                         # 장비 -> {lot: TRACK_IN 기록}
        self.down = {}                                        # 장비 -> 고장 시각
        self.queue = defaultdict(deque)                       # 구역 -> (시각, 대기 분)
        self.waits = {}                                       # (lot, 다음 단계) -> Q-time 대기
        self.late = 0
        self.oos = 0
        self.news = deque(maxlen=40)
        self.latest = None

    def add(self, topic, v, kafka_ms):
        run = (v.get("seq") or v["event_id"]).rsplit("-", 1)[0]      # 생성기 실행 이름 (12/15 이전에는 event_id 앞부분)
        with self.lock:
            if run < self.run:
                return                                        # 지난 실행의 기록
            if run > self.run:
                self.reset(run)
            t = when(v)
            self.now = max(self.now, t) if self.now else t
            self.count[topic] += 1
            self.last_msg = max(self.last_msg, kafka_ms / 1000)
            self.arrivals.append(kafka_ms / 1000)
            {LOT: self.on_lot, MET: self.on_met, TOOL: self.on_tool}[topic](v, t)

    def on_lot(self, v, t):
        kind, lot = v["event_type"], v["lot_id"]
        self.kinds[kind] += 1
        if kind == "TRACK_IN":
            if v["tool"] in self.known:
                self.busy[v["tool"]][lot] = v
                self.queue[v["area"]].append((t, v["queue_min"]))
            for key in [k for k in self.waits if k[0] == lot and k[1] <= v["step"]]:
                w = self.waits.pop(key)
                over = (t - w["since"]).total_seconds() / 60 - w["limit"]
                if over > 0 and key[1] == v["step"]:
                    self.late += 1
                    self.news.appendleft((t, "qtime", f"{lot} {v['step_name']} 시작이 Q-time 한도를 {over:.0f}분 넘김"))
            self.latest = v
        elif kind == "TRACK_OUT":
            self.busy[v["tool"]].pop(lot, None)
            q = v.get("qtime")
            if q:
                self.waits[lot, q["to_step"]] = {"since": t, "limit": q["limit_min"], "from": v["step"],
                                                 "from_name": v["step_name"], "to_name": q["to_step_name"]}
            self.latest = v
        elif kind == "REWORK":                                # 되돌아가면 그 뒤 단계에서 시작된 한도는 무효
            for key in [k for k, w in self.waits.items() if k[0] == lot and w["from"] >= v["rework_to_step"]]:
                del self.waits[key]
            why = "규격 이탈" if v["reason"] == "OOS" else "모델의 재작업 확률"
            self.news.appendleft((t, "rework", f"{lot} 재작업({why}): {v['step']}번에서 {v['rework_to_step']}번으로"))
        elif kind == "RELEASE":
            self.news.appendleft((t, "release", f"{lot} 투입: {v['product']}, {v['route_steps']}단계"))
        elif kind == "SHIP":
            for key in [k for k in self.waits if k[0] == lot]:
                del self.waits[key]
            self.news.appendleft((t, "ship", f"{lot} 출하: {v['product']}, {v['cycle_time_hr'] / 24:.1f}일 걸림"
                                  + (", 납기 넘김" if v["late"] else "")))

    def on_met(self, v, t):
        if v["oos"]:
            self.oos += 1
            self.news.appendleft((t, "oos", f"{v.get('wafer_id') or v['lot_id']} 측정값 규격 이탈: {v['item']} {v['value']} {v['unit']}"))

    def on_tool(self, v, t):
        if v["status"] == "DOWN":
            self.down[v["tool"]] = t
            self.news.appendleft((t, "down", f"{v['tool']} 고장"))
        else:
            self.down.pop(v["tool"], None)
            self.news.appendleft((t, "up", f"{v['tool']} 복구 ({v['down_min'] / 60:.1f}시간 만에)"))

    def code(self, name):
        return "2" if name in self.down else "1" if self.busy.get(name) else "0"

    def view(self):
        wall = time.time()
        with self.lock:
            while self.arrivals and self.arrivals[0] < wall - 10:
                self.arrivals.popleft()
            out = {"run": self.run, "pipe": dict(self.pipe), "lag_hist": list(self.lag_hist),
                   "rate": round(len(self.arrivals) / 10, 1), "quiet": round(wall - self.last_msg)}
            if not self.now:
                return out
            queue = []
            for area in AREAS:
                d = self.queue[area]
                while d and d[0][0] < self.now - QUEUE_WINDOW:
                    d.popleft()
                queue.append([area, round(sum(x for _, x in d) / len(d), 1) if d else None, len(d)])
            waits = []
            for (lot, _), w in self.waits.items():
                used = (self.now - w["since"]).total_seconds() / 60
                waits.append({"lot": lot, "from": w["from_name"], "to": w["to_name"], "used": round(used),
                              "limit": round(w["limit"]), "left": round(w["limit"] - used)})
            waits.sort(key=lambda w: w["left"])
            overdue = sum(w["left"] < 0 for w in waits)
            lag = self.pipe["lag"]
            states = "".join(self.code(n) for n, _ in self.tools)
            out.update({
                "now": self.now.isoformat(timespec="seconds"), "count": dict(self.count), "kinds": dict(self.kinds),
                "total": sum(self.count.values()), "saved": None if lag is None else max(0, self.count[LOT] - lag),
                "tools": states, "n_down": states.count("2"), "n_busy": states.count("1"),
                "late": self.late + overdue, "waiting": len(waits), "waits": waits[:8], "oos": self.oos,
                "queue": queue, "latest": self.latest,
                "news": [[t.isoformat(timespec="seconds"), k, x] for t, k, x in list(self.news)[:12]]})
            return out

    def tool(self, i):
        with self.lock:
            name, area = self.tools[i]
            lots = [{"lot": v["lot_id"], "product": v["product"], "step": v["step_name"],
                     "min": round((self.now - when(v)).total_seconds() / 60)} for v in self.busy.get(name, {}).values()]
            d = self.down.get(name)
            return {"tool": name, "area": area, "code": self.code(name), "lots": lots,
                    "down_min": round((self.now - d).total_seconds() / 60) if d else None}


def connect(kafka):
    c = Consumer({"bootstrap.servers": kafka, "group.id": "viewer", "enable.auto.commit": False,
                  "auto.offset.reset": "latest"})
    while True:                                               # Kafka가 켜지고 토픽이 생길 때까지 기다린다
        try:
            topics = c.list_topics(timeout=10).topics
            if all(t in topics and topics[t].partitions for t in TOPICS):
                break
        except KafkaException as e:
            print("Kafka를 기다리는 중:", e, flush=True)
        time.sleep(2)
    ms = int((time.time() - LOOKBACK) * 1000)
    ask = [TopicPartition(t, p, ms) for t in TOPICS for p in topics[t].partitions]
    c.assign(c.offsets_for_times(ask, 15))                    # 그 뒤로 온 것이 없으면 -1 = 끝에서부터
    return c


def consume(c, state):
    while True:
        for m in c.consume(500, timeout=0.5):
            if m.error():
                print("Kafka:", m.error(), flush=True)        # 브로커가 돌아오면 라이브러리가 다시 붙는다
                continue
            try:
                state.add(m.topic(), json.loads(m.value()), m.timestamp()[1])
            except (ValueError, KeyError, TypeError) as e:    # 잘못된 기록은 화면에서 건너뛴다(수집기가 따로 떼어 둔다)
                print("건너뜀:", m.topic(), m.partition(), m.offset(), repr(e), flush=True)


def watch(kafka, storage, state):
    """2초마다: 살아 있는 브로커 수, 토픽의 끝, 수집기가 저장한 위치."""
    c = Consumer({"bootstrap.servers": kafka, "group.id": "viewer"})
    raw, bad = (os.path.join(storage, d, LOT) for d in ("raw", "rejected"))
    while True:
        try:
            meta = c.list_topics(timeout=5)
            lag = 0
            for p in meta.topics[LOT].partitions if LOT in meta.topics else ():
                low, high = c.get_watermark_offsets(TopicPartition(LOT, p), timeout=5)
                ends = [int(m[2]) for m in map(FILE.match, ls(os.path.join(raw, f"p{p}"))) if m]
                lag += max(0, high - max(max(ends) + 1 if ends else low, low))
            n_bad = sum(len(ls(os.path.join(bad, d))) for d in ls(bad))
            with state.lock:
                state.pipe = {"brokers": len(meta.brokers), "lag": lag, "rejected": n_bad}
                state.lag_hist.append([round(time.time()), lag])
        except KafkaException as e:
            print("Kafka 상태 확인 실패:", e, flush=True)
            with state.lock:
                state.pipe["brokers"] = None
        time.sleep(2)


def ls(path):
    try:
        return os.listdir(path)
    except FileNotFoundError:
        return []


def handler(state, page):
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            u = urlparse(self.path)
            if u.path == "/":
                with open(page, "rb") as f:
                    return self.reply(f.read(), "text/html; charset=utf-8")
            if u.path == "/state":
                return self.json(state.view())
            if u.path == "/layout":
                return self.json(state.tools)
            if u.path == "/tool":
                i = parse_qs(u.query).get("i", [""])[0]
                if i.isdigit() and int(i) < len(state.tools) and state.now:
                    return self.json(state.tool(int(i)))
            self.send_error(404)

        def json(self, obj):
            self.reply(json.dumps(obj, ensure_ascii=False).encode(), "application/json; charset=utf-8")

        def reply(self, body, kind):
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass
    return H


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--kafka", default="localhost:9092,localhost:9093,localhost:9094")
    ap.add_argument("--model", default=os.path.join(here, "..", "model", "lvhm.json"))
    ap.add_argument("--storage", default="storage")
    ap.add_argument("--port", type=int, default=8086)
    a = ap.parse_args()
    with open(a.model, encoding="utf-8") as f:
        state = State(json.load(f))

    def run(fn):                                              # 읽는 쪽이 죽으면 멈춘 화면만 남지 않게 함께 끝낸다
        try:
            fn()
        except Exception as e:
            print("끝냄:", repr(e), flush=True)
        os._exit(1)

    threading.Thread(target=run, args=(lambda: consume(connect(a.kafka), state),), daemon=True).start()
    threading.Thread(target=run, args=(lambda: watch(a.kafka, a.storage, state),), daemon=True).start()
    print(f"화면: http://localhost:{a.port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", a.port), handler(state, os.path.join(here, "index.html"))).serve_forever()


if __name__ == "__main__":
    main()
