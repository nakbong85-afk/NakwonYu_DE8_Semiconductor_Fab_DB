"""가상 반도체 팹 이벤트 생성기 (SMT2020 규칙 기반 이산 사건 시뮬레이션).

SMT2020의 제품별 공정 순서(route)대로 lot을 장비 그룹에 줄 세우고 처리하면서,
일이 일어날 때마다 이벤트를 만든다. 엑셀 파일은 "규칙"이고, 이 프로그램이 돌 때마다
새 "기록"이 생긴다.

토픽(=출력 이름) 3개
  fab.lot-events    lot 투입(RELEASE), 장비 투입(TRACK_IN), 처리 끝(TRACK_OUT), 재작업(REWORK), 출하(SHIP)
  fab.measurements  측정 단계에서 나온 측정값. 웨이퍼 한 장 = 기록 한 건
                    (SMT2020에 없음 → 이 프로그램이 만든 가상 값)
  fab.tool-status   장비 고장(DOWN) / 복구(UP)

예)
  python fab_sim.py --warmup-days 60 --days 1 --speed 0 --out ../out/run1      # 하루치를 최대 속도로 파일에
  python fab_sim.py --warmup-days 60 --speed 60 --kafka localhost:9092          # 실제 1초 = 팹 1분

v1에서 단순화한 것: 정기 정비(PM), 셋업 시간, 장비 전용(dedication), 장비 로딩 시간은 넣지 않았다.
"""
import argparse
import heapq
import json
import math
import os
import random
import sys
import time
import zlib
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
TRANSPORT = (5.0, 10.0)          # 장비 사이 이동 시간(분) — SMT2020 Transport 시트: 7.5 ± 2.5
BATCH_TIMEOUT = 120.0            # 배치 장비: 최소 장 수를 못 채워도 가장 오래 기다린 lot이 이만큼 기다리면 출발
MAX_REWORK = 2                   # 같은 측정 단계에서의 재작업 최대 횟수
SAMPLE_WAFERS = 3                # 측정 단계에서 lot마다 재는 웨이퍼 수 (처음·가운데·끝 슬롯)
SITES = 5                        # 웨이퍼 한 장에서 재는 지점 수
TOPICS = ("fab.lot-events", "fab.measurements", "fab.tool-status")


# ----------------------------------------------------------------------------- 이벤트 식별
def event_id(topic, v):
    """데이터 안의 값으로 만든 고유 번호. 같은 시드·같은 시작 시각으로 다시 만들면 같은 값이 나온다.
      lot 이동  lot + 종류 + 단계 + 시각    L20261120T025432-TRACK_OUT-286-20261208T140534485
      측정      웨이퍼 + 단계 + 시각        L20261120T025432-W13-286-20261208T140534485
      장비      장비 + 상태 + 시각          DE_BE_65-07-DOWN-20261208T000319296
    시각은 event_time을 밀리초까지 붙여 쓴 것(시간대는 늘 +09:00이라 뺀다)."""
    t = v["event_time"][:23].replace("-", "").replace(":", "").replace(".", "")
    if topic == "fab.lot-events":
        step = f"-{v['step']}" if "step" in v else ""
        return f"{v['lot_id']}-{v['event_type']}{step}-{t}"
    if topic == "fab.measurements":
        return f"{v['wafer_id']}-{v['step']}-{t}"
    return f"{v['tool']}-{v['status']}-{t}"


# ----------------------------------------------------------------------------- 출력
class JsonlSink:
    """토픽마다 JSONL 파일 하나."""

    def __init__(self, folder):
        os.makedirs(folder, exist_ok=True)
        self.files = {t: open(os.path.join(folder, t + ".jsonl"), "w", encoding="utf-8") for t in TOPICS}

    def send(self, topic, key, value):
        self.files[topic].write(json.dumps(value, ensure_ascii=False) + "\n")

    def close(self):
        for f in self.files.values():
            f.close()


class KafkaSink:
    """confluent-kafka 프로듀서. key = lot_id 또는 tool → 같은 lot/장비의 이벤트 순서가 파티션 안에서 지켜진다."""

    def __init__(self, bootstrap, acks="all"):
        from confluent_kafka import Producer          # 필요할 때만 import
        self.p = Producer({"bootstrap.servers": bootstrap, "acks": acks, "linger.ms": 20,
                           "enable.idempotence": acks == "all", "compression.type": "lz4"})
        self.errors = 0

    def _cb(self, err, msg):
        if err is not None:
            self.errors += 1

    def send(self, topic, key, value):
        while True:
            try:
                self.p.produce(topic, key=key, value=json.dumps(value, ensure_ascii=False), on_delivery=self._cb)
                break
            except BufferError:                       # 내부 버퍼가 차면 잠깐 비우고 다시
                self.p.poll(0.05)
        self.p.poll(0)

    def close(self):
        self.errors += self.p.flush(30)              # 30초 안에 못 보내고 남은 것도 실패로 센다


class NullSink:
    def send(self, topic, key, value):
        pass

    def close(self):
        pass


# ----------------------------------------------------------------------------- 팹 구성요소
class Tool:
    __slots__ = ("name", "tg", "area", "busy", "down", "fail_pending", "drift", "down_since")

    def __init__(self, name, tg, area):
        self.name, self.tg, self.area = name, tg, area
        self.busy = self.down = self.fail_pending = False
        self.drift = 0.0            # 이 장비가 처리한 lot의 측정값을 얼마나 밀어내는지 (σ 단위)
        self.down_since = None


class Lot:
    __slots__ = ("id", "product", "route", "lot_type", "priority", "wafers", "idx", "arrive_t",
                 "release_t", "due_t", "last_tool", "last_step", "reworks", "seq")

    def __init__(self, lot_id, rel, route, t, seq):
        self.id, self.product, self.route = lot_id, rel["product"], route
        self.lot_type, self.priority, self.wafers = rel["lot_type"], rel["priority"], rel["wafers"]
        self.idx, self.arrive_t, self.release_t = 0, t, t
        self.due_t = t + rel["due_min"]
        self.last_tool = self.last_step = None
        self.reworks = {}
        self.seq = seq


class Fab:
    def __init__(self, model, seed, release_scale, t_emit, start_dt, sink, speed, run_id):
        self.m = model
        self.rng = random.Random(seed)
        self.mrng = random.Random(seed * 1_000_003 + 7)   # 측정값 전용. 측정 방식을 바꿔도 공장 흐름(self.rng)은 그대로
        self.sink, self.speed = sink, speed
        self.run_id = run_id      # seq 앞부분. 유실·순서 검사용 일련번호를 실행끼리 구분한다
        self.t_emit, self.start_dt = t_emit, start_dt
        self.release_scale = release_scale
        self.events = []          # (시각, 순번, 종류, 내용)
        self.seq = 0
        self.t = 0.0
        self.n_lot = 0
        self.lot_ids = set()      # 이미 쓴 lot 번호 (같은 초에 두 lot이 나오면 -2를 붙이려고)
        self.emitted = {k: 0 for k in TOPICS}
        self.wip = {}             # lot_id -> Lot
        self.shipped = 0
        self.wall0 = None

        self.tgs = {}
        for name, g in model["toolgroups"].items():
            tools = [Tool(f"{name}-{i + 1:02d}", name, g["area"]) for i in range(g["tools"])]
            self.tgs[name] = {"tools": tools, "queue": [], "batch": g["batch"] is not None, "timer": False}
        self.tools = {t.name: t for g in self.tgs.values() for t in g["tools"]}

        for i, rel in enumerate(model["releases"]):
            first = self.rng.uniform(0, rel["interval_min"])            # 제품마다 첫 투입 시각을 흩어 놓음
            self.push(first, "release", i)
        for tool in self.tools.values():
            bd = model["breakdowns"].get(tool.area)
            if bd:
                self.push(self.rng.expovariate(1 / bd["mttf_min"]), "fail", tool.name)

    # -- 기본 도구
    def push(self, t, kind, data):
        self.seq += 1
        heapq.heappush(self.events, (t, self.seq, kind, data))

    def ts(self, t=None):
        return (self.start_dt + timedelta(minutes=self.t if t is None else t)).isoformat(timespec="milliseconds")

    def emit(self, topic, key, value):
        if self.t < self.t_emit:
            return
        self.emitted[topic] += 1
        value["event_id"] = event_id(topic, value)
        value["seq"] = f"{self.run_id}-{topic[4]}{sum(self.emitted.values()):010d}"
        self.sink.send(topic, key, value)

    def lot_base(self, lot, step=None):
        d = {"lot_id": lot.id, "product": lot.product, "lot_type": lot.lot_type,
             "priority": lot.priority, "wafers": lot.wafers}
        if step is not None:
            d.update({"step": step["step"], "step_name": step["name"], "area": step["area"], "toolgroup": step["tg"]})
        return d

    # -- 실행
    def run(self, until):
        stat_t = time.time()
        while self.events and self.events[0][0] <= until:
            t, _, kind, data = heapq.heappop(self.events)
            if t >= self.t_emit and self.speed > 0:
                if self.wall0 is None:
                    self.wall0 = time.time()
                wait = self.wall0 + (t - self.t_emit) * 60 / self.speed - time.time()
                if wait > 0:
                    time.sleep(wait)
            self.t = t
            getattr(self, "on_" + kind)(data)
            if time.time() - stat_t > 10:
                stat_t = time.time()
                self.report()

    def report(self):
        phase = "준비" if self.t < self.t_emit else "출력"
        print(f"[{phase}] 팹 시각 {self.ts()} | 재공 {len(self.wip)} lot | 출하 {self.shipped} | "
              f"보낸 이벤트 {self.emitted}", file=sys.stderr, flush=True)

    # -- 사건 처리
    def on_release(self, i):
        rel = self.m["releases"][i]
        for _ in range(rel["lots_per_release"]):
            self.n_lot += 1
            lot = Lot(self.new_lot_id(), rel, self.m["routes"][rel["route"]], self.t, self.n_lot)
            self.wip[lot.id] = lot
            self.emit("fab.lot-events", lot.id, {"event_type": "RELEASE", "event_time": self.ts(),
                                                  **self.lot_base(lot), "route_steps": len(lot.route),
                                                  "due_time": self.ts(lot.due_t)})
            lot.idx = -1
            self.advance(lot, transport=False)
        self.push(self.t + rel["interval_min"] / self.release_scale, "release", i)

    def new_lot_id(self):
        """lot 번호 = 투입된 팹 시각(초까지). 예: L20261208T003441
        생성기마다 1부터 세던 번호(L0001658)는 생성기를 여러 개 돌리면 겹쳐서 바꿨다.
        보낸 시각이 아니라 팹 시각이라, 같은 시드·같은 시작 시각으로 다시 만들면 같은 번호가 나온다."""
        base = "L" + (self.start_dt + timedelta(minutes=self.t)).strftime("%Y%m%dT%H%M%S")
        lot_id, n = base, 1
        while lot_id in self.lot_ids:            # 같은 초에 두 번째 lot: L20261208T003441-2
            n += 1
            lot_id = f"{base}-{n}"
        self.lot_ids.add(lot_id)
        return lot_id

    def advance(self, lot, transport=True):
        """다음 단계로. 샘플링 확률에 걸리지 않은 측정 단계는 건너뛴다."""
        route = lot.route
        lot.idx += 1
        while lot.idx < len(route) and self.rng.random() * 100 >= route[lot.idx]["sample_p"]:
            lot.idx += 1
        if lot.idx >= len(route):
            self.ship(lot)
            return
        delay = self.rng.uniform(*TRANSPORT) if transport else 0.0
        self.push(self.t + delay, "arrive", lot.id)

    def on_arrive(self, lot_id):
        lot = self.wip[lot_id]
        step = lot.route[lot.idx]
        lot.arrive_t = self.t
        g = self.tgs[step["tg"]]
        g["queue"].append(lot)
        self.dispatch(step["tg"])

    def dispatch(self, tg_name):
        g = self.tgs[tg_name]
        while g["queue"]:
            tool = next((x for x in g["tools"] if not x.busy and not x.down), None)
            if tool is None:
                return
            lots = self.pick_batch(g, tg_name) if g["batch"] else [self.pick_one(g)]
            if not lots:
                return
            self.start(tool, lots)

    def pick_one(self, g):
        best = min(g["queue"], key=lambda l: (-l.priority, l.arrive_t, l.seq))   # 우선순위 → 먼저 온 순
        g["queue"].remove(best)
        return best

    def pick_batch(self, g, tg_name):
        """같은 제품·같은 단계끼리 묶는다(SMT2020: Same Product and Same Step). 최소 장 수를 채우거나 오래 기다리면 출발."""
        groups = {}
        for l in g["queue"]:
            groups.setdefault((l.product, l.idx), []).append(l)
        ready = []
        for key, ls in groups.items():
            ls.sort(key=lambda l: (-l.priority, l.arrive_t, l.seq))
            step = ls[0].route[ls[0].idx]
            wafers = sum(l.wafers for l in ls)
            oldest = min(l.arrive_t for l in ls)
            if wafers >= (step["bmin"] or 0) or self.t - oldest >= BATCH_TIMEOUT or ls[0].priority >= 30:
                ready.append((-ls[0].priority, oldest, key, ls, step))
        if not ready:
            if not g["timer"]:                    # 아무도 못 채웠으면 시간이 지나 다시 보도록 예약
                g["timer"] = True
                oldest = min(l.arrive_t for l in g["queue"])
                self.push(max(self.t, oldest + BATCH_TIMEOUT) + 0.01, "batch_timer", tg_name)
            return []
        ready.sort(key=lambda r: (r[0], r[1]))
        _, _, _, ls, step = ready[0]
        cap = step["bmax"] or 1e9
        taken, wafers = [], 0
        for l in ls:
            if wafers + l.wafers > cap and taken:
                break
            taken.append(l)
            wafers += l.wafers
        for l in taken:
            g["queue"].remove(l)
        return taken

    def on_batch_timer(self, tg_name):
        self.tgs[tg_name]["timer"] = False
        self.dispatch(tg_name)

    def process_time(self, step, lots):
        lo, hi = step["mean"] - step["offset"], step["mean"] + step["offset"]
        one = self.rng.uniform(lo, hi)
        if step["unit"] == "Wafer":
            w = lots[0].wafers
            return one + (w - 1) * step["casc"] if step["casc"] else one * w
        return one                                 # Lot, Batch: 한 번 처리 시간

    def start(self, tool, lots):
        step = lots[0].route[lots[0].idx]
        tool.busy = True
        pt = self.process_time(step, lots)
        batch_id = f"B{self.seq:09d}" if len(lots) > 1 else None
        for lot in lots:
            s = lot.route[lot.idx]
            self.emit("fab.lot-events", lot.id, {"event_type": "TRACK_IN", "event_time": self.ts(),
                                                  **self.lot_base(lot, s), "tool": tool.name,
                                                  "queue_min": round(self.t - lot.arrive_t, 2), "batch_id": batch_id})
        self.push(self.t + pt, "done", (tool.name, [l.id for l in lots], round(pt, 2), batch_id))

    def on_done(self, data):
        tool_name, lot_ids, pt, batch_id = data
        tool = self.tools[tool_name]
        tool.busy = False
        for lot_id in lot_ids:
            lot = self.wip[lot_id]
            step = lot.route[lot.idx]
            ev = {"event_type": "TRACK_OUT", "event_time": self.ts(), **self.lot_base(lot, step),
                  "tool": tool.name, "process_min": pt, "batch_id": batch_id}
            if step["cqt_to"]:
                to = lot.route[step["cqt_to"] - 1]
                ev["qtime"] = {"to_step": step["cqt_to"], "to_step_name": to["name"], "limit_min": step["cqt_min"]}
            self.emit("fab.lot-events", lot.id, ev)
            if "Met" in step["area"]:
                oos = self.measure(lot, step, tool)
                rework_to = step["rework_to"]
                n = lot.reworks.get(step["step"], 0)
                if rework_to and n < MAX_REWORK and (oos or self.rng.random() * 100 < step["rework_p"]):
                    lot.reworks[step["step"]] = n + 1
                    self.emit("fab.lot-events", lot.id, {"event_type": "REWORK", "event_time": self.ts(),
                                                          **self.lot_base(lot, step), "rework_to_step": rework_to,
                                                          "reason": "OOS" if oos else "RANDOM", "count": n + 1})
                    lot.idx = rework_to - 2                    # advance()가 +1 → rework_to 단계
                    self.advance(lot)
                    continue
            else:
                lot.last_tool, lot.last_step = tool, step
                self.drift_step(tool)
            self.advance(lot)
        if tool.fail_pending:
            self.go_down(tool)
        self.dispatch(tool.tg)

    def ship(self, lot):
        self.shipped += 1
        del self.wip[lot.id]
        self.emit("fab.lot-events", lot.id, {"event_type": "SHIP", "event_time": self.ts(), **self.lot_base(lot),
                                              "cycle_time_hr": round((self.t - lot.release_t) / 60, 2),
                                              "late": self.t > lot.due_t})

    # -- 측정값 (가상)
    def spec(self, product, step, area):
        """제품·단계마다 고정된 측정 항목과 규격. 같은 입력이면 늘 같은 값(crc32 시드)."""
        r = random.Random(zlib.crc32(f"{product}|{step['step']}".encode()))
        if area == "Def_Met":
            lam = r.uniform(3, 12)
            return {"item": "defect_count", "unit": "ea", "target": round(lam, 2), "sigma": math.sqrt(lam),
                    "lsl": None, "usl": round(lam + 4 * math.sqrt(lam) + 3, 1)}
        if area == "Litho_Met":
            if r.random() < 0.5:
                tgt = r.choice([28.0, 32.0, 45.0, 65.0, 90.0])
                return {"item": "cd_nm", "unit": "nm", "target": tgt, "sigma": tgt * 0.012,
                        "lsl": round(tgt * 0.95, 2), "usl": round(tgt * 1.05, 2)}
            return {"item": "overlay_nm", "unit": "nm", "target": 0.0, "sigma": 1.5, "lsl": -6.0, "usl": 6.0}
        tgt = round(r.uniform(20, 800), 1)                         # TF_Met
        return {"item": "thickness_nm", "unit": "nm", "target": tgt, "sigma": tgt * 0.008,
                "lsl": round(tgt * 0.96, 2), "usl": round(tgt * 1.04, 2)}

    def drift_step(self, tool):
        tool.drift = tool.drift * 0.995 + self.rng.gauss(0, 0.03)     # 천천히 흔들리다 제자리로

    @staticmethod
    def sample_slots(wafers):
        """측정할 웨이퍼의 슬롯 번호(1부터). 실제 팹에서 흔한 고정 샘플링: 처음·가운데·끝. 25장이면 1, 13, 25."""
        if wafers <= SAMPLE_WAFERS:
            return list(range(1, wafers + 1))
        return sorted({1, (wafers + 1) // 2, wafers})

    def measure(self, lot, step, met_tool):
        """lot에서 웨이퍼 몇 장을 골라 장마다 SITES개 지점을 잰다. 웨이퍼 한 장 = 기록 한 건.
        한 장이라도 규격을 벗어나면 lot 전체를 이탈로 보고 True를 돌려준다(재작업 판단용)."""
        sp = self.spec(lot.product, step, step["area"])
        src = lot.last_tool
        shift = src.drift if src else 0.0
        if sp["item"] == "defect_count":
            lam = max(0.1, sp["target"] * (1 + max(0.0, shift) * 0.5))
        else:
            # lot 평균(장비 드리프트 + lot 간 차이) → 웨이퍼 평균(웨이퍼 간 차이) → 지점 값(웨이퍼 안 차이)
            lot_mean = sp["target"] + sp["sigma"] * (shift + self.mrng.gauss(0, 0.8))
        base = {"event_time": self.ts(), "lot_id": lot.id, "product": lot.product}
        where = {"step": step["step"], "step_name": step["name"], "area": step["area"], "tool": met_tool.name,
                 "item": sp["item"], "unit": sp["unit"]}
        lot_oos = False
        for slot in self.sample_slots(lot.wafers):
            if sp["item"] == "defect_count":
                sites = [self.poisson(lam / SITES) for _ in range(SITES)]
                value = sum(sites)
            else:
                w_mean = lot_mean + self.mrng.gauss(0, sp["sigma"] * 0.6)
                sites = [round(w_mean + self.mrng.gauss(0, sp["sigma"] * 0.5), 3) for _ in range(SITES)]
                value = round(sum(sites) / SITES, 3)
            oos = (sp["usl"] is not None and value > sp["usl"]) or (sp["lsl"] is not None and value < sp["lsl"])
            lot_oos = lot_oos or oos
            self.emit("fab.measurements", lot.id, {
                **base, "wafer_id": f"{lot.id}-W{slot:02d}", "slot": slot, **where,
                "value": value, "site_values": sites,
                "target": sp["target"], "lsl": sp["lsl"], "usl": sp["usl"],
                "process_step": src and lot.last_step["step"], "process_step_name": src and lot.last_step["name"],
                "process_tool": src and src.name, "oos": oos})
        return lot_oos

    def poisson(self, lam):
        l, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.mrng.random()
            if p <= l:
                return k
            k += 1

    # -- 장비 고장
    def on_fail(self, tool_name):
        tool = self.tools[tool_name]
        if tool.busy:
            tool.fail_pending = True        # 하던 일은 끝내고 멈춘다
        else:
            self.go_down(tool)

    def go_down(self, tool):
        tool.fail_pending, tool.down, tool.down_since = False, True, self.t
        bd = self.m["breakdowns"][tool.area]
        self.emit("fab.tool-status", tool.name, {"event_time": self.ts(), "tool": tool.name, "toolgroup": tool.tg,
                                                  "area": tool.area, "status": "DOWN", "reason": "BREAKDOWN"})
        self.push(self.t + self.rng.expovariate(1 / bd["mttr_min"]), "repair", tool.name)

    def on_repair(self, tool_name):
        tool = self.tools[tool_name]
        tool.down = False
        if self.rng.random() < 0.3:                 # 수리 뒤 30%는 조건이 틀어져 돌아온다 → 측정값이 밀림
            tool.drift += self.rng.choice([-1, 1]) * self.rng.uniform(1.5, 3.0)
        self.emit("fab.tool-status", tool.name, {"event_time": self.ts(), "tool": tool.name, "toolgroup": tool.tg,
                                                  "area": tool.area, "status": "UP", "reason": "REPAIRED",
                                                  "down_min": round(self.t - tool.down_since, 2)})
        bd = self.m["breakdowns"][tool.area]
        self.push(self.t + self.rng.expovariate(1 / bd["mttf_min"]), "fail", tool.name)
        self.dispatch(tool.tg)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--model", default=os.path.join(here, "..", "model", "lvhm.json"))
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--warmup-days", type=float, default=60, help="출력 없이 먼저 돌려 팹을 lot으로 채우는 기간")
    ap.add_argument("--days", type=float, default=1, help="이벤트를 내보낼 팹 시간(일). 0이면 끝없이")
    ap.add_argument("--speed", type=float, default=0, help="배속: 실제 1초에 팹 몇 초. 60이면 1초=1분. 0이면 최대 속도")
    ap.add_argument("--release-scale", type=float, default=1, help="lot 투입량 배수 (부하 손잡이)")
    ap.add_argument("--start", default=None, help="출력 시작 시각(ISO). 기본: 지금(KST)")
    ap.add_argument("--out", default=None, help="JSONL로 쓸 폴더")
    ap.add_argument("--kafka", default=None, help="Kafka bootstrap 주소 (예: localhost:9092)")
    ap.add_argument("--acks", default="all")
    ap.add_argument("--only", nargs="+", choices=TOPICS, help="이 토픽만 내보낸다. 지난 날짜의 한 토픽만 다시 채울 때 (다른 토픽을 중복으로 보내지 않게)")
    a = ap.parse_args()

    with open(a.model, encoding="utf-8") as f:
        model = json.load(f)
    sink = KafkaSink(a.kafka, a.acks) if a.kafka else JsonlSink(a.out) if a.out else NullSink()
    if a.only:
        send = sink.send
        sink.send = lambda topic, key, value: send(topic, key, value) if topic in a.only else None
    start = datetime.fromisoformat(a.start) if a.start else datetime.now(KST).replace(microsecond=0)
    run_id = f"{start:%Y%m%dT%H%M%S}"              # 출력 시작 시각 = 이 실행의 이름
    t_emit = a.warmup_days * 1440
    fab = Fab(model, a.seed, a.release_scale, t_emit, start - timedelta(minutes=t_emit), sink, a.speed, run_id)
    until = t_emit + a.days * 1440 if a.days > 0 else math.inf
    w0 = time.time()
    try:
        fab.run(until)
    except KeyboardInterrupt:
        print("중단", file=sys.stderr)
    finally:
        sink.close()
    fab.report()
    print(f"실행 이름(seq 앞부분): {run_id}", file=sys.stderr)
    if a.only:
        print(f"내보낸 토픽은 {', '.join(a.only)} 뿐 (위 건수는 만든 수)", file=sys.stderr)
    if isinstance(sink, KafkaSink):
        print(f"Kafka 전송 실패 {sink.errors}건", file=sys.stderr)
    print(f"걸린 시간 {time.time() - w0:.1f}초", file=sys.stderr)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    main()
