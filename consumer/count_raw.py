"""저장된 파일 세기: 수집기가 storage/raw 에 저장한 건수와 고유 건수(event_id 기준)를 센다.

같은 데이터를 다시 보낸 뒤 "저장 건수 > 고유 건수"가 되는지 확인할 때 쓴다. Kafka 없이 파일만 읽는다.

예)
  python consumer/count_raw.py                              # 전체
  python consumer/count_raw.py --run 20261201T000000        # 생성기 실행 하나 (seq 앞부분)만
"""
import argparse
import json
import os
from collections import Counter


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--storage", default=os.path.join(here, "..", "storage"))
    ap.add_argument("--topic", default="fab.lot-events")
    ap.add_argument("--run", default=None, help="seq가 이 실행 이름으로 시작하는 것만 센다")
    a = ap.parse_args()

    root = os.path.join(a.storage, "raw", a.topic)
    files = sorted(os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs if f.endswith(".jsonl"))
    ids, offsets = Counter(), set()
    for path in files:
        with open(path, encoding="utf-8") as f:
            for line in f:
                v = json.loads(line)
                if a.run and not (v.get("seq") or v["event_id"]).startswith(a.run + "-"):
                    continue
                ids[v["event_id"]] += 1
                offsets.add((v["kafka_partition"], v["kafka_offset"]))
    stored = sum(ids.values())
    print(f"폴더 {os.path.normpath(root)} | 파일 {len(files):,}개" + (f" | 실행 {a.run}" if a.run else ""))
    print(f"저장 건수   {stored:>9,}")
    print(f"고유 건수   {len(ids):>9,}   (event_id 기준)")
    print(f"중복        {stored - len(ids):>9,}   (event_id가 2번 이상인 것 {sum(c > 1 for c in ids.values()):,}개)")
    print(f"Kafka 위치  {len(offsets):>9,}   (파티션·offset이 다른 메시지 수. 저장 건수와 같으면 같은 메시지를 두 번 저장한 일은 없다)")


if __name__ == "__main__":
    main()
