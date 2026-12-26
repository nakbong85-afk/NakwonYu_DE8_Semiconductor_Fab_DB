"""4차시: 수집기가 저장한 lot 이벤트를 Spark로 읽어, 중복을 거르고, 날짜·공정 구역별로 집계해 Parquet으로 저장한다.

  docker compose run --rm spark jobs/daily_area.py                      # 저장된 날짜 전부
  docker compose run --rm spark jobs/daily_area.py --date 2026-12-01    # 하루만 (Airflow에서 날짜마다 부를 때)

입력   storage/raw/fab.lot-events/p*/*.jsonl   수집기가 받은 그대로 (다시 보낸 중복이 남아 있음)
출력   output/daily_area/date=YYYY-MM-DD/      집계 (Parquet, event_time 기준 날짜)
       output/rejected/lot-events/date=.../    규칙에 맞지 않는 행 (JSON, 이유 포함)
       output/runs.csv                         실행마다 건수 한 줄

집계 한 줄 = 그날 그 공정 구역에서 끝난 처리(TRACK_OUT) 수·웨이퍼 수, 평균 대기·처리 시간, 재작업 수.
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone, timedelta

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType, TimestampType)

# 스키마는 추측하게 두지 않고 직접 정한다 (필드 뜻: docs/data-spec.md)
SCHEMA = StructType([
    StructField("event_id", StringType()),          # 중복을 거르는 열쇠
    StructField("event_type", StringType()),        # RELEASE · TRACK_IN · TRACK_OUT · REWORK · SHIP
    StructField("event_time", TimestampType()),     # 팹에서 일어난 시각 → 날짜 폴더 기준
    StructField("lot_id", StringType()),
    StructField("product", StringType()),
    StructField("lot_type", StringType()),
    StructField("priority", IntegerType()),
    StructField("wafers", IntegerType()),
    StructField("step", IntegerType()),
    StructField("step_name", StringType()),
    StructField("area", StringType()),              # 공정 구역 → 집계 기준
    StructField("toolgroup", StringType()),
    StructField("tool", StringType()),
    StructField("queue_min", DoubleType()),         # TRACK_IN: 기다린 시간(분)
    StructField("process_min", DoubleType()),       # TRACK_OUT: 처리 시간(분)
    StructField("batch_id", StringType()),
    StructField("qtime", StructType([
        StructField("to_step", IntegerType()),
        StructField("to_step_name", StringType()),
        StructField("limit_min", DoubleType())])),
    StructField("rework_to_step", IntegerType()),
    StructField("reason", StringType()),
    StructField("count", IntegerType()),
    StructField("route_steps", IntegerType()),
    StructField("due_time", TimestampType()),
    StructField("cycle_time_hr", DoubleType()),
    StructField("late", BooleanType()),
    StructField("seq", StringType()),
    StructField("kafka_partition", IntegerType()),   # 수집기가 붙인 값: 어디서 받았나
    StructField("kafka_offset", LongType()),
    StructField("kafka_time", TimestampType()),
    StructField("_corrupt_record", StringType()),   # 스키마대로 읽히지 않은 줄의 원문
])
TYPES = ["RELEASE", "TRACK_IN", "TRACK_OUT", "REWORK", "SHIP"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="storage/raw/fab.lot-events")
    ap.add_argument("--output", default="output/daily_area")
    ap.add_argument("--rejected", default="output/rejected/lot-events")
    ap.add_argument("--runs", default="output/runs.csv")
    ap.add_argument("--date", default=None, help="이 날짜(event_time, KST)만 처리. 예: 2026-12-01. 없으면 전부")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("daily_area")
             .config("spark.sql.session.timeZone", "Asia/Seoul")                 # 날짜는 KST로 자른다
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")      # 이번에 만든 날짜 폴더만 덮어쓴다
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    raw = (spark.read.schema(SCHEMA)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(os.path.join(a.input, "p*", "*.jsonl"))
           .withColumn("date", F.to_date("event_time"))
           .cache())                                    # 읽은 결과를 한 번만 만들고 여러 번 센다
    if a.date:
        raw = raw.where(F.col("date") == F.lit(a.date))

    # 1) 규칙 검사: 깨진 줄, 열쇠·시각 없음, 모르는 종류, 이동 기록인데 구역 없음
    reason = (F.when(F.col("_corrupt_record").isNotNull(), "스키마대로 읽히지 않음")
              .when(F.col("event_id").isNull(), "event_id 없음")
              .when(F.col("event_time").isNull(), "event_time 없음")
              .when(~F.col("event_type").isin(TYPES), "모르는 event_type")
              .when(F.col("event_type").isin("TRACK_IN", "TRACK_OUT", "REWORK") & F.col("area").isNull(), "area 없음"))
    checked = raw.withColumn("reject_reason", reason)
    bad = checked.where(F.col("reject_reason").isNotNull())
    good = checked.where(F.col("reject_reason").isNull()).drop("_corrupt_record", "reject_reason")

    # 2) 중복 거르기: 같은 event_id는 하나만 (다시 보낸 기록은 kafka_* 값만 다르고 내용이 같다)
    dedup = good.dropDuplicates(["event_id"])

    # 3) 집계: 날짜 × 공정 구역
    out = F.col("event_type") == "TRACK_OUT"
    agg = (dedup.where(F.col("area").isNotNull())
           .groupBy("date", "area")
           .agg(F.sum(F.when(out, 1).otherwise(0)).alias("moves"),                         # 끝난 처리 수
                F.sum(F.when(out, F.col("wafers")).otherwise(0)).alias("wafer_moves"),     # 그 웨이퍼 수
                F.countDistinct(F.when(out, F.col("lot_id"))).alias("lots"),
                F.round(F.avg(F.when(F.col("event_type") == "TRACK_IN", F.col("queue_min"))), 2).alias("avg_queue_min"),
                F.round(F.avg(F.when(out, F.col("process_min"))), 2).alias("avg_process_min"),
                F.sum(F.when(F.col("event_type") == "REWORK", 1).otherwise(0)).alias("reworks"))
           )

    n_in = raw.count()
    if n_in == 0:                                       # 빈 날짜를 "성공"으로 넘기지 않는다. 저장도 하지 않고 실패로 끝낸다
        spark.stop()
        sys.exit(f"[실패] {a.date or '전체'}: 입력이 0건입니다. {a.input} 에 이 날짜(event_time, KST)의 기록이 없습니다. "
                 "수집이 됐는지, 날짜가 맞는지 확인하세요.")
    n_bad, n_good, n_dedup = bad.count(), good.count(), dedup.count()
    agg = agg.cache()
    n_agg = agg.count()

    # 덮어쓰기: 같은 입력으로 다시 돌려도 건수가 늘지 않는다 (dynamic → 이번 날짜 폴더만 바뀜)
    (agg.repartition("date").sortWithinPartitions("area")                # 날짜 폴더마다 파일 하나
        .write.mode("overwrite").partitionBy("date").parquet(a.output))
    (bad.select("date", "reject_reason", "event_id", "event_type", "_corrupt_record")
        .write.mode("overwrite").partitionBy("date").json(a.rejected))

    sec = round(time.time() - t0, 1)
    now = datetime.now(timezone(timedelta(hours=9))).isoformat(timespec="seconds")
    row = {"run_at": now, "date": a.date or "all", "input": n_in, "rejected": n_bad, "valid": n_good,
           "after_dedup": n_dedup, "agg_rows": n_agg, "seconds": sec}
    new = not os.path.exists(a.runs)
    os.makedirs(os.path.dirname(a.runs) or ".", exist_ok=True)
    with open(a.runs, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)

    print("\n[건수] " + " · ".join(f"{k} {v:,}" if isinstance(v, int) else f"{k} {v}" for k, v in row.items()))
    print(f"[출력] {a.output}/date=*/  ·  거부된 행 {a.rejected}/  ·  실행 기록 {a.runs}")
    agg.orderBy("date", "area").show(100, truncate=False)
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
