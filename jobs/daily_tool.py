"""하루치 장비 고장·복구 기록(fab.tool-status)을 공정 구역별로 집계한다. 구조는 daily_area.py 와 같다.

  입력  storage/raw/fab.tool-status/p*/*.jsonl
  출력  output/daily_tool/date=YYYY-MM-DD/   (Parquet, 날짜 폴더째 덮어쓰기)
  기록  output/runs_tool.csv

예)  docker compose run --rm spark jobs/daily_tool.py --date 2026-12-01

멈춘 시간은 그날 0시~24시 안에서만 센다.
  그날 고장 → 그날 복구        고장부터 복구까지
  전날부터 멈춰 있다 그날 복구  0시부터 복구까지
  그날 고장 → 복구 기록 없음    고장부터 24시까지
하루 종일 멈춰 있던 장비는 그날 기록이 없어 빠진다.
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_time", TimestampType()),
    StructField("tool", StringType()),
    StructField("toolgroup", StringType()),
    StructField("area", StringType()),
    StructField("status", StringType()),          # DOWN 고장, UP 복구
    StructField("reason", StringType()),
    StructField("down_min", DoubleType()),        # UP에만: 멈춰 있던 시간(분). 날짜를 넘길 수 있다
])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="storage/raw/fab.tool-status")
    ap.add_argument("--output", default="output/daily_tool")
    ap.add_argument("--runs", default="output/runs_tool.csv")
    ap.add_argument("--date", required=True, help="이 날짜(event_time, KST)만 처리. 예: 2026-12-01")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("daily_tool")
             .config("spark.sql.session.timeZone", "Asia/Seoul")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.sql.shuffle.partitions", "4")               # 하루 수백 건이라 작게 나눈다
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()

    raw = (spark.read.schema(SCHEMA).json(os.path.join(a.input, "p*", "*.jsonl"))
           .withColumn("date", F.to_date("event_time"))
           .where(F.col("date") == F.lit(a.date)).cache())
    n_in = raw.count()
    if n_in == 0:
        spark.stop()
        sys.exit(f"[실패] {a.date}: 장비 기록이 0건입니다. {a.input} 에 이 날짜(event_time, KST)의 기록이 없습니다.")

    dedup = raw.dropDuplicates(["event_id"]).cache()
    n_dedup = dedup.count()

    # 장비마다 시간순으로 놓고 멈춰 있던 구간을 만든다
    w = Window.partitionBy("tool").orderBy("event_time")
    day0 = F.to_timestamp(F.col("date"))
    day1 = F.to_timestamp(F.date_add("date", 1))
    down = F.col("status") == "DOWN"
    spans = (dedup.withColumn("next", F.lead("event_time").over(w)).withColumn("prev", F.lag("status").over(w))
             .where(down | F.col("prev").isNull())                      # 고장, 또는 그날 첫 기록이 복구(전날부터 멈춤)
             .withColumn("from", F.when(down, F.col("event_time")).otherwise(day0))
             .withColumn("to", F.when(down, F.coalesce("next", day1)).otherwise(F.col("event_time")))
             .withColumn("min", (F.col("to").cast("double") - F.col("from").cast("double")) / 60))
    agg = (spans.groupBy("date", "area")
           .agg(F.sum(F.when(down, 1).otherwise(0)).alias("downs"),     # 그날 새로 난 고장 수
                F.countDistinct("tool").alias("tools_down"),            # 그날 멈춘 적이 있는 장비 수
                F.round(F.sum("min"), 1).alias("down_min"))             # 그 장비들이 멈춰 있던 시간 합(분)
           .cache())
    n_agg = agg.count()
    agg.repartition("date").sortWithinPartitions("area").write.mode("overwrite").partitionBy("date").parquet(a.output)

    row = {"run_at": datetime.now(timezone(timedelta(hours=9))).isoformat(timespec="seconds"), "date": a.date,
           "input": n_in, "after_dedup": n_dedup, "agg_rows": n_agg, "seconds": round(time.time() - t0, 1)}
    new = not os.path.exists(a.runs)
    with open(a.runs, "a", newline="", encoding="utf-8") as f:
        out = csv.DictWriter(f, fieldnames=list(row))
        if new:
            out.writeheader()
        out.writerow(row)
    print("\n[건수] " + " · ".join(f"{k} {v}" for k, v in row.items()))
    agg.orderBy(F.desc("down_min")).show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
