"""5차시: 하루치 lot 이벤트를 날짜를 받아 처리하는 DAG.

  collect  → Kafka에 남아 있는 것을 끝까지 받아 storage/raw 에 저장 (이어받기라 여러 번 돌려도 같은 것을 또 받지 않는다)
  spark    → 그 날짜만 중복 제거·집계 → output/daily_area/date=<날짜>/   입력이 0건이면 실패
  check    → 건수가 말이 되는지 확인. 이상하면 실패

장비 고장 기록(fab.tool-status)도 같은 순서로 따로 처리한다. 한쪽이 실패해도 다른 쪽은 끝까지 간다.
  collect_tool → spark_tool → check_tool      output/daily_tool/date=<날짜>/

날짜는 코드에 적지 않는다. 실행할 때 지정한 logical date를 한국 시간(KST) 날짜로 바꿔 --date 로 넘긴다.
"""
import csv
import glob
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

# Airflow의 {{ ds }}는 UTC 날짜다. 12/1 00:00 KST는 UTC로 11/30 15:00이라 ds를 쓰면 하루 전 날짜가 된다.
DAY = "{{ logical_date.in_timezone('Asia/Seoul').strftime('%Y-%m-%d') }}"
KAFKA = "kafka-1:29092,kafka-2:29092,kafka-3:29092"

with DAG(
    dag_id="fab_daily",
    description="수집 → Spark(중복 제거·집계) → 건수 확인, 날짜 하나씩",
    schedule=None,              # 이번에는 날짜를 지정해 손으로 실행한다
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,          # 한 번에 한 날짜만. 수집기 둘이 같은 폴더에 쓰지 않게 한다
    tags=["fab"],
) as dag:

    collect = BashOperator(
        task_id="collect",
        cwd="/work",
        bash_command=f"python consumer/collect.py --storage storage --kafka {KAFKA}",
        retries=2,              # Kafka 연결은 잠깐 끊겼다 돌아올 수 있어 다시 시도한다
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )

    # 재시도하지 않는다: 입력이 0건이면 다시 돌려도 0건이다
    spark = BashOperator(
        task_id="spark",
        cwd="/work",
        bash_command=f"spark-submit --master 'local[*]' --driver-memory 3g jobs/daily_area.py --date {DAY}",
    )

    collect_tool = BashOperator(
        task_id="collect_tool",
        cwd="/work",
        bash_command=f"python consumer/collect.py --topic fab.tool-status --storage storage --kafka {KAFKA}",
        retries=2,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )
    spark_tool = BashOperator(
        task_id="spark_tool",
        cwd="/work",
        bash_command=f"spark-submit --master 'local[2]' --driver-memory 1g jobs/daily_tool.py --date {DAY}",
    )

    @task
    def check(day: str, runs: str, out: str):
        with open(f"/work/output/{runs}", encoding="utf-8") as f:
            rows = [r for r in csv.DictReader(f) if r["date"] == day]
        if not rows:
            raise ValueError(f"{day}: 실행 기록({runs})이 없습니다")
        r = rows[-1]
        n_in, n_dedup, n_agg = int(r["input"]), int(r["after_dedup"]), int(r["agg_rows"])
        files = glob.glob(f"/work/output/{out}/date={day}/*.parquet")
        print(f"[확인] {day} 입력 {n_in:,} · 거른 뒤 {n_dedup:,} · 집계 {n_agg}행 · 파일 {len(files)}개")
        if n_dedup > n_in:
            raise ValueError(f"{day}: 거른 뒤({n_dedup:,})가 입력({n_in:,})보다 많습니다")
        if n_agg == 0 or not files:
            raise ValueError(f"{day}: 집계 결과가 비어 있습니다")

    collect >> spark >> check(DAY, "runs.csv", "daily_area")
    collect_tool >> spark_tool >> check.override(task_id="check_tool")(DAY, "runs_tool.csv", "daily_tool")
