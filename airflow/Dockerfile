# Airflow 안에서 4차시 Spark 작업과 수집기를 그대로 돌리기 위한 이미지.
# Spark와 Java는 4차시에 쓴 이미지에서 폴더째 가져온다 (같은 버전 = 같은 결과).
FROM apache/airflow:3.4.0
COPY --from=apache/spark:4.3.0-python3 /opt/java/openjdk /opt/java/openjdk
COPY --from=apache/spark:4.3.0-python3 /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYTHONUNBUFFERED=1
ENV PATH="/opt/java/openjdk/bin:/opt/spark/bin:${PATH}"
RUN pip install --no-cache-dir confluent-kafka==2.6.1 && mkdir -p /opt/airflow/state
WORKDIR /work
