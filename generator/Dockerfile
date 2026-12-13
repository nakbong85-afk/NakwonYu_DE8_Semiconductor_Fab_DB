# 가상 팹 이벤트 생성기 이미지
FROM python:3.11-slim
RUN pip install --no-cache-dir confluent-kafka==2.6.1
WORKDIR /app
COPY generator/fab_sim.py /app/generator/fab_sim.py
COPY consumer/ /app/consumer/
COPY viewer/ /app/viewer/
COPY model/ /app/model/
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "/app/generator/fab_sim.py"]
