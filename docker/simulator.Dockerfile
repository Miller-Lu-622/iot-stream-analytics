FROM python:3.12-slim

RUN pip install --no-cache-dir confluent-kafka==2.16.2
COPY src/iot_pipeline /app/iot_pipeline
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
USER nobody

CMD ["python", "-m", "iot_pipeline.simulator"]
