FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY broker/ ./broker/
COPY sdk/ ./sdk/
RUN pip install --no-cache-dir ./sdk

ENV BROKER_DB_PATH=/data/broker.db
ENV BROKER_HOST=0.0.0.0
ENV BROKER_PORT=8080

EXPOSE 8080
VOLUME ["/data"]

CMD ["python", "-m", "broker.main"]
