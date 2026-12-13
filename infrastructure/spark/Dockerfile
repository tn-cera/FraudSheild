FROM apache/spark:3.5.3-python3

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    librdkafka-dev && \
    rm -rf /var/lib/apt/lists/* && \
    pip3 install --no-cache-dir \
    redis==5.2.1 \
    python-dotenv==1.0.1 \
    xgboost==2.1.4 \
    numpy==1.24.4 \
    scipy==1.10.1 \
    confluent-kafka==1.9.2

RUN mkdir -p /app /tmp/.ivy2 && \
    chown -R 185:0 /app /tmp/.ivy2

WORKDIR /app

USER 185
