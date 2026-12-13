FROM apache/spark:3.5.3-python3

USER root

RUN pip3 install --no-cache-dir \
    redis==5.2.1 \
    python-dotenv==1.0.1

RUN mkdir -p /app /tmp/.ivy2 && \
    chown -R 185:0 /app /tmp/.ivy2

WORKDIR /app

USER 185
