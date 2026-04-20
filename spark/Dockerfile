FROM apache/spark:3.5.1-python3

USER root
RUN pip3 install --no-cache-dir pandas==2.0.3 clickhouse-connect==0.7.8 cassandra-driver==3.29.1 requests==2.32.3 \
    && mkdir -p /tmp/.ivy2 \
    && chmod -R 777 /tmp/.ivy2

ENV PATH="/opt/spark/bin:${PATH}"

WORKDIR /opt/app
USER spark
