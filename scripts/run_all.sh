#!/bin/bash
set -e
cd /opt/app
mkdir -p /tmp/.ivy2

echo "Run 1: star schema"
/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.postgresql:postgresql:42.7.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/app/spark_jobs/01_build_star_schema.py

echo "Run 2: ClickHouse reports"
/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.postgresql:postgresql:42.7.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/app/spark_jobs/02_build_reports_clickhouse.py

echo "Run 3: Cassandra reports"
/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.postgresql:postgresql:42.7.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 /opt/app/spark_jobs/03_build_reports_cassandra.py

echo "All jobs finished successfully."
