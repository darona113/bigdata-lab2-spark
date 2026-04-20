import os
from pyspark.sql import SparkSession


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def get_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.cassandra.connection.host', env('CASSANDRA_HOST', 'cassandra'))
        .config('spark.cassandra.connection.port', env('CASSANDRA_PORT', '9042'))
        .getOrCreate()
    )


def postgres_jdbc_url() -> str:
    return f"jdbc:postgresql://{env('POSTGRES_HOST','postgres')}:{env('POSTGRES_PORT','5432')}/{env('POSTGRES_DB','labdb')}"


def postgres_props() -> dict:
    return {
        'user': env('POSTGRES_USER', 'postgres'),
        'password': env('POSTGRES_PASSWORD', 'postgres'),
        'driver': 'org.postgresql.Driver'
    }
