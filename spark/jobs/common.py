import os

from pyspark.sql.types import BooleanType, DateType, NumericType, StringType, TimestampType


POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/bigdata")
POSTGRES_USER = os.getenv("POSTGRES_USER", "lab")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "lab")

CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "jdbc:clickhouse://clickhouse:8123/bigdata")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "lab")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "lab")

POSTGRES_PROPS = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

CLICKHOUSE_PROPS = {
    "user": CLICKHOUSE_USER,
    "password": CLICKHOUSE_PASSWORD,
    "driver": "com.clickhouse.jdbc.ClickHouseDriver",
}


def read_postgres_table(spark, table_name):
    return spark.read.jdbc(POSTGRES_URL, table_name, properties=POSTGRES_PROPS)


def write_postgres_table(df, table_name, mode="overwrite"):
    (
        df.write.mode(mode)
        .option("truncate", "true")
        .jdbc(POSTGRES_URL, table_name, properties=POSTGRES_PROPS)
    )


def write_clickhouse_table(df, table_name, mode="overwrite"):
    fill_values = {}
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            fill_values[field.name] = ""
        elif isinstance(field.dataType, NumericType):
            fill_values[field.name] = 0
        elif isinstance(field.dataType, BooleanType):
            fill_values[field.name] = False
        elif isinstance(field.dataType, (DateType, TimestampType)):
            fill_values[field.name] = "1970-01-01"

    df = df.na.fill(fill_values)

    (
        df.write.mode(mode)
        .option("createTableOptions", "ENGINE = MergeTree() ORDER BY tuple()")
        .jdbc(CLICKHOUSE_URL, table_name, properties=CLICKHOUSE_PROPS)
    )
