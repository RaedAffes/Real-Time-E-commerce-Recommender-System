from pyspark.sql import DataFrame, SparkSession

from common.config import (
    CASSANDRA_DATACENTER,
    CASSANDRA_HOST,
    CASSANDRA_KEYSPACE,
    CASSANDRA_PASSWORD,
    CASSANDRA_PORT,
    CASSANDRA_USER,
)


def cassandra_options(table: str, keyspace: str = CASSANDRA_KEYSPACE) -> dict:
    return {
        "keyspace": keyspace,
        "table": table,
    }


def configure_cassandra_session(spark: SparkSession) -> SparkSession:
    # These can also be set via spark-submit --conf; setting here makes jobs self-contained.
    conf = spark.sparkContext._conf
    conf.set("spark.cassandra.connection.host", CASSANDRA_HOST)
    conf.set("spark.cassandra.connection.port", CASSANDRA_PORT)
    conf.set("spark.cassandra.connection.localDC", CASSANDRA_DATACENTER)
    conf.set("spark.cassandra.auth.username", CASSANDRA_USER)
    conf.set("spark.cassandra.auth.password", CASSANDRA_PASSWORD)
    return spark


def write_cassandra(df: DataFrame, table: str, mode: str = "append", keyspace: str = CASSANDRA_KEYSPACE) -> None:
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .options(**cassandra_options(table, keyspace=keyspace))
        .mode(mode)
        .save()
    )


def read_cassandra(spark: SparkSession, table: str, keyspace: str = CASSANDRA_KEYSPACE) -> DataFrame:
    return (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(**cassandra_options(table, keyspace=keyspace))
        .load()
    )
