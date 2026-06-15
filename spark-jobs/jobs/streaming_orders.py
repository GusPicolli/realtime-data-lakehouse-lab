"""
Streaming Orders Job — Kafka → Delta Lake (Bronze)

Consome eventos de Kafka e escreve continuamente na camada Bronze em modo streaming.
Usa checkpointing para garantir exactly-once semantics.
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, DoubleType

from utils.spark_session import create_spark_session

logger = logging.getLogger(__name__)


def start_streaming_orders(spark: SparkSession):
    """
    Consome eventos de Kafka (tópicos: orders, payments, shipments) e escreve em Bronze.
    """
    kafka_servers = "kafka-1:29092,kafka-2:29093,kafka-3:29094"
    checkpoint_path = "s3a://checkpoints/orders-bronze/"
    output_path = "s3a://bronze/orders/"

    # Schema dos eventos
    event_schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("order_id", StringType(), True),
        StructField("total", DoubleType(), True),
        StructField("region", StringType(), True),
        StructField("channel", StringType(), True),
    ])

    logger.info(f"▶ Iniciando streaming de Kafka → {output_path}")

    df_raw = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", "orders,payments,shipments") \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 10000) \
        .load()

    df_parsed = df_raw.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        from_json(col("value").cast("string"), event_schema).alias("data")
    ).select("topic", "partition", "offset", "kafka_timestamp", "data.*")

    df_bronze = df_parsed \
        .withColumn("_ingested_at", current_timestamp()) \
        .withColumn("_source", lit("kafka-streaming"))

    query = df_bronze \
        .writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_path) \
        .trigger(processingTime="30 seconds") \
        .start(output_path)

    logger.info(f"✓ Streaming iniciado (checkpoint: {checkpoint_path})")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("⏸ Streaming interrompido")
        query.stop()


def main():
    """Entry point do job."""
    spark = create_spark_session("streaming-orders")

    try:
        logger.info("=" * 80)
        logger.info("STREAMING ORDERS JOB (Kafka → Bronze)")
        logger.info("=" * 80)

        start_streaming_orders(spark)

    except Exception as e:
        logger.error(f"\n✗ Job falhou: {e}\n", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
