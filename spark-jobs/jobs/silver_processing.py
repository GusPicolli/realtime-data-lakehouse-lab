"""
Silver Processing Job — Bronze → Silver

Aplica transformações de negócio: deduplicação, limpeza, validação, enriquecimento.
Usa MERGE para idempotência.
"""

import logging
from pyspark.sql.functions import (
    col, to_timestamp, from_unixtime, trim, upper,
    coalesce, lit, current_timestamp, row_number, desc
)
from pyspark.sql.window import Window

from utils.spark_session import create_spark_session
from utils.delta_utils import merge_into_delta

logger = logging.getLogger(__name__)


def process_silver_orders(spark):
    """
    Bronze → Silver: deduplicação, limpeza, validação.
    """
    bronze_path = "s3a://bronze/orders/"
    silver_path = "s3a://silver/orders/"

    logger.info(f"▶ Processando {bronze_path} → {silver_path}")

    try:
        df_bronze = spark.read.format("delta").load(bronze_path)
        logger.info(f"  Lidos {df_bronze.count()} registros do Bronze")

        # Deduplicação: manter apenas o mais recente por order_id
        window_dedup = Window \
            .partitionBy("order_id") \
            .orderBy(desc("kafka_timestamp"))

        df_deduped = df_bronze \
            .withColumn("_rn", row_number().over(window_dedup)) \
            .filter(col("_rn") == 1) \
            .drop("_rn")

        # Limpeza e validação
        df_clean = df_deduped \
            .filter(col("order_id").isNotNull()) \
            .filter(col("total") > 0) \
            .withColumn("region", coalesce(trim(upper(col("region"))), lit("UNKNOWN"))) \
            .withColumn("channel", coalesce(col("channel"), lit("web"))) \
            .withColumn("event_timestamp",
                        to_timestamp(from_unixtime(col("timestamp") / 1000))) \
            .withColumn("event_date", col("event_timestamp").cast("date")) \
            .withColumn("_processed_at", current_timestamp())

        merge_into_delta(
            spark,
            df_clean,
            silver_path,
            merge_keys=["order_id", "event_type"]
        )

        logger.info(f"✓ {df_clean.count()} registros processados para Silver")

    except Exception as e:
        logger.error(f"✗ Erro ao processar Silver: {e}", exc_info=True)
        raise


def main():
    """Entry point do job."""
    spark = create_spark_session("silver-processing")

    try:
        logger.info("=" * 80)
        logger.info("SILVER PROCESSING JOB (Bronze → Silver)")
        logger.info("=" * 80)

        process_silver_orders(spark)

        logger.info("\n✓ Job concluído com sucesso\n")

    except Exception as e:
        logger.error(f"\n✗ Job falhou: {e}\n", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
