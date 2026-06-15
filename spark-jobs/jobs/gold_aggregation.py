"""
Gold Aggregation Job — Silver → Gold

Cria agregações diárias de KPIs: receita, pedidos, AOV, clientes únicos por região/canal.
"""

import logging
from pyspark.sql.functions import (
    sum, count, avg, countDistinct, max, min, col
)

from utils.spark_session import create_spark_session
from utils.delta_utils import merge_into_delta

logger = logging.getLogger(__name__)


def build_gold_daily_revenue(spark):
    """
    Silver → Gold: KPIs diários agregados por região e canal.
    """
    silver_path = "s3a://silver/orders/"
    gold_path = "s3a://gold/daily_revenue/"

    logger.info(f"▶ Agregando {silver_path} → {gold_path}")

    try:
        df_silver = spark.read \
            .format("delta") \
            .load(silver_path) \
            .filter(col("event_type") == "order_created")

        logger.info(f"  Lidos {df_silver.count()} registros de Silver")

        df_gold = df_silver.groupBy(
            "event_date", "region", "channel"
        ).agg(
            sum("total").alias("total_revenue"),
            count("order_id").alias("total_orders"),
            avg("total").alias("avg_order_value"),
            countDistinct("user_id").alias("unique_customers"),
            max("total").alias("max_order_value"),
            min("total").alias("min_order_value"),
        ).withColumn(
            "revenue_per_customer",
            col("total_revenue") / col("unique_customers")
        )

        merge_into_delta(
            spark,
            df_gold,
            gold_path,
            merge_keys=["event_date", "region", "channel"]
        )

        logger.info(f"✓ KPIs agregados para Gold")

    except Exception as e:
        logger.error(f"✗ Erro ao agregação Gold: {e}", exc_info=True)
        raise


def main():
    """Entry point do job."""
    spark = create_spark_session("gold-aggregation")

    try:
        logger.info("=" * 80)
        logger.info("GOLD AGGREGATION JOB (Silver → Gold)")
        logger.info("=" * 80)

        build_gold_daily_revenue(spark)

        logger.info("\n✓ Job concluído com sucesso\n")

    except Exception as e:
        logger.error(f"\n✗ Job falhou: {e}\n", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
