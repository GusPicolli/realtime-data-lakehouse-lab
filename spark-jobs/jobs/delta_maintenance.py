"""
Delta Maintenance Job — OPTIMIZE + VACUUM

Consolida small files e remove histórico antigo de todas as tabelas Delta.
"""

import logging

from utils.spark_session import create_spark_session
from utils.delta_utils import optimize_delta, vacuum_delta

logger = logging.getLogger(__name__)


def maintenance_all_tables(spark):
    """
    Executa OPTIMIZE + VACUUM em todas as tabelas Delta.
    """
    tables = [
        ("Bronze - Products", "s3a://bronze/products/", ["category"]),
        ("Bronze - Orders", "s3a://bronze/orders/", ["event_date", "region"]),
        ("Silver - Orders", "s3a://silver/orders/", ["event_date", "region"]),
        ("Gold - Daily Revenue", "s3a://gold/daily_revenue/", ["event_date", "region"]),
    ]

    for table_name, path, z_order_cols in tables:
        logger.info(f"\n📌 Mantendo {table_name}")
        try:
            optimize_delta(spark, path, z_order_cols=z_order_cols)
            vacuum_delta(spark, path, hours=168)
        except Exception as e:
            logger.warning(f"  ⚠️ Erro (table pode não existir): {e}")


def main():
    """Entry point do job."""
    spark = create_spark_session("delta-maintenance")

    try:
        logger.info("=" * 80)
        logger.info("DELTA MAINTENANCE JOB (OPTIMIZE + VACUUM)")
        logger.info("=" * 80)

        maintenance_all_tables(spark)

        logger.info("\n✓ Manutenção concluída com sucesso\n")

    except Exception as e:
        logger.error(f"\n✗ Job falhou: {e}\n", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
