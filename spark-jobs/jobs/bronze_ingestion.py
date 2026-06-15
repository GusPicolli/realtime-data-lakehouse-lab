"""
Bronze Ingestion Job — CSV → Delta Lake

Lê arquivos CSV do MinIO e os ingere na camada Bronze sem transformações de negócio.
Apenas adiciona metadados de rastreabilidade.
"""

import logging
from pyspark.sql.functions import current_timestamp, lit, input_file_name
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

from utils.spark_session import create_spark_session
from utils.delta_utils import merge_into_delta

logger = logging.getLogger(__name__)


def ingest_bronze_products(spark):
    """
    Ingesta CSV de produtos para a camada Bronze.

    Schema: product_id, name, category, subcategory, price, cost, stock
    """
    source_path = "s3a://raw-files/products.csv"
    target_path = "s3a://bronze/products/"

    logger.info(f"▶ Ingestando produtos de {source_path}")

    products_schema = StructType([
        StructField("product_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("subcategory", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("cost", DoubleType(), True),
        StructField("stock", IntegerType(), True),
    ])

    try:
        df = spark.read \
            .option("header", "true") \
            .schema(products_schema) \
            .csv(source_path)

        df_bronze = df \
            .withColumn("_ingested_at", current_timestamp()) \
            .withColumn("_source_file", input_file_name()) \
            .withColumn("_source_system", lit("minio-csv"))

        merge_into_delta(
            spark,
            df_bronze,
            target_path,
            merge_keys=["product_id"]
        )

        count = df_bronze.count()
        logger.info(f"✓ {count} produtos ingestados")

    except Exception as e:
        logger.error(f"✗ Erro ao ingestar produtos: {e}", exc_info=True)
        raise


def main():
    """Entry point do job."""
    spark = create_spark_session("bronze-ingestion")

    try:
        logger.info("=" * 80)
        logger.info("BRONZE INGESTION JOB")
        logger.info("=" * 80)

        ingest_bronze_products(spark)

        logger.info("\n✓ Job concluído com sucesso\n")

    except Exception as e:
        logger.error(f"\n✗ Job falhou: {e}\n", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
