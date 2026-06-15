"""
Utilitários para trabalhar com Delta Lake.
"""

from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
import logging

logger = logging.getLogger(__name__)


def merge_into_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    merge_keys: list,
) -> None:
    """
    Realiza um MERGE upsert em uma tabela Delta (idempotente).

    Args:
        spark: SparkSession
        source_df: DataFrame com os novos dados
        target_path: Caminho do Delta Lake (s3a://...)
        merge_keys: Lista de colunas que formam a chave (ex: ['id', 'type'])
    """
    merge_condition = ' AND '.join([f"target.{key} = source.{key}" for key in merge_keys])

    if DeltaTable.isDeltaTable(spark, target_path):
        logger.info(f"Tabela Delta existe em {target_path}. Executando MERGE...")
        target = DeltaTable.forPath(spark, target_path)

        target.alias("target").merge(
            source_df.alias("source"),
            merge_condition
        ) \
        .whenMatchedUpdateAll() \
        .whenNotMatchedInsertAll() \
        .execute()

        logger.info("✓ MERGE concluído")
    else:
        logger.info(f"Tabela Delta não existe. Criando em {target_path}...")
        source_df.write \
            .format("delta") \
            .mode("overwrite") \
            .save(target_path)
        logger.info("✓ Tabela criada")


def show_delta_history(spark: SparkSession, path: str, limit: int = 5) -> None:
    """
    Exibe o histórico de mudanças de uma tabela Delta.

    Args:
        spark: SparkSession
        path: Caminho do Delta Lake
        limit: Número de versões para mostrar
    """
    if not DeltaTable.isDeltaTable(spark, path):
        logger.warning(f"Não é uma tabela Delta: {path}")
        return

    dt = DeltaTable.forPath(spark, path)
    history = dt.history(limit).select("version", "timestamp", "operation", "operationMetrics")
    
    logger.info(f"\n📋 Histórico de {path} (últimas {limit} operações):")
    history.show(truncate=False)


def optimize_delta(spark: SparkSession, path: str, z_order_cols: list = None) -> None:
    """
    Otimiza uma tabela Delta com OPTIMIZE e opcionalmente Z-ORDER.

    Args:
        spark: SparkSession
        path: Caminho do Delta Lake
        z_order_cols: Lista de colunas para Z-ORDER (ex: ['region', 'date'])
    """
    if not DeltaTable.isDeltaTable(spark, path):
        logger.warning(f"Não é uma tabela Delta: {path}")
        return

    logger.info(f"🧹 Otimizando {path}...")

    if z_order_cols:
        z_order_clause = ", ".join(z_order_cols)
        spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({z_order_clause})")
        logger.info(f"✓ OPTIMIZE + ZORDER concluído")
    else:
        spark.sql(f"OPTIMIZE delta.`{path}`")
        logger.info(f"✓ OPTIMIZE concluído")


def vacuum_delta(spark: SparkSession, path: str, hours: int = 168) -> None:
    """
    Remove arquivos históricos antigos de uma tabela Delta.

    Args:
        spark: SparkSession
        path: Caminho do Delta Lake
        hours: Horas para manter (padrão: 168 = 7 dias)
    """
    if not DeltaTable.isDeltaTable(spark, path):
        logger.warning(f"Não é uma tabela Delta: {path}")
        return

    logger.info(f"🧹 VACUUM em {path} (mantendo {hours}h)...")
    spark.sql(f"VACUUM delta.`{path}` RETAIN {hours} HOURS")
    logger.info(f"✓ VACUUM concluído")
