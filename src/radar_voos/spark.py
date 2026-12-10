"""Criação da SparkSession com Delta Lake."""

from __future__ import annotations

import logging
import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from radar_voos.config import Config, get_config

logger = logging.getLogger(__name__)


def criar_spark(config: Config | None = None) -> SparkSession:
    """Retorna (ou reaproveita) uma SparkSession configurada para Delta."""
    cfg = (config or get_config()).secao("spark")
    # Garante que os workers Python usem o mesmo interpretador do driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master(cfg["master"])
        .appName(cfg["app_name"])
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(cfg["shuffle_partitions"]))
        .config("spark.sql.session.timeZone", cfg["timezone"])
        .config("spark.databricks.delta.snapshotPartitions", str(cfg["shuffle_partitions"]))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "static")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession pronta (master=%s, versão=%s)", cfg["master"], spark.version)
    return spark
