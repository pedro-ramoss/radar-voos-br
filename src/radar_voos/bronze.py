"""Camada bronze: dados crus do CSV + metadados de linhagem, em Delta."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from radar_voos.config import Config, get_config
from radar_voos.ingestao import calcular_sha256, diretorio_landing, ler_manifesto
from radar_voos.layouts import InfoArquivo, inspecionar_arquivo

logger = logging.getLogger(__name__)

TABELA = ("bronze", "voos_vra")
COLUNAS_METADADOS = ["arquivo_origem", "data_ingestao", "hash_arquivo", "layout_origem"]


def localizar_arquivo(ano: int, mes: int, config: Config | None = None) -> Path:
    """CSV do mês na landing zone."""
    diretorio = diretorio_landing(ano, mes, config)
    arquivos = sorted(diretorio.glob("*.csv"))
    if not arquivos:
        raise FileNotFoundError(f"Nenhum CSV em {diretorio}. Rode a ingestão antes.")
    return arquivos[0]


def ler_csv_cru(spark: SparkSession, caminho: Path, info: InfoArquivo) -> DataFrame:
    """Lê o CSV como texto, remove preâmbulo/cabeçalho e nomeia as colunas."""
    posicionais = [f"_c{i}" for i in range(len(info.colunas))]
    # Schema explícito: sem ele o Spark deduz o nº de colunas pela 1ª linha (o preâmbulo).
    esquema = StructType([StructField(c, StringType()) for c in posicionais])
    bruto = (
        spark.read.schema(esquema)
        .option("header", "false")
        .option("sep", info.separador)
        .option("encoding", info.encoding)
        .option("quote", '"')
        .option("mode", "PERMISSIVE")
        .csv(str(caminho))
    )
    primeira = F.regexp_replace(F.col("_c0"), r"^﻿", "")
    # Linhas de preâmbulo ("Atualizado em: ...") têm um único campo preenchido.
    so_um_campo = F.coalesce(*[F.col(c) for c in posicionais[1:]]).isNull()
    eh_cabecalho = primeira.eqNullSafe(F.lit(info.cabecalho_original[0]))
    filtrado = bruto.where(~eh_cabecalho & ~so_um_campo)
    return filtrado.select(
        *[F.col(p).alias(nome) for p, nome in zip(posicionais, info.colunas, strict=True)]
    )


def adicionar_metadados(
    df: DataFrame, arquivo: str, hash_arquivo: str, layout: str, ano: int, mes: int
) -> DataFrame:
    """Colunas de linhagem e de partição."""
    return df.select(
        "*",
        F.lit(arquivo).alias("arquivo_origem"),
        F.current_timestamp().alias("data_ingestao"),
        F.lit(hash_arquivo).alias("hash_arquivo"),
        F.lit(layout).alias("layout_origem"),
        F.lit(ano).cast("int").alias("ano"),
        F.lit(mes).cast("int").alias("mes"),
    )


def gravar_bronze(df: DataFrame, caminho_tabela: str, ano: int, mes: int) -> None:
    """Sobrescreve apenas a partição do mês (idempotente)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ano = {ano} AND mes = {mes}")
        .option("mergeSchema", "true")
        .partitionBy("ano", "mes")
        .save(caminho_tabela)
    )


def processar_bronze(spark: SparkSession, ano: int, mes: int, config: Config | None = None) -> int:
    """Landing -> bronze para um mês. Retorna o número de linhas gravadas."""
    config = config or get_config()
    caminho = localizar_arquivo(ano, mes, config)
    info = inspecionar_arquivo(caminho)
    manifesto = ler_manifesto(caminho.parent) or {}
    hash_arquivo = manifesto.get("sha256") or calcular_sha256(caminho)
    logger.info(
        "Bronze %04d-%02d: %s (layout=%s, encoding=%s, sep='%s', preâmbulo=%d)",
        ano,
        mes,
        caminho.name,
        info.layout,
        info.encoding,
        info.separador,
        info.linhas_preambulo,
    )
    df = adicionar_metadados(
        ler_csv_cru(spark, caminho, info), caminho.name, hash_arquivo, info.layout, ano, mes
    )
    gravar_bronze(df, config.tabela(*TABELA), ano, mes)
    total = ler_bronze(spark, ano, mes, config).count()
    logger.info("Bronze %04d-%02d gravado com %d linhas", ano, mes, total)
    return total


def ler_bronze(spark: SparkSession, ano: int, mes: int, config: Config | None = None) -> DataFrame:
    """Partição do mês na bronze."""
    config = config or get_config()
    return (
        spark.read.format("delta")
        .load(config.tabela(*TABELA))
        .where((F.col("ano") == ano) & (F.col("mes") == mes))
    )
