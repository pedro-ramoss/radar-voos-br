"""Dimensões derivadas do próprio VRA: aeroportos e companhias aéreas."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from radar_voos.config import Config, get_config
from radar_voos.silver import ler_silver

logger = logging.getLogger(__name__)

TABELA_AEROPORTO = ("gold", "dim_aeroporto")
TABELA_COMPANHIA = ("gold", "dim_companhia")

REGIOES = {
    "Norte": ["AC", "AP", "AM", "PA", "RO", "RR", "TO"],
    "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
    "Centro-Oeste": ["DF", "GO", "MT", "MS"],
    "Sudeste": ["ES", "MG", "RJ", "SP"],
    "Sul": ["PR", "RS", "SC"],
}


def _regiao(uf_col) -> F.Column:
    expr = None
    for regiao, ufs in REGIOES.items():
        expr = (
            F.when(uf_col.isin(*ufs), regiao)
            if expr is None
            else expr.when(uf_col.isin(*ufs), regiao)
        )
    return expr


def decompor_descricao(df: DataFrame, coluna: str = "descricao") -> DataFrame:
    """Separa 'NOME - CIDADE - UF - BRASIL' (ou 'NOME - CIDADE - PAÍS') em colunas."""
    partes = F.split(F.col(coluna), r"\s+[-–]\s+")
    n = F.size(partes)
    pais = F.element_at(partes, -1)
    brasileiro = (pais == "BRASIL") & (n >= 4)
    estrangeiro = (pais != "BRASIL") & (n >= 3)
    nome = (
        F.when(brasileiro, F.array_join(F.slice(partes, 1, n - 3), " - "))
        .when(estrangeiro, F.array_join(F.slice(partes, 1, n - 2), " - "))
        .otherwise(F.col(coluna))
    )
    cidade = F.when(brasileiro, F.element_at(partes, -3)).when(
        estrangeiro, F.element_at(partes, -2)
    )
    uf = F.when(brasileiro, F.element_at(partes, -2))
    return (
        df.withColumn("nome", nome)
        .withColumn("cidade", cidade)
        .withColumn("uf", uf)
        .withColumn("pais", F.when(n >= 3, pais))
        .withColumn("regiao", _regiao(F.col("uf")))
    )


def construir_dim_aeroporto(silver: DataFrame) -> DataFrame:
    """Uma linha por código ICAO, usando a descrição mais recente disponível."""
    base = silver.select(
        F.col("aeroporto_origem").alias("icao"),
        F.col("aeroporto_origem_descricao").alias("descricao"),
        F.coalesce("partida_prevista", "partida_real").alias("visto_em"),
    ).unionByName(
        silver.select(
            F.col("aeroporto_destino").alias("icao"),
            F.col("aeroporto_destino_descricao").alias("descricao"),
            F.coalesce("chegada_prevista", "chegada_real").alias("visto_em"),
        )
    )
    janela = Window.partitionBy("icao").orderBy(
        F.col("descricao").isNull().asc(), F.col("visto_em").desc_nulls_last()
    )
    resumo = base.groupBy("icao").agg(
        F.min("visto_em").alias("primeiro_registro"), F.max("visto_em").alias("ultimo_registro")
    )
    escolhido = (
        base.withColumn("_ordem", F.row_number().over(janela))
        .where("_ordem = 1")
        .select("icao", "descricao")
    )
    return (
        decompor_descricao(escolhido.join(resumo, "icao"))
        .withColumn("brasileiro", F.col("pais") == "BRASIL")
        .select(
            "icao",
            "nome",
            "cidade",
            "uf",
            "regiao",
            "pais",
            "brasileiro",
            "descricao",
            "primeiro_registro",
            "ultimo_registro",
        )
    )


def construir_dim_companhia(silver: DataFrame) -> DataFrame:
    """Uma linha por sigla ICAO de companhia, com o nome mais recente."""
    data = F.coalesce("partida_prevista", "partida_real")
    janela = Window.partitionBy("empresa_sigla").orderBy(
        F.col("empresa_nome").isNull().asc(), data.desc_nulls_last()
    )
    nomes = (
        silver.withColumn("_ordem", F.row_number().over(janela))
        .where("_ordem = 1")
        .select(F.col("empresa_sigla").alias("sigla_icao"), F.col("empresa_nome").alias("nome"))
    )
    resumo = silver.groupBy(F.col("empresa_sigla").alias("sigla_icao")).agg(
        F.count("*").alias("total_voos"),
        F.min(data).alias("primeiro_voo"),
        F.max(data).alias("ultimo_voo"),
        F.max(F.col("tipo_linha").isin("I", "G").cast("int"))
        .cast("boolean")
        .alias("opera_internacional"),
    )
    return nomes.join(resumo, "sigla_icao")


def processar_dimensoes(spark: SparkSession, config: Config | None = None) -> dict[str, int]:
    """Recria as dimensões a partir de toda a silver (são pequenas)."""
    config = config or get_config()
    silver = ler_silver(spark, config)
    contagens = {}
    for tabela, df in (
        (TABELA_AEROPORTO, construir_dim_aeroporto(silver)),
        (TABELA_COMPANHIA, construir_dim_companhia(silver)),
    ):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            config.tabela(*tabela)
        )
        contagens[tabela[1]] = spark.read.format("delta").load(config.tabela(*tabela)).count()
    logger.info("Dimensões atualizadas: %s", contagens)
    return contagens
