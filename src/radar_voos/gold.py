"""Camada gold: tabelas analíticas mensais em Delta."""

from __future__ import annotations

import logging
from collections.abc import Callable

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from radar_voos.config import Config, get_config
from radar_voos.dimensoes import TABELA_AEROPORTO, processar_dimensoes
from radar_voos.silver import ler_silver

logger = logging.getLogger(__name__)

# Códigos de tipo de linha da ANAC para voos domésticos de passageiros.
TIPOS_LINHA_DOMESTICOS = ["N", "R", "H"]
NOMES_DIA = {
    1: "domingo",
    2: "segunda",
    3: "terça",
    4: "quarta",
    5: "quinta",
    6: "sexta",
    7: "sábado",
}


def _pct(parte: Column, total: Column) -> Column:
    return F.round(F.when(total > 0, parte * 100.0 / total), 2)


def _metricas_base() -> list[Column]:
    """Contagens e indicadores padrão usados em várias tabelas gold."""
    programado = ~F.col("flag_voo_extra")
    realizado = programado & (F.col("situacao_voo") == "REALIZADO")
    atrasado = programado & F.coalesce(F.col("flag_atrasado"), F.lit(False))
    atraso_positivo = F.when(realizado, F.greatest(F.col("atraso_partida_min"), F.lit(0)))
    return [
        F.count("*").alias("total_voos"),
        F.sum(programado.cast("int")).alias("voos_programados"),
        F.sum(F.col("flag_voo_extra").cast("int")).alias("voos_extras"),
        F.sum(realizado.cast("int")).alias("realizados"),
        F.sum(F.col("flag_cancelado").cast("int")).alias("cancelados"),
        F.sum(atrasado.cast("int")).alias("atrasados"),
        F.round(F.avg(atraso_positivo), 2).alias("atraso_medio_min"),
        F.round(F.avg(F.when(atrasado, F.col("atraso_partida_min"))), 2).alias(
            "atraso_medio_dos_atrasados_min"
        ),
    ]


def _com_percentuais(df: DataFrame) -> DataFrame:
    base = F.col("voos_programados")
    return (
        df.withColumn("no_horario", F.col("realizados") - F.col("atrasados"))
        .withColumn("pct_no_horario", _pct(F.col("no_horario"), base))
        .withColumn("pct_atrasado", _pct(F.col("atrasados"), base))
        .withColumn("pct_cancelado", _pct(F.col("cancelados"), base))
    )


def _rank(ordem: Column, particao: list[str], filtro: Column | None = None) -> Column:
    janela = Window.partitionBy(*particao).orderBy(ordem)
    rank = F.rank().over(janela)
    return rank if filtro is None else F.when(filtro, rank)


def pontualidade_companhia(silver: DataFrame) -> DataFrame:
    """Pontualidade por companhia aérea por mês."""
    agregado = silver.groupBy("ano", "mes", "empresa_sigla").agg(
        F.max("empresa_nome").alias("empresa_nome"), *_metricas_base()
    )
    return _com_percentuais(agregado)


def ranking_aeroportos(
    silver: DataFrame, dim_aeroporto: DataFrame | None = None, min_voos: int = 300
) -> DataFrame:
    """Atrasos e cancelamentos por aeroporto de origem, com rankings."""
    agregado = _com_percentuais(
        silver.groupBy("ano", "mes", F.col("aeroporto_origem").alias("icao")).agg(*_metricas_base())
    )
    volume = F.col("voos_programados") >= min_voos
    resultado = (
        agregado.withColumn("rank_atrasos", _rank(F.col("atrasados").desc(), ["ano", "mes"]))
        .withColumn("rank_cancelamentos", _rank(F.col("cancelados").desc(), ["ano", "mes"]))
        .withColumn("rank_pct_atraso", _rank(F.col("pct_atrasado").desc(), ["ano", "mes"], volume))
    )
    if dim_aeroporto is not None:
        resultado = resultado.join(
            dim_aeroporto.select("icao", "nome", "cidade", "uf"), "icao", "left"
        )
    return resultado


def ranking_rotas(silver: DataFrame, min_voos: int = 300) -> DataFrame:
    """Rotas origem-destino mais movimentadas e mais atrasadas."""
    agregado = _com_percentuais(
        silver.groupBy("ano", "mes", "aeroporto_origem", "aeroporto_destino").agg(*_metricas_base())
    ).withColumn("rota", F.concat_ws("-", "aeroporto_origem", "aeroporto_destino"))
    volume = F.col("voos_programados") >= min_voos
    return agregado.withColumn(
        "rank_movimento", _rank(F.col("voos_programados").desc(), ["ano", "mes"])
    ).withColumn("rank_pct_atraso", _rank(F.col("pct_atrasado").desc(), ["ano", "mes"], volume))


def atraso_por_hora_dia(silver: DataFrame) -> DataFrame:
    """Atraso médio por hora prevista de partida e dia da semana (voos domésticos)."""
    domesticos = silver.where(
        F.col("tipo_linha").isin(*TIPOS_LINHA_DOMESTICOS) & ~F.col("flag_voo_extra")
    )
    nome_dia = F.create_map(*[x for k, v in NOMES_DIA.items() for x in (F.lit(k), F.lit(v))])
    return _com_percentuais(
        domesticos.withColumn("dia_semana", F.dayofweek("partida_prevista"))
        .withColumn("hora", F.hour("partida_prevista"))
        .groupBy("ano", "mes", "dia_semana", "hora")
        .agg(*_metricas_base())
    ).withColumn("nome_dia", nome_dia[F.col("dia_semana")])


def principais_justificativas(silver: DataFrame) -> DataFrame:
    """Justificativas informadas para atrasos e cancelamentos."""
    categoria = F.when(F.col("flag_cancelado"), "cancelamento").when(
        F.col("flag_atrasado"), "atraso"
    )
    base = silver.where(F.col("justificativa").isNotNull()).withColumn("categoria", categoria)
    base = base.where(F.col("categoria").isNotNull())
    agregado = base.groupBy("ano", "mes", "categoria", "justificativa").agg(
        F.count("*").alias("quantidade")
    )
    total = Window.partitionBy("ano", "mes", "categoria")
    return agregado.withColumn(
        "pct_categoria", _pct(F.col("quantidade"), F.sum("quantidade").over(total))
    ).withColumn("rank", _rank(F.col("quantidade").desc(), ["ano", "mes", "categoria"]))


def tabelas_gold(
    silver_mes: DataFrame, dim_aeroporto: DataFrame | None, min_voos: int
) -> dict[str, DataFrame]:
    """Todas as tabelas gold calculadas para o recorte recebido."""
    construtores: dict[str, Callable[[], DataFrame]] = {
        "pontualidade_companhia_mensal": lambda: pontualidade_companhia(silver_mes),
        "ranking_aeroportos_mensal": lambda: ranking_aeroportos(
            silver_mes, dim_aeroporto, min_voos
        ),
        "rotas_mensal": lambda: ranking_rotas(silver_mes, min_voos),
        "atraso_hora_dia_semana_mensal": lambda: atraso_por_hora_dia(silver_mes),
        "justificativas_mensal": lambda: principais_justificativas(silver_mes),
    }
    return {nome: construir() for nome, construir in construtores.items()}


def processar_gold(
    spark: SparkSession, ano: int, mes: int, config: Config | None = None
) -> dict[str, int]:
    """Recalcula dimensões e a partição do mês em todas as tabelas gold."""
    config = config or get_config()
    processar_dimensoes(spark, config)
    silver_mes = (
        ler_silver(spark, config).where((F.col("ano") == ano) & (F.col("mes") == mes)).cache()
    )
    dim_aeroporto = spark.read.format("delta").load(config.tabela(*TABELA_AEROPORTO))
    min_voos = int(config.secao("gold")["min_voos_ranking"])
    contagens = {}
    for nome, df in tabelas_gold(silver_mes, dim_aeroporto, min_voos).items():
        caminho = config.tabela("gold", nome)
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"ano = {ano} AND mes = {mes}")
            .partitionBy("ano", "mes")
            .save(caminho)
        )
        contagens[nome] = (
            spark.read.format("delta")
            .load(caminho)
            .where((F.col("ano") == ano) & (F.col("mes") == mes))
            .count()
        )
    silver_mes.unpersist()
    logger.info("Gold %04d-%02d: %s", ano, mes, contagens)
    return contagens


def ler_gold(spark: SparkSession, nome: str, config: Config | None = None) -> DataFrame:
    """Lê uma tabela gold pelo nome."""
    return spark.read.format("delta").load((config or get_config()).tabela("gold", nome))
