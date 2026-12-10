"""Camada silver: schema padrão, tipagem, colunas calculadas, quarentena e MERGE."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from radar_voos.bronze import COLUNAS_METADADOS, ler_bronze
from radar_voos.config import Config, get_config
from radar_voos.layouts import COLUNAS_PADRAO, MAPEAMENTOS

logger = logging.getLogger(__name__)

TABELA_VOOS = ("silver", "voos")
TABELA_QUARENTENA = ("silver", "quarentena")

COLUNAS_DATA_HORA = ["partida_prevista", "partida_real", "chegada_prevista", "chegada_real"]
FORMATOS_DATA_HORA = [
    "dd/MM/yyyy HH:mm",
    "dd/MM/yyyy HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
]
FORMATOS_REFERENCIA = ["yyyy-MM-dd", "dd/MM/yyyy HH:mm:ss", "dd/MM/yyyy"]
COLUNAS_CODIGO = ["empresa_sigla", "aeroporto_origem", "aeroporto_destino", "tipo_linha"]
SITUACOES_VALIDAS = ["REALIZADO", "CANCELADO"]
MOTIVO_DUPLICADO = "registro_duplicado"

COLUNAS_SILVER = [
    "id_voo",
    *COLUNAS_PADRAO,
    "atraso_partida_min",
    "atraso_chegada_min",
    "duracao_prevista_min",
    "duracao_real_min",
    "flag_atrasado",
    "flag_cancelado",
    "flag_voo_extra",
    "layout_origem",
    "arquivo_origem",
    "hash_arquivo",
    "hash_registro",
    "data_processamento",
    "ano",
    "mes",
]
COLUNAS_QUARENTENA = [
    *COLUNAS_SILVER[:-2],
    *[f"{c}_original" for c in COLUNAS_DATA_HORA],
    "motivo_rejeicao",
    "ano",
    "mes",
]


@dataclass(frozen=True)
class Regras:
    """Parâmetros das regras de negócio (vêm do config.yaml)."""

    limite_atraso_min: int = 15
    atraso_minimo_plausivel_min: int = -720
    atraso_maximo_plausivel_min: int = 2880

    @classmethod
    def do_config(cls, config: Config) -> Regras:
        r = config.secao("regras")
        return cls(
            int(r["limite_atraso_min"]),
            int(r["atraso_minimo_plausivel_min"]),
            int(r["atraso_maximo_plausivel_min"]),
        )


@dataclass
class ResultadoSilver:
    """Contagens de uma execução da silver."""

    linhas_bronze: int
    linhas_validas: int
    linhas_quarentena: int
    duplicadas: int


# ---------------------------------------------------------------------------
# Transformações puras (testáveis com DataFrames pequenos)
# ---------------------------------------------------------------------------


def padronizar_colunas(df: DataFrame, layout: str) -> DataFrame:
    """Renomeia as colunas cruas do layout para o schema padrão (faltantes viram nulo)."""
    if layout not in MAPEAMENTOS:
        raise ValueError(f"Layout sem mapeamento: {layout}")
    origem_por_destino: dict[str, str] = {}
    for origem, destino in MAPEAMENTOS[layout].items():
        if origem in df.columns:
            origem_por_destino.setdefault(destino, origem)
    selecao = [
        (F.col(origem_por_destino[c]) if c in origem_por_destino else F.lit(None))
        .cast("string")
        .alias(c)
        for c in COLUNAS_PADRAO
    ]
    extras = [c for c in [*COLUNAS_METADADOS, "ano", "mes"] if c in df.columns]
    return df.select(*selecao, *extras)


def limpar_textos(df: DataFrame) -> DataFrame:
    """Trim, string vazia -> nulo e códigos em maiúsculas."""
    colunas = []
    for c in df.columns:
        if c in COLUNAS_PADRAO:
            limpo = F.trim(F.col(c))
            limpo = F.when(limpo == "", None).otherwise(limpo)
            if c in COLUNAS_CODIGO or c == "situacao_voo":
                limpo = F.upper(limpo)
            if c in ("situacao_partida", "situacao_chegada"):
                limpo = F.regexp_replace(limpo, r">\s+", ">")
            if c == "justificativa":
                limpo = F.when(F.upper(limpo).isin("N/A", "NA", "-"), None).otherwise(limpo)
            colunas.append(limpo.alias(c))
        else:
            colunas.append(F.col(c))
    return df.select(*colunas)


def _parse_multi(coluna: str, formatos: list[str]) -> Column:
    return F.coalesce(*[F.try_to_timestamp(F.col(coluna), F.lit(f)) for f in formatos])


def converter_tipos(df: DataFrame) -> DataFrame:
    """Converte datas/horas para timestamp, guardando o texto original para auditoria."""
    for c in COLUNAS_DATA_HORA:
        df = df.withColumn(f"{c}_original", F.col(c)).withColumn(
            c, _parse_multi(f"{c}_original", FORMATOS_DATA_HORA)
        )
    return df.withColumn(
        "data_referencia", F.to_date(_parse_multi("data_referencia", FORMATOS_REFERENCIA))
    ).withColumn("numero_assentos", F.expr("try_cast(numero_assentos AS INT)"))


def _minutos(fim: str, inicio: str) -> Column:
    return ((F.unix_timestamp(F.col(fim)) - F.unix_timestamp(F.col(inicio))) / 60).cast("int")


def calcular_colunas(df: DataFrame, regras: Regras | None = None) -> DataFrame:
    """Atrasos, durações, flags e chave do voo."""
    regras = regras or Regras()
    cancelado = F.col("situacao_voo") == "CANCELADO"
    atraso_partida = _minutos("partida_real", "partida_prevista")
    chave_partida = F.date_format(
        F.coalesce(F.col("partida_prevista"), F.col("partida_real")), "yyyy-MM-dd HH:mm"
    )
    chave = F.concat_ws(
        "|",
        *[
            F.coalesce(F.col(c), F.lit(""))
            for c in (
                "empresa_sigla",
                "numero_voo",
                "codigo_di",
                "aeroporto_origem",
                "aeroporto_destino",
            )
        ],
        F.coalesce(chave_partida, F.lit("")),
    )
    negocio = list(COLUNAS_PADRAO)
    return (
        df.withColumn("atraso_partida_min", atraso_partida)
        .withColumn("atraso_chegada_min", _minutos("chegada_real", "chegada_prevista"))
        .withColumn("duracao_prevista_min", _minutos("chegada_prevista", "partida_prevista"))
        .withColumn("duracao_real_min", _minutos("chegada_real", "partida_real"))
        .withColumn("flag_cancelado", F.coalesce(cancelado, F.lit(False)))
        .withColumn(
            "flag_atrasado",
            F.when(cancelado, F.lit(False))
            .when(atraso_partida.isNull(), F.lit(None).cast("boolean"))
            .otherwise(atraso_partida > regras.limite_atraso_min),
        )
        .withColumn(
            "flag_voo_extra",
            F.col("partida_prevista").isNull() & (F.col("situacao_voo") == "REALIZADO"),
        )
        .withColumn("id_voo", F.sha2(chave, 256))
        .withColumn(
            "hash_registro",
            F.sha2(
                F.concat_ws(
                    "|", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in negocio]
                ),
                256,
            ),
        )
    )


def motivo_rejeicao(ano: int, mes: int, regras: Regras | None = None) -> Column:
    """Primeira regra violada pelo registro (nulo = registro válido)."""
    regras = regras or Regras()
    inicio_periodo = F.lit(date(ano, mes, 1)) - F.expr("INTERVAL 31 DAYS")
    fim_periodo = F.add_months(F.lit(date(ano, mes, 1)), 1) + F.expr("INTERVAL 31 DAYS")
    partida_ref = F.coalesce(F.col("partida_prevista"), F.col("partida_real"))
    data_invalida = None
    for c in COLUNAS_DATA_HORA:
        cond = F.col(f"{c}_original").isNotNull() & F.col(c).isNull()
        data_invalida = cond if data_invalida is None else data_invalida | cond
    realizado = F.col("situacao_voo") == "REALIZADO"
    return (
        F.when(F.col("empresa_sigla").isNull(), "companhia_vazia")
        .when(F.col("aeroporto_origem").isNull(), "aeroporto_origem_vazio")
        .when(F.col("aeroporto_destino").isNull(), "aeroporto_destino_vazio")
        .when(data_invalida, "data_invalida")
        .when(F.col("partida_prevista").isNull() & F.col("partida_real").isNull(), "sem_horario")
        .when(
            ~F.coalesce(F.col("situacao_voo").isin(*SITUACOES_VALIDAS), F.lit(False)),
            "situacao_desconhecida",
        )
        .when(
            realizado & (F.col("partida_real").isNull() | F.col("chegada_real").isNull()),
            "realizado_sem_horario_real",
        )
        .when((partida_ref < inicio_periodo) | (partida_ref >= fim_periodo), "data_fora_do_periodo")
        .when(F.col("chegada_real") < F.col("partida_real"), "chegada_antes_da_partida")
        .when(
            F.col("chegada_prevista") < F.col("partida_prevista"),
            "chegada_prevista_antes_da_partida",
        )
        .when(
            (F.col("atraso_partida_min") < regras.atraso_minimo_plausivel_min)
            | (F.col("atraso_partida_min") > regras.atraso_maximo_plausivel_min),
            "atraso_implausivel",
        )
        .when(F.col("duracao_real_min") > 24 * 60, "duracao_implausivel")
    )


def separar_quarentena(
    df: DataFrame, ano: int, mes: int, regras: Regras | None = None
) -> tuple[DataFrame, DataFrame]:
    """Divide em (válidos, quarentena) aplicando as regras de qualidade."""
    marcado = df.withColumn("motivo_rejeicao", motivo_rejeicao(ano, mes, regras))
    validos = marcado.where(F.col("motivo_rejeicao").isNull()).drop("motivo_rejeicao")
    quarentena = marcado.where(F.col("motivo_rejeicao").isNotNull())
    return validos, quarentena


def deduplicar(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Mantém um registro por id_voo (prioriza REALIZADO e o mais completo)."""
    completude = sum(F.col(c).isNotNull().cast("int") for c in COLUNAS_PADRAO)
    janela = Window.partitionBy("id_voo").orderBy(
        (F.col("situacao_voo") == "REALIZADO").desc(),
        completude.desc(),
        F.col("hash_registro"),
    )
    numerado = df.withColumn("_ordem", F.row_number().over(janela))
    unicos = numerado.where(F.col("_ordem") == 1).drop("_ordem")
    duplicados = (
        numerado.where(F.col("_ordem") > 1)
        .drop("_ordem")
        .withColumn("motivo_rejeicao", F.lit(MOTIVO_DUPLICADO))
    )
    return unicos, duplicados


def transformar(
    bronze: DataFrame, ano: int, mes: int, regras: Regras | None = None
) -> tuple[DataFrame, DataFrame]:
    """Pipeline completo bronze -> (silver, quarentena) para um mês."""
    layouts = [r["layout_origem"] for r in bronze.select("layout_origem").distinct().collect()]
    if len(layouts) != 1:
        raise ValueError(f"Esperado um layout por mês, encontrado: {layouts}")
    df = calcular_colunas(
        converter_tipos(limpar_textos(padronizar_colunas(bronze, layouts[0]))), regras
    )
    df = df.withColumn("data_processamento", F.current_timestamp())
    validos, rejeitados = separar_quarentena(df, ano, mes, regras)
    unicos, duplicados = deduplicar(validos)
    quarentena = rejeitados.unionByName(duplicados)
    return unicos.select(*COLUNAS_SILVER), quarentena.select(*COLUNAS_QUARENTENA)


# ---------------------------------------------------------------------------
# Escrita em Delta
# ---------------------------------------------------------------------------


def merge_silver(spark: SparkSession, df: DataFrame, caminho: str, ano: int, mes: int) -> None:
    """Upsert por id_voo restrito à partição do mês; apaga o que sumiu da fonte."""
    if not DeltaTable.isDeltaTable(spark, caminho):
        logger.info("Criando tabela silver em %s", caminho)
        df.limit(0).write.format("delta").partitionBy("ano", "mes").save(caminho)
    particao_alvo = f"t.ano = {ano} AND t.mes = {mes}"
    (
        DeltaTable.forPath(spark, caminho)
        .alias("t")
        .merge(df.alias("s"), f"t.id_voo = s.id_voo AND {particao_alvo}")
        .whenMatchedUpdateAll(condition="t.hash_registro <> s.hash_registro")
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=particao_alvo)
        .execute()
    )


def gravar_quarentena(df: DataFrame, caminho: str, ano: int, mes: int) -> None:
    """Sobrescreve a partição do mês na quarentena (idempotente)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ano = {ano} AND mes = {mes}")
        .partitionBy("ano", "mes")
        .save(caminho)
    )


def processar_silver(
    spark: SparkSession, ano: int, mes: int, config: Config | None = None
) -> ResultadoSilver:
    """Bronze -> silver + quarentena para um mês."""
    config = config or get_config()
    bronze = ler_bronze(spark, ano, mes, config).cache()
    linhas_bronze = bronze.count()
    if linhas_bronze == 0:
        raise ValueError(f"Bronze vazia para {ano:04d}-{mes:02d}")
    silver, quarentena = transformar(bronze, ano, mes, Regras.do_config(config))
    silver = silver.cache()
    quarentena = quarentena.cache()

    merge_silver(spark, silver, config.tabela(*TABELA_VOOS), ano, mes)
    gravar_quarentena(quarentena, config.tabela(*TABELA_QUARENTENA), ano, mes)

    resultado = ResultadoSilver(
        linhas_bronze=linhas_bronze,
        linhas_validas=silver.count(),
        linhas_quarentena=quarentena.count(),
        duplicadas=quarentena.where(F.col("motivo_rejeicao") == MOTIVO_DUPLICADO).count(),
    )
    for df in (bronze, silver, quarentena):
        df.unpersist()
    logger.info("Silver %04d-%02d: %s", ano, mes, resultado)
    return resultado


def ler_silver(spark: SparkSession, config: Config | None = None) -> DataFrame:
    """Tabela silver completa."""
    return spark.read.format("delta").load((config or get_config()).tabela(*TABELA_VOOS))


def ler_quarentena(spark: SparkSession, config: Config | None = None) -> DataFrame:
    """Tabela de quarentena completa."""
    return spark.read.format("delta").load((config or get_config()).tabela(*TABELA_QUARENTENA))
