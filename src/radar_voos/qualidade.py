"""Checagens de qualidade entre camadas, com relatório por execução."""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from radar_voos.bronze import ler_bronze
from radar_voos.config import Config, get_config
from radar_voos.gold import ler_gold
from radar_voos.silver import ler_quarentena, ler_silver

logger = logging.getLogger(__name__)

TABELA_RELATORIOS = ("qualidade", "execucoes")
COLUNAS_OBRIGATORIAS = [
    "id_voo",
    "empresa_sigla",
    "aeroporto_origem",
    "aeroporto_destino",
    "situacao_voo",
    "flag_cancelado",
    "ano",
    "mes",
]
COLUNAS_PCT = {
    "pontualidade_companhia_mensal": ["pct_no_horario", "pct_atrasado", "pct_cancelado"],
    "ranking_aeroportos_mensal": ["pct_no_horario", "pct_atrasado", "pct_cancelado"],
    "rotas_mensal": ["pct_no_horario", "pct_atrasado", "pct_cancelado"],
    "atraso_hora_dia_semana_mensal": ["pct_no_horario", "pct_atrasado", "pct_cancelado"],
    "justificativas_mensal": ["pct_categoria"],
}


class QualidadeFalhou(RuntimeError):
    """Uma ou mais checagens críticas falharam."""


@dataclass
class Checagem:
    """Resultado de uma checagem individual."""

    nome: str
    critica: bool
    passou: bool
    valor: Any
    esperado: str
    detalhe: str = ""


@dataclass
class Relatorio:
    """Relatório de qualidade de uma etapa para um mês."""

    ano: int
    mes: int
    etapa: str
    execucao_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    executado_em: str = field(
        default_factory=lambda: datetime.now(UTC).isoformat(timespec="seconds")
    )
    checagens: list[Checagem] = field(default_factory=list)

    @property
    def status(self) -> str:
        if any(c.critica and not c.passou for c in self.checagens):
            return "FALHA"
        if any(not c.passou for c in self.checagens):
            return "ALERTA"
        return "OK"

    def adicionar(self, checagem: Checagem) -> None:
        nivel = (
            logging.INFO
            if checagem.passou
            else (logging.ERROR if checagem.critica else logging.WARNING)
        )
        logger.log(
            nivel,
            "[%s] %s: valor=%s esperado=%s %s",
            "OK" if checagem.passou else "FALHOU",
            checagem.nome,
            checagem.valor,
            checagem.esperado,
            checagem.detalhe,
        )
        self.checagens.append(checagem)

    def como_dict(self) -> dict[str, Any]:
        dados = asdict(self)
        dados["status"] = self.status
        return dados


# ---------------------------------------------------------------------------
# Checagens reutilizáveis
# ---------------------------------------------------------------------------


def checar_nulos(df: DataFrame, colunas: list[str]) -> dict[str, int]:
    """Quantidade de nulos por coluna."""
    linha = df.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in colunas]).first()
    return {c: int(linha[c] or 0) for c in colunas}


def checar_percentuais(df: DataFrame, colunas: list[str]) -> int:
    """Linhas com algum percentual fora de [0, 100]."""
    fora = None
    for c in colunas:
        cond = (F.col(c) < 0) | (F.col(c) > 100)
        fora = cond if fora is None else fora | cond
    return df.where(fora).count()


def _particao(df: DataFrame, ano: int, mes: int) -> DataFrame:
    return df.where((F.col("ano") == ano) & (F.col("mes") == mes))


def checar_silver(
    spark: SparkSession, ano: int, mes: int, config: Config | None = None
) -> Relatorio:
    """Bronze vs. silver + quarentena, nulos obrigatórios, unicidade e taxa de quarentena."""
    config = config or get_config()
    limites = config.secao("qualidade")
    limite_atraso = int(config.secao("regras")["limite_atraso_min"])
    relatorio = Relatorio(ano, mes, "silver")

    n_bronze = ler_bronze(spark, ano, mes, config).count()
    silver = _particao(ler_silver(spark, config), ano, mes).cache()
    n_silver = silver.count()
    n_quarentena = _particao(ler_quarentena(spark, config), ano, mes).count()

    relatorio.adicionar(
        Checagem(
            "volume_minimo_bronze",
            True,
            n_bronze >= limites["min_linhas_bronze"],
            n_bronze,
            f">= {limites['min_linhas_bronze']}",
        )
    )
    relatorio.adicionar(
        Checagem(
            "bronze_igual_silver_mais_quarentena",
            True,
            n_bronze == n_silver + n_quarentena,
            {"bronze": n_bronze, "silver": n_silver, "quarentena": n_quarentena},
            "bronze == silver + quarentena",
        )
    )

    nulos = checar_nulos(silver, COLUNAS_OBRIGATORIAS)
    relatorio.adicionar(
        Checagem(
            "nulos_em_colunas_obrigatorias", True, sum(nulos.values()) == 0, nulos, "0 por coluna"
        )
    )

    sem_partida = silver.where(
        F.col("partida_prevista").isNull() & F.col("partida_real").isNull()
    ).count()
    relatorio.adicionar(
        Checagem("voo_sem_nenhum_horario_de_partida", True, sem_partida == 0, sem_partida, "0")
    )

    distintos = silver.select("id_voo").distinct().count()
    relatorio.adicionar(
        Checagem("id_voo_unico", True, distintos == n_silver, n_silver - distintos, "0 duplicados")
    )

    incoerentes = silver.where(
        F.col("flag_atrasado") & (F.col("atraso_partida_min") <= limite_atraso)
    ).count()
    relatorio.adicionar(
        Checagem("flag_atrasado_coerente", True, incoerentes == 0, incoerentes, "0")
    )

    pct_quarentena = round(100.0 * n_quarentena / n_bronze, 3) if n_bronze else 0.0
    relatorio.adicionar(
        Checagem(
            "pct_quarentena_critico",
            True,
            pct_quarentena <= limites["max_pct_quarentena_critico"],
            pct_quarentena,
            f"<= {limites['max_pct_quarentena_critico']}%",
        )
    )
    relatorio.adicionar(
        Checagem(
            "pct_quarentena_alerta",
            False,
            pct_quarentena <= limites["max_pct_quarentena_alerta"],
            pct_quarentena,
            f"<= {limites['max_pct_quarentena_alerta']}%",
        )
    )

    motivos = {
        r["motivo_rejeicao"]: r["count"]
        for r in _particao(ler_quarentena(spark, config), ano, mes)
        .groupBy("motivo_rejeicao")
        .count()
        .collect()
    }
    relatorio.adicionar(Checagem("motivos_quarentena", False, True, motivos, "informativo"))
    silver.unpersist()
    return relatorio


def checar_gold(spark: SparkSession, ano: int, mes: int, config: Config | None = None) -> Relatorio:
    """Percentuais em [0, 100], soma dos percentuais e conciliação com a silver."""
    config = config or get_config()
    relatorio = Relatorio(ano, mes, "gold")
    for tabela, colunas in COLUNAS_PCT.items():
        fora = checar_percentuais(_particao(ler_gold(spark, tabela, config), ano, mes), colunas)
        relatorio.adicionar(
            Checagem(
                f"percentuais_validos_{tabela}", True, fora == 0, fora, "0 linhas fora de [0, 100]"
            )
        )

    pontualidade = _particao(ler_gold(spark, "pontualidade_companhia_mensal", config), ano, mes)
    soma_ruim = pontualidade.where(
        (F.col("voos_programados") > 0)
        & (
            F.abs(F.col("pct_no_horario") + F.col("pct_atrasado") + F.col("pct_cancelado") - 100)
            > 0.05
        )
    ).count()
    relatorio.adicionar(
        Checagem("soma_percentuais_pontualidade_100", True, soma_ruim == 0, soma_ruim, "0 linhas")
    )

    total_gold = pontualidade.agg(F.sum("total_voos")).first()[0] or 0
    total_silver = _particao(ler_silver(spark, config), ano, mes).count()
    relatorio.adicionar(
        Checagem(
            "gold_concilia_com_silver",
            True,
            total_gold == total_silver,
            {"gold": total_gold, "silver": total_silver},
            "iguais",
        )
    )

    sem_dim = (
        _particao(ler_gold(spark, "ranking_aeroportos_mensal", config), ano, mes)
        .where(F.col("nome").isNull())
        .count()
    )
    relatorio.adicionar(
        Checagem("aeroportos_sem_descricao", False, sem_dim == 0, sem_dim, "0 (informativo)")
    )
    return relatorio


# ---------------------------------------------------------------------------
# Persistência do relatório
# ---------------------------------------------------------------------------


def salvar_relatorio(
    spark: SparkSession, relatorio: Relatorio, config: Config | None = None
) -> Path:
    """Grava o relatório em JSON e acrescenta as linhas na tabela Delta de execuções."""
    config = config or get_config()
    diretorio = config.qualidade_dir / f"ano={relatorio.ano:04d}" / f"mes={relatorio.mes:02d}"
    diretorio.mkdir(parents=True, exist_ok=True)
    carimbo = relatorio.executado_em.replace(":", "").replace("-", "")
    caminho = diretorio / f"{relatorio.etapa}_{carimbo}_{relatorio.execucao_id}.json"
    caminho.write_text(
        json.dumps(relatorio.como_dict(), ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    linhas = [
        (
            relatorio.execucao_id,
            relatorio.executado_em,
            relatorio.etapa,
            relatorio.ano,
            relatorio.mes,
            relatorio.status,
            c.nome,
            c.critica,
            c.passou,
            json.dumps(c.valor, ensure_ascii=False, default=str),
            c.esperado,
        )
        for c in relatorio.checagens
    ]
    esquema = (
        "execucao_id string, executado_em string, etapa string, ano int, mes int, "
        "status string, checagem string, critica boolean, passou boolean, "
        "valor string, esperado string"
    )
    spark.createDataFrame(linhas, esquema).write.format("delta").mode("append").save(
        config.tabela(*TABELA_RELATORIOS)
    )
    logger.info("Relatório de qualidade (%s) salvo em %s", relatorio.status, caminho)
    return caminho


def validar(relatorio: Relatorio) -> None:
    """Lança QualidadeFalhou se alguma checagem crítica não passou."""
    falhas = [c.nome for c in relatorio.checagens if c.critica and not c.passou]
    if falhas:
        raise QualidadeFalhou(
            f"Checagens críticas falharam em {relatorio.etapa} "
            f"{relatorio.ano:04d}-{relatorio.mes:02d}: {falhas}"
        )
