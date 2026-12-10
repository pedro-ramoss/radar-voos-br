"""CLI do pipeline: executa etapas para um mês ou faz backfill de um intervalo.

Exemplos::

    python -m radar_voos.pipeline run-month --ano 2024 --mes 1
    python -m radar_voos.pipeline backfill --inicio 2023-01 --fim 2024-12
    python -m radar_voos.pipeline etapa silver --ano 2024 --mes 1
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Iterator
from typing import Any

from radar_voos.config import Config, get_config
from radar_voos.logs import configurar_logging

logger = logging.getLogger("radar_voos.pipeline")

ETAPAS = ["ingestao", "bronze", "silver", "checar_silver", "gold", "checar_gold"]


def parse_mes_referencia(texto: str) -> tuple[int, int]:
    """'2024-01' -> (2024, 1)."""
    try:
        ano_txt, mes_txt = texto.strip().split("-")
        ano, mes = int(ano_txt), int(mes_txt)
    except ValueError as erro:
        raise ValueError(f"Mês de referência inválido: {texto!r} (use AAAA-MM)") from erro
    if not 1 <= mes <= 12 or ano < 2000:
        raise ValueError(f"Mês de referência fora do intervalo: {texto!r}")
    return ano, mes


def meses_entre(inicio: str, fim: str) -> Iterator[tuple[int, int]]:
    """Todos os meses de `inicio` a `fim`, inclusive."""
    ano, mes = parse_mes_referencia(inicio)
    ano_fim, mes_fim = parse_mes_referencia(fim)
    if (ano, mes) > (ano_fim, mes_fim):
        raise ValueError("Início do backfill é posterior ao fim")
    while (ano, mes) <= (ano_fim, mes_fim):
        yield ano, mes
        ano, mes = (ano + 1, 1) if mes == 12 else (ano, mes + 1)


def executar_etapa(etapa: str, ano: int, mes: int, config: Config | None = None) -> Any:
    """Executa uma etapa isolada (é o que cada task do Airflow chama)."""
    config = config or get_config()
    if etapa == "ingestao":
        from radar_voos.ingestao import ingerir_mes, resultado_como_dict

        return resultado_como_dict(ingerir_mes(ano, mes, config))

    from radar_voos.spark import criar_spark

    spark = criar_spark(config)
    if etapa == "bronze":
        from radar_voos.bronze import processar_bronze

        return processar_bronze(spark, ano, mes, config)
    if etapa == "silver":
        from dataclasses import asdict

        from radar_voos.silver import processar_silver

        return asdict(processar_silver(spark, ano, mes, config))
    if etapa in ("checar_silver", "checar_gold"):
        from radar_voos import qualidade

        checar = qualidade.checar_silver if etapa == "checar_silver" else qualidade.checar_gold
        relatorio = checar(spark, ano, mes, config)
        qualidade.salvar_relatorio(spark, relatorio, config)
        qualidade.validar(relatorio)
        return relatorio.status
    if etapa == "gold":
        from radar_voos.gold import processar_gold

        return processar_gold(spark, ano, mes, config)
    raise ValueError(f"Etapa desconhecida: {etapa}")


def executar_mes(ano: int, mes: int, config: Config | None = None) -> dict[str, Any]:
    """Roda todas as etapas para um mês, na ordem da DAG."""
    resultados = {}
    for etapa in ETAPAS:
        logger.info("=== %04d-%02d | etapa %s ===", ano, mes, etapa)
        resultados[etapa] = executar_etapa(etapa, ano, mes, config)
    logger.info("Mês %04d-%02d concluído: %s", ano, mes, resultados)
    return resultados


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada da linha de comando."""
    configurar_logging()
    parser = argparse.ArgumentParser(prog="radar-voos", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="comando", required=True)

    p_mes = sub.add_parser("run-month", help="Executa o pipeline completo para um mês")
    p_mes.add_argument("--ano", type=int, required=True)
    p_mes.add_argument("--mes", type=int, required=True)

    p_back = sub.add_parser("backfill", help="Executa vários meses em sequência")
    p_back.add_argument("--inicio", required=True, help="AAAA-MM")
    p_back.add_argument("--fim", required=True, help="AAAA-MM")

    p_etapa = sub.add_parser("etapa", help="Executa apenas uma etapa")
    p_etapa.add_argument("nome", choices=ETAPAS)
    p_etapa.add_argument("--ano", type=int, required=True)
    p_etapa.add_argument("--mes", type=int, required=True)

    args = parser.parse_args(argv)
    if args.comando == "run-month":
        executar_mes(args.ano, args.mes)
    elif args.comando == "backfill":
        meses = list(meses_entre(args.inicio, args.fim))
        logger.info("Backfill de %d meses: %s a %s", len(meses), args.inicio, args.fim)
        for ano, mes in meses:
            executar_mes(ano, mes)
    else:
        executar_etapa(args.nome, args.ano, args.mes)
    return 0


if __name__ == "__main__":
    sys.exit(main())
