"""DAG mensal do Radar Voos BR: ANAC (VRA) -> landing -> bronze -> silver -> gold.

* Cada execução processa o mês do intervalo de dados (``data_interval_start``).
  A execução agendada para 01/02 processa janeiro, por exemplo.
* O parâmetro ``mes_referencia`` (AAAA-MM) permite rodar um mês específico pela UI.
* Backfill: ``airflow backfill create --dag-id radar_voos_mensal
  --from-date 2023-01-01 --to-date 2024-12-01``.
* Todas as tasks são idempotentes: a ingestão pula arquivos inalterados, a bronze e a gold
  sobrescrevem apenas a partição do mês e a silver usa MERGE.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from itertools import pairwise

import pendulum
from airflow.sdk import CronDataIntervalTimetable, Param, PokeReturnValue, dag, task

logger = logging.getLogger(__name__)

# ...e as tasks que escrevem no Delta passam por um pool de 1 slot (criado no airflow-init),
# evitando MERGEs concorrentes na mesma tabela.
POOL_SPARK = "spark_delta"

PADRAO_TASK = {
    "owner": "radar-voos-br",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}


def _rodar(etapa: str, referencia: dict[str, int]):
    """Executa uma etapa do pipeline (import tardio para não pesar o parse da DAG)."""
    from radar_voos.logs import configurar_logging
    from radar_voos.pipeline import executar_etapa

    configurar_logging()
    return executar_etapa(etapa, referencia["ano"], referencia["mes"])


@dag(
    dag_id="radar_voos_mensal",
    description="Lakehouse mensal dos voos regulares do Brasil (VRA/ANAC)",
    # Intervalo mensal explícito: a execução de 01/02 tem data_interval_start = 01/01.
    schedule=CronDataIntervalTimetable("0 6 1 * *", timezone="UTC"),
    start_date=pendulum.datetime(2019, 1, 1, tz="UTC"),
    # Sem catchup automático: o histórico é carregado sob demanda com backfill,
    # evitando disparar dezenas de execuções ao subir o ambiente pela primeira vez.
    catchup=False,
    # O sensor pode esperar dias pela ANAC sem travar backfills de outros meses...
    max_active_runs=3,
    default_args=PADRAO_TASK,
    params={
        "mes_referencia": Param(
            "",
            type="string",
            pattern=r"^(\d{4}-(0[1-9]|1[0-2]))?$",
            description="AAAA-MM. Vazio = mês do intervalo de dados da execução.",
        )
    },
    tags=["anac", "vra", "delta", "lakehouse"],
    doc_md=__doc__,
)
def radar_voos_mensal():
    @task
    def resolver_mes(params: dict | None = None, data_interval_start=None) -> dict[str, int]:
        """Define o mês de referência a partir do parâmetro ou do intervalo da execução."""
        from radar_voos.pipeline import parse_mes_referencia

        texto = (params or {}).get("mes_referencia") or ""
        if texto:
            ano, mes = parse_mes_referencia(texto)
        elif data_interval_start is not None:
            ano, mes = data_interval_start.year, data_interval_start.month
        else:
            raise ValueError("Execução sem intervalo de dados: informe mes_referencia")
        logger.info("Mês de referência: %04d-%02d", ano, mes)
        return {"ano": ano, "mes": mes}

    @task.sensor(poke_interval=timedelta(hours=12), timeout=timedelta(days=45), mode="reschedule")
    def aguardar_publicacao(referencia: dict[str, int]) -> PokeReturnValue:
        """A ANAC publica o VRA com defasagem; espera o arquivo existir."""
        from radar_voos.ingestao import mes_publicado

        publicado = mes_publicado(referencia["ano"], referencia["mes"])
        return PokeReturnValue(is_done=publicado, xcom_value=referencia)

    @task
    def baixar(referencia: dict[str, int]) -> dict:
        return _rodar("ingestao", referencia)

    @task(pool=POOL_SPARK)
    def bronze(referencia: dict[str, int]) -> int:
        return _rodar("bronze", referencia)

    @task(pool=POOL_SPARK)
    def silver(referencia: dict[str, int]) -> dict:
        return _rodar("silver", referencia)

    @task(pool=POOL_SPARK)
    def checar_silver(referencia: dict[str, int]) -> str:
        return _rodar("checar_silver", referencia)

    @task(pool=POOL_SPARK)
    def gold(referencia: dict[str, int]) -> dict:
        return _rodar("gold", referencia)

    @task(pool=POOL_SPARK)
    def checar_gold(referencia: dict[str, int]) -> str:
        return _rodar("checar_gold", referencia)

    referencia = resolver_mes()
    publicado = aguardar_publicacao(referencia)
    etapas = [
        baixar(publicado),
        bronze(referencia),
        silver(referencia),
        checar_silver(referencia),
        gold(referencia),
        checar_gold(referencia),
    ]
    publicado >> etapas[0]
    for anterior, proxima in pairwise(etapas):
        anterior >> proxima


radar_voos_mensal()
