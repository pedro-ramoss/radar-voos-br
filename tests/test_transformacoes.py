"""Transformações da silver com DataFrames pequenos criados no próprio teste."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from radar_voos.layouts import COLUNAS_PADRAO, MAPEAMENTOS
from radar_voos.silver import (
    MOTIVO_DUPLICADO,
    Regras,
    calcular_colunas,
    converter_tipos,
    deduplicar,
    limpar_textos,
    padronizar_colunas,
    separar_quarentena,
    transformar,
)

BASE_V1 = {
    "sigla_icao_empresa_aerea": "GLO",
    "empresa_aerea": "GOL LINHAS AÉREAS S.A. (EX- VRG LINHAS AÉREAS S.A.)",
    "numero_voo": "1234",
    "codigo_di": "0",
    "codigo_tipo_linha": "N",
    "modelo_equipamento": "B738",
    "numero_de_assentos": "186",
    "sigla_icao_aeroporto_origem": "SBSP",
    "descricao_aeroporto_origem": "CONGONHAS - SÃO PAULO - SP - BRASIL",
    "partida_prevista": "10/01/2019 08:00",
    "partida_real": "10/01/2019 08:20",
    "sigla_icao_aeroporto_destino": "SBRJ",
    "descricao_aeroporto_destino": "SANTOS DUMONT - RIO DE JANEIRO - RJ - BRASIL",
    "chegada_prevista": "10/01/2019 09:00",
    "chegada_real": "10/01/2019 09:25",
    "situacao_voo": "REALIZADO",
    "justificativa": "",
    "referencia": "2019-01-10",
    "situacao_partida": "Atraso 30-60",
    "situacao_chegada": "Atraso 30-60",
}


def _bronze(
    spark: SparkSession,
    linhas: list[dict[str, Any]],
    layout: str = "siros_v1",
    ano: int = 2019,
    mes: int = 1,
) -> DataFrame:
    colunas = list(dict.fromkeys(k for linha in linhas for k in linha))
    registros = [
        tuple([linha.get(c) for c in colunas] + ["teste.csv", "abc", layout, ano, mes])
        for linha in linhas
    ]
    esquema = ", ".join(f"`{c}` string" for c in colunas)
    esquema += (
        ", arquivo_origem string, hash_arquivo string, layout_origem string, ano int, mes int"
    )
    return spark.createDataFrame(registros, esquema)


def _v1(**alteracoes: str | None) -> dict[str, Any]:
    return {**BASE_V1, **alteracoes}


def _processar(spark: SparkSession, linhas: list[dict[str, Any]], layout: str = "siros_v1"):
    df = padronizar_colunas(_bronze(spark, linhas, layout), layout)
    return calcular_colunas(converter_tipos(limpar_textos(df)), Regras())


# ---------------------------------------------------------------------------
# Mapeamento de layouts
# ---------------------------------------------------------------------------


def test_mapeamento_das_duas_versoes_gera_mesmo_schema(spark: SparkSession) -> None:
    v1 = padronizar_colunas(_bronze(spark, [BASE_V1], "siros_v1"), "siros_v1")
    v2_linha = {**BASE_V1, "referencia": "10/01/2019 00:00:00", "codeshare": "TAM/3456"}
    v2 = padronizar_colunas(_bronze(spark, [v2_linha], "siros_v2"), "siros_v2")
    assert v1.columns[: len(COLUNAS_PADRAO)] == COLUNAS_PADRAO
    assert v1.columns == v2.columns
    assert v1.first()["codeshare"] is None
    assert v2.first()["codeshare"] == "TAM/3456"
    # Referência em formatos diferentes vira a mesma data.
    datas = [converter_tipos(df).first()["data_referencia"] for df in (v1, v2)]
    assert datas[0] == datas[1]
    assert str(datas[0]) == "2019-01-10"


def test_mapeamento_layout_basico(spark: SparkSession) -> None:
    linha = {
        "icao_empresa_aerea": "AZU",
        "numero_voo": "4000",
        "codigo_autorizacao_di": "0",
        "codigo_tipo_linha": "N",
        "icao_aerodromo_origem": "SBKP",
        "icao_aerodromo_destino": "SBRF",
        "partida_prevista": "2025-01-05 10:00:00",
        "partida_real": "2025-01-05 10:10:00",
        "chegada_prevista": "2025-01-05 13:00:00",
        "chegada_real": "2025-01-05 13:05:00",
        "situacao_voo": "REALIZADO",
        "codigo_justificativa": "N/A",
    }
    df = _processar(spark, [linha], "basico").first()
    assert df["empresa_sigla"] == "AZU"
    assert df["aeroporto_destino"] == "SBRF"
    assert df["empresa_nome"] is None
    assert df["justificativa"] is None  # "N/A" vira nulo
    assert df["atraso_partida_min"] == 10


def test_layout_inexistente(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="Layout"):
        padronizar_colunas(_bronze(spark, [BASE_V1]), "layout_x")


# ---------------------------------------------------------------------------
# Colunas calculadas
# ---------------------------------------------------------------------------


def test_calculo_de_atrasos_e_duracoes(spark: SparkSession) -> None:
    r = _processar(spark, [BASE_V1]).first()
    assert r["atraso_partida_min"] == 20
    assert r["atraso_chegada_min"] == 25
    assert r["duracao_prevista_min"] == 60
    assert r["duracao_real_min"] == 65
    assert r["flag_atrasado"] is True
    assert r["flag_cancelado"] is False
    assert r["flag_voo_extra"] is False
    assert r["numero_assentos"] == 186


def test_atraso_atravessando_meia_noite(spark: SparkSession) -> None:
    linha = _v1(
        partida_prevista="31/01/2019 23:50",
        partida_real="01/02/2019 00:20",
        chegada_prevista="01/02/2019 01:00",
        chegada_real="01/02/2019 01:30",
    )
    r = _processar(spark, [linha]).first()
    assert r["atraso_partida_min"] == 30
    assert r["duracao_real_min"] == 70


@pytest.mark.parametrize(
    ("partida_real", "esperado"),
    [("10/01/2019 08:15", False), ("10/01/2019 08:16", True), ("10/01/2019 07:50", False)],
)
def test_flag_atrasado_usa_limite_de_15_minutos(
    spark: SparkSession, partida_real: str, esperado: bool
) -> None:
    r = _processar(spark, [_v1(partida_real=partida_real)]).first()
    assert r["flag_atrasado"] is esperado


def test_flag_cancelado(spark: SparkSession) -> None:
    linha = _v1(
        situacao_voo="CANCELADO",
        partida_real="",
        chegada_real="",
        justificativa="CANCELAMENTO POR MOTIVOS TÉCNICOS - OPERACIONAIS",
    )
    r = _processar(spark, [linha]).first()
    assert r["flag_cancelado"] is True
    assert r["flag_atrasado"] is False
    assert r["atraso_partida_min"] is None
    assert r["partida_real"] is None


def test_voo_extra_sem_horario_previsto(spark: SparkSession) -> None:
    linha = _v1(partida_prevista="", chegada_prevista="", numero_voo="Z0872")
    r = _processar(spark, [linha]).first()
    assert r["flag_voo_extra"] is True
    assert r["flag_atrasado"] is None


def test_situacao_partida_normalizada(spark: SparkSession) -> None:
    r = _processar(spark, [_v1(situacao_partida="Atraso > 240")]).first()
    assert r["situacao_partida"] == "Atraso >240"


def test_id_voo_estavel_entre_layouts(spark: SparkSession) -> None:
    v1 = _processar(spark, [BASE_V1]).first()["id_voo"]
    basico = {
        "icao_empresa_aerea": "GLO",
        "numero_voo": "1234",
        "codigo_autorizacao_di": "0",
        "codigo_tipo_linha": "N",
        "icao_aerodromo_origem": "SBSP",
        "icao_aerodromo_destino": "SBRJ",
        "partida_prevista": "2019-01-10 08:00:00",
        "partida_real": "2019-01-10 08:20:00",
        "chegada_prevista": "2019-01-10 09:00:00",
        "chegada_real": "2019-01-10 09:25:00",
        "situacao_voo": "REALIZADO",
        "codigo_justificativa": "N/A",
    }
    assert _processar(spark, [basico], "basico").first()["id_voo"] == v1


# ---------------------------------------------------------------------------
# Quarentena e deduplicação
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("alteracoes", "motivo"),
    [
        ({"sigla_icao_empresa_aerea": " "}, "companhia_vazia"),
        ({"sigla_icao_aeroporto_origem": ""}, "aeroporto_origem_vazio"),
        ({"sigla_icao_aeroporto_destino": None}, "aeroporto_destino_vazio"),
        ({"partida_real": "32/01/2019 08:20"}, "data_invalida"),
        ({"chegada_prevista": "10/13/2019 09:00"}, "data_invalida"),
        ({"partida_prevista": "", "partida_real": ""}, "sem_horario"),
        ({"situacao_voo": "NÃO INFORMADO"}, "situacao_desconhecida"),
        ({"chegada_real": ""}, "realizado_sem_horario_real"),
        (
            {
                "partida_prevista": "10/01/2018 08:00",
                "partida_real": "10/01/2018 08:00",
                "chegada_prevista": "10/01/2018 09:00",
                "chegada_real": "10/01/2018 09:00",
            },
            "data_fora_do_periodo",
        ),
        ({"chegada_real": "10/01/2019 08:10"}, "chegada_antes_da_partida"),
        ({"chegada_prevista": "10/01/2019 07:00"}, "chegada_prevista_antes_da_partida"),
        (
            {"partida_real": "14/01/2019 08:00", "chegada_real": "14/01/2019 09:00"},
            "atraso_implausivel",
        ),
        (
            {"partida_real": "09/01/2019 08:00", "chegada_real": "09/01/2019 09:00"},
            "atraso_implausivel",
        ),
        ({"chegada_real": "11/01/2019 09:00"}, "duracao_implausivel"),
    ],
)
def test_regras_de_quarentena(spark: SparkSession, alteracoes: dict, motivo: str) -> None:
    df = _processar(spark, [_v1(**alteracoes)])
    validos, quarentena = separar_quarentena(df, 2019, 1)
    assert validos.count() == 0
    assert [r["motivo_rejeicao"] for r in quarentena.collect()] == [motivo]


def test_registro_valido_nao_vai_para_quarentena(spark: SparkSession) -> None:
    validos, quarentena = separar_quarentena(_processar(spark, [BASE_V1]), 2019, 1)
    assert validos.count() == 1
    assert quarentena.count() == 0


def test_deduplicacao_prioriza_realizado(spark: SparkSession) -> None:
    cancelado = _v1(situacao_voo="CANCELADO", partida_real="", chegada_real="")
    df = _processar(spark, [BASE_V1, BASE_V1, cancelado])
    unicos, duplicados = deduplicar(df)
    assert unicos.count() == 1
    assert unicos.first()["situacao_voo"] == "REALIZADO"
    assert duplicados.count() == 2
    assert {r["motivo_rejeicao"] for r in duplicados.collect()} == {MOTIVO_DUPLICADO}


def test_transformar_conserva_todas_as_linhas(spark: SparkSession) -> None:
    linhas = [BASE_V1, BASE_V1, _v1(numero_voo="9999"), _v1(sigla_icao_aeroporto_origem="")]
    silver, quarentena = transformar(_bronze(spark, linhas), 2019, 1)
    assert silver.count() + quarentena.count() == len(linhas)
    assert silver.count() == 2
    assert set(MAPEAMENTOS["siros_v1"].values()) <= set(silver.columns)
    assert "partida_prevista_original" in quarentena.columns
