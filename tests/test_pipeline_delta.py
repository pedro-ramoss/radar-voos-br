"""Integração com Delta: idempotência do MERGE, gold e checagens de qualidade."""

from __future__ import annotations

import json

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from radar_voos.bronze import ler_bronze, processar_bronze
from radar_voos.dimensoes import construir_dim_aeroporto, decompor_descricao
from radar_voos.gold import ler_gold, processar_gold
from radar_voos.ingestao import ingerir_mes
from radar_voos.pipeline import executar_mes, meses_entre, parse_mes_referencia
from radar_voos.qualidade import QualidadeFalhou, checar_silver, validar
from radar_voos.silver import ler_quarentena, ler_silver, processar_silver
from tests.conftest import publicar_fixture


@pytest.fixture
def ambiente(servidor_http, config_factory):
    """Servidor falso com as amostras reais publicadas + config isolada."""
    url, raiz = servidor_http
    publicar_fixture(raiz, "VRA_2019_01_amostra.csv", 2019, 1)
    publicar_fixture(raiz, "VRA_2025_01_amostra.csv", 2025, 1)
    publicar_fixture(raiz, "VRA_20251_dadosabertos_amostra.csv", 2025, 2)
    return raiz, config_factory(url)


def _contar(spark: SparkSession, config, ano: int, mes: int) -> tuple[int, int, int]:
    def filtro(df):
        return df.where((F.col("ano") == ano) & (F.col("mes") == mes)).count()

    return (
        filtro(ler_bronze(spark, ano, mes, config)),
        filtro(ler_silver(spark, config)),
        filtro(ler_quarentena(spark, config)),
    )


def test_merge_duas_vezes_nao_duplica(spark: SparkSession, ambiente) -> None:
    _, config = ambiente
    ingerir_mes(2019, 1, config)
    processar_bronze(spark, 2019, 1, config)

    primeiro = processar_silver(spark, 2019, 1, config)
    contagem_1 = _contar(spark, config, 2019, 1)
    segundo = processar_silver(spark, 2019, 1, config)
    contagem_2 = _contar(spark, config, 2019, 1)

    assert contagem_1 == contagem_2
    assert primeiro.linhas_validas == segundo.linhas_validas
    assert contagem_1[0] == contagem_1[1] + contagem_1[2]
    silver = ler_silver(spark, config)
    assert silver.count() == silver.select("id_voo").distinct().count()

    # A segunda execução não deve reescrever linhas inalteradas.
    historico = DeltaTable.forPath(spark, config.tabela("silver", "voos")).history(1).first()
    metricas = historico["operationMetrics"]
    assert historico["operation"] == "MERGE"
    assert int(metricas["numTargetRowsInserted"]) == 0
    assert int(metricas["numTargetRowsUpdated"]) == 0


def test_reprocessar_bronze_e_idempotente(spark: SparkSession, ambiente) -> None:
    _, config = ambiente
    ingerir_mes(2025, 1, config)
    n1 = processar_bronze(spark, 2025, 1, config)
    n2 = processar_bronze(spark, 2025, 1, config)
    assert n1 == n2 == ler_bronze(spark, 2025, 1, config).count()
    colunas = ler_bronze(spark, 2025, 1, config).columns
    for meta in ("arquivo_origem", "data_ingestao", "hash_arquivo", "layout_origem"):
        assert meta in colunas


def test_merge_remove_voos_que_sairam_da_fonte(spark: SparkSession, ambiente) -> None:
    raiz, config = ambiente
    ingerir_mes(2019, 1, config)
    processar_bronze(spark, 2019, 1, config)
    processar_silver(spark, 2019, 1, config)
    antes = _contar(spark, config, 2019, 1)

    remoto = raiz / "2019" / "VRA_2019_01.csv"
    linhas = remoto.read_bytes().splitlines(keepends=True)
    remoto.write_bytes(b"".join(linhas[:-10]))
    assert ingerir_mes(2019, 1, config).status == "atualizado"
    processar_bronze(spark, 2019, 1, config)
    processar_silver(spark, 2019, 1, config)
    depois = _contar(spark, config, 2019, 1)

    assert depois[0] == antes[0] - 10
    assert depois[0] == depois[1] + depois[2]
    assert depois[1] < antes[1]


def test_pipeline_completo_tres_layouts(spark: SparkSession, ambiente) -> None:
    _, config = ambiente
    for ano, mes in [(2019, 1), (2025, 1), (2025, 2)]:
        resultado = executar_mes(ano, mes, config)
        assert resultado["checar_silver"] in ("OK", "ALERTA")
        assert resultado["checar_gold"] in ("OK", "ALERTA")

    silver = ler_silver(spark, config)
    layouts = {r["layout_origem"] for r in silver.select("layout_origem").distinct().collect()}
    assert layouts == {"siros_v1", "siros_v2", "basico"}

    pontualidade = ler_gold(spark, "pontualidade_companhia_mensal", config)
    assert pontualidade.select("ano", "mes").distinct().count() == 3
    fora = pontualidade.where((F.col("pct_atrasado") < 0) | (F.col("pct_atrasado") > 100))
    assert fora.count() == 0

    justificativas = ler_gold(spark, "justificativas_mensal", config)
    assert justificativas.where("ano = 2019").count() > 0

    relatorios = list(config.qualidade_dir.rglob("*.json"))
    assert len(relatorios) == 6
    assert all(json.loads(p.read_text())["status"] != "FALHA" for p in relatorios)
    execucoes = spark.read.format("delta").load(config.tabela("qualidade", "execucoes"))
    assert execucoes.select("execucao_id").distinct().count() == 6

    # Rodar o mesmo mês de novo mantém a gold igual.
    antes = pontualidade.where("ano = 2019").agg(F.sum("total_voos")).first()[0]
    processar_gold(spark, 2019, 1, config)
    depois = ler_gold(spark, "pontualidade_companhia_mensal", config).where("ano = 2019")
    assert depois.agg(F.sum("total_voos")).first()[0] == antes


def test_checagem_critica_falha_quando_silver_perde_linhas(spark: SparkSession, ambiente) -> None:
    _, config = ambiente
    ingerir_mes(2019, 1, config)
    processar_bronze(spark, 2019, 1, config)
    processar_silver(spark, 2019, 1, config)
    validar(checar_silver(spark, 2019, 1, config))  # tudo certo

    DeltaTable.forPath(spark, config.tabela("silver", "voos")).delete("numero_voo = '0035'")
    relatorio = checar_silver(spark, 2019, 1, config)
    assert relatorio.status == "FALHA"
    with pytest.raises(QualidadeFalhou, match="bronze_igual_silver_mais_quarentena"):
        validar(relatorio)


def test_decompor_descricao_de_aeroportos(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            ("GUARULHOS - GOVERNADOR ANDRÉ FRANCO MONTORO - GUARULHOS - SP - BRASIL",),
            ("MIAMI INTERNATIONAL AIRPORT - MIAMI, FLORIDA - ESTADOS UNIDOS DA AMÉRICA",),
            (None,),
        ],
        "descricao string",
    )
    linhas = decompor_descricao(df).collect()
    assert (linhas[0]["nome"], linhas[0]["cidade"], linhas[0]["uf"], linhas[0]["regiao"]) == (
        "GUARULHOS - GOVERNADOR ANDRÉ FRANCO MONTORO",
        "GUARULHOS",
        "SP",
        "Sudeste",
    )
    assert (linhas[1]["cidade"], linhas[1]["pais"], linhas[1]["uf"]) == (
        "MIAMI, FLORIDA",
        "ESTADOS UNIDOS DA AMÉRICA",
        None,
    )
    assert linhas[2]["nome"] is None


def test_dim_aeroporto_um_registro_por_icao(spark: SparkSession, ambiente) -> None:
    _, config = ambiente
    ingerir_mes(2025, 1, config)
    processar_bronze(spark, 2025, 1, config)
    processar_silver(spark, 2025, 1, config)
    dim = construir_dim_aeroporto(ler_silver(spark, config))
    assert dim.count() == dim.select("icao").distinct().count()
    assert dim.where("icao = 'SBGR'").first()["uf"] == "SP"


def test_meses_do_backfill() -> None:
    assert list(meses_entre("2023-11", "2024-02")) == [(2023, 11), (2023, 12), (2024, 1), (2024, 2)]
    assert parse_mes_referencia("2024-07") == (2024, 7)
    with pytest.raises(ValueError):
        parse_mes_referencia("2024-13")
    with pytest.raises(ValueError):
        list(meses_entre("2024-05", "2024-01"))


@pytest.mark.parametrize(
    "arquivo",
    [
        "VRA_2019_01_amostra.csv",
        "VRA_2025_01_amostra.csv",
        "VRA_20251_dadosabertos_amostra.csv",
        "VRA_20051_legado_amostra.csv",
    ],
)
def test_leitura_crua_preserva_todas_as_linhas(spark: SparkSession, arquivo: str) -> None:
    from radar_voos.bronze import ler_csv_cru
    from radar_voos.layouts import inspecionar_arquivo
    from tests.conftest import FIXTURES

    caminho = FIXTURES / arquivo
    info = inspecionar_arquivo(caminho)
    esperado = len(caminho.read_bytes().splitlines()) - 1 - info.linhas_preambulo
    df = ler_csv_cru(spark, caminho, info)
    assert df.count() == esperado
    assert df.columns == info.colunas
    assert df.first()[info.colunas[0]].isalnum()  # sigla da companhia, sem BOM/aspas
    assert info.cabecalho_original[0] in ("Sigla ICAO Empresa Aérea", "ICAO Empresa Aérea")
