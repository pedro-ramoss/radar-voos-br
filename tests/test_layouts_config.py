"""Detecção de layout (validada com amostras reais) e carregamento de configuração."""

from __future__ import annotations

from pathlib import Path

import pytest

from radar_voos.config import aplicar_overrides_env, carregar_config
from radar_voos.layouts import (
    MAPEAMENTOS,
    LayoutDesconhecido,
    identificar_layout,
    inspecionar_arquivo,
    normalizar_nome,
)

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.mark.parametrize(
    ("original", "esperado"),
    [
        ("Número de Assentos", "numero_de_assentos"),
        ("Sigla ICAO Empresa Aérea", "sigla_icao_empresa_aerea"),
        ("Código Autorização (DI)", "codigo_autorizacao_di"),
        ("Situação Voo", "situacao_voo"),
    ],
)
def test_normalizar_nome(original: str, esperado: str) -> None:
    assert normalizar_nome(original) == esperado


@pytest.mark.parametrize(
    ("arquivo", "layout", "encoding", "separador", "preambulo", "n_colunas"),
    [
        ("VRA_2019_01_amostra.csv", "siros_v1", "UTF-8", ";", 0, 20),
        ("VRA_2025_01_amostra.csv", "siros_v2", "UTF-8", ";", 0, 21),
        ("VRA_20251_dadosabertos_amostra.csv", "basico", "UTF-8", ";", 1, 12),
        ("VRA_20051_legado_amostra.csv", "basico", "ISO-8859-1", ",", 0, 12),
    ],
)
def test_inspecionar_arquivos_reais(
    arquivo: str, layout: str, encoding: str, separador: str, preambulo: int, n_colunas: int
) -> None:
    info = inspecionar_arquivo(FIXTURES / arquivo)
    assert info.layout == layout
    assert info.encoding == encoding
    assert info.separador == separador
    assert info.linhas_preambulo == preambulo
    assert len(info.colunas) == n_colunas
    # Todas as colunas do arquivo precisam estar no mapeamento do layout.
    assert set(info.colunas) <= set(MAPEAMENTOS[layout])


def test_layout_legado_com_erro_de_digitacao_mapeia_destino() -> None:
    info = inspecionar_arquivo(FIXTURES / "VRA_20051_legado_amostra.csv")
    assert "icao_aerodromoo_destino" in info.colunas
    assert MAPEAMENTOS["basico"]["icao_aerodromoo_destino"] == "aeroporto_destino"


def test_layout_desconhecido() -> None:
    with pytest.raises(LayoutDesconhecido):
        identificar_layout(["coluna_a", "coluna_b"])


def test_overrides_de_ambiente_respeitam_tipos() -> None:
    dados = {
        "fonte": {"tentativas": 5, "backoff_segundos": 2.0, "url_template": "x"},
        "caminhos": {"data_dir": "data"},
    }
    env = {
        "RADAR_FONTE_TENTATIVAS": "3",
        "RADAR_FONTE_BACKOFF_SEGUNDOS": "0.5",
        "RADAR_DATA_DIR": "/tmp/dados",
    }
    resultado = aplicar_overrides_env(dados, env)
    assert resultado["fonte"]["tentativas"] == 3
    assert resultado["fonte"]["backoff_segundos"] == 0.5
    assert resultado["caminhos"]["data_dir"] == "/tmp/dados"
    assert dados["fonte"]["tentativas"] == 5  # original intacto


def test_config_resolve_caminhos(tmp_path: Path) -> None:
    raiz = Path(__file__).resolve().parents[1]
    config = carregar_config(raiz / "config" / "config.yaml", env={"RADAR_DATA_DIR": str(tmp_path)})
    assert config.landing_dir == tmp_path / "landing"
    assert config.tabela("silver", "voos") == str(tmp_path / "lake" / "silver" / "voos")
