"""Ingestão idempotente contra um servidor HTTP local."""

from __future__ import annotations

import json

import pytest

from radar_voos.ingestao import (
    ArquivoNaoPublicado,
    ErroIngestao,
    diretorio_landing,
    ingerir_mes,
    mes_publicado,
    url_do_mes,
)
from tests.conftest import publicar_fixture


def test_url_do_mes_usa_padrao_legado_antes_de_2010(config_factory) -> None:
    config = config_factory()
    assert url_do_mes(2005, 1, config).endswith("/2005/VRA_20051.csv")
    assert url_do_mes(2009, 12, config).endswith("/2009/VRA_200912.csv")
    assert url_do_mes(2024, 3, config).endswith("/2024/VRA_2024_03.csv")


def test_baixa_e_nao_rebaixa_se_nao_mudou(servidor_http, config_factory) -> None:
    url, raiz = servidor_http
    publicar_fixture(raiz, "VRA_2019_01_amostra.csv", 2019, 1)
    config = config_factory(url)

    primeiro = ingerir_mes(2019, 1, config)
    assert primeiro.baixado and primeiro.status == "novo"
    destino = diretorio_landing(2019, 1, config) / "VRA_2019_01.csv"
    assert destino.is_file()
    manifesto = json.loads((destino.parent / "_manifesto.json").read_text())
    assert manifesto["sha256"] == primeiro.sha256
    assert manifesto["tamanho_bytes"] == destino.stat().st_size

    segundo = ingerir_mes(2019, 1, config)
    assert not segundo.baixado and segundo.status == "inalterado"


def test_rebaixa_quando_arquivo_remoto_muda(servidor_http, config_factory) -> None:
    url, raiz = servidor_http
    remoto = publicar_fixture(raiz, "VRA_2019_01_amostra.csv", 2019, 1)
    config = config_factory(url)
    original = ingerir_mes(2019, 1, config)

    remoto.write_bytes(remoto.read_bytes() + remoto.read_bytes().splitlines(keepends=True)[1])
    novo = ingerir_mes(2019, 1, config)
    assert novo.baixado and novo.status == "atualizado"
    assert novo.sha256 != original.sha256


def test_arquivo_local_corrompido_forca_novo_download(servidor_http, config_factory) -> None:
    url, raiz = servidor_http
    publicar_fixture(raiz, "VRA_2019_01_amostra.csv", 2019, 1)
    config = config_factory(url)
    resultado = ingerir_mes(2019, 1, config)
    with open(resultado.caminho, "ab") as arquivo:
        arquivo.write(b"lixo")
    assert ingerir_mes(2019, 1, config).baixado


def test_mes_nao_publicado(servidor_http, config_factory) -> None:
    url, _ = servidor_http
    config = config_factory(url)
    assert not mes_publicado(2030, 1, config)
    with pytest.raises(ArquivoNaoPublicado):
        ingerir_mes(2030, 1, config)


def test_rejeita_html_no_lugar_do_csv(servidor_http, config_factory) -> None:
    url, raiz = servidor_http
    pagina = raiz / "2019" / "VRA_2019_01.csv"
    pagina.parent.mkdir(parents=True)
    pagina.write_text("<!DOCTYPE html><html><body>" + "x" * 500 + "</body></html>")
    config = config_factory(url)
    with pytest.raises(ErroIngestao, match="HTML"):
        ingerir_mes(2019, 1, config)
    assert not list(diretorio_landing(2019, 1, config).glob("*.csv"))


def test_rejeita_arquivo_pequeno_demais(servidor_http, config_factory) -> None:
    url, raiz = servidor_http
    publicar_fixture(raiz, "VRA_2019_01_amostra.csv", 2019, 1)
    config = config_factory(url, RADAR_FONTE_TAMANHO_MINIMO_BYTES="10000000")
    with pytest.raises(ErroIngestao, match="pequeno"):
        ingerir_mes(2019, 1, config)
