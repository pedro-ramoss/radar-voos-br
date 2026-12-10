"""Detecção do layout dos CSVs do VRA e mapeamento para o schema padrão.

Layouts validados com arquivos reais da ANAC:

* ``siros_v1`` (2010-2020): separador ``;``, UTF-8, 20 colunas, "Referência" em ``yyyy-MM-dd``.
* ``siros_v2`` (2021 em diante): igual ao v1 + coluna "Codeshare", "Referência" em
  ``dd/MM/yyyy HH:mm:ss`` e quebras de linha CRLF.
* ``basico`` (2000-2009 no SIROS e todos os anos no portal de dados abertos): 12 colunas,
  sem descrições de aeroporto/companhia; no portal há BOM e uma linha extra
  "Atualizado em: ..." antes do cabeçalho, com datas em ``yyyy-MM-dd HH:mm:ss``.
"""

from __future__ import annotations

import codecs
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path

COLUNAS_PADRAO: list[str] = [
    "empresa_sigla",
    "empresa_nome",
    "numero_voo",
    "codigo_di",
    "tipo_linha",
    "modelo_equipamento",
    "numero_assentos",
    "aeroporto_origem",
    "aeroporto_origem_descricao",
    "aeroporto_destino",
    "aeroporto_destino_descricao",
    "partida_prevista",
    "partida_real",
    "chegada_prevista",
    "chegada_real",
    "situacao_voo",
    "situacao_partida",
    "situacao_chegada",
    "justificativa",
    "codeshare",
    "data_referencia",
]

_SIROS = {
    "sigla_icao_empresa_aerea": "empresa_sigla",
    "empresa_aerea": "empresa_nome",
    "numero_voo": "numero_voo",
    "codigo_di": "codigo_di",
    "codigo_tipo_linha": "tipo_linha",
    "modelo_equipamento": "modelo_equipamento",
    "numero_de_assentos": "numero_assentos",
    "sigla_icao_aeroporto_origem": "aeroporto_origem",
    "descricao_aeroporto_origem": "aeroporto_origem_descricao",
    "partida_prevista": "partida_prevista",
    "partida_real": "partida_real",
    "sigla_icao_aeroporto_destino": "aeroporto_destino",
    "descricao_aeroporto_destino": "aeroporto_destino_descricao",
    "chegada_prevista": "chegada_prevista",
    "chegada_real": "chegada_real",
    "situacao_voo": "situacao_voo",
    "justificativa": "justificativa",
    "referencia": "data_referencia",
    "situacao_partida": "situacao_partida",
    "situacao_chegada": "situacao_chegada",
}

MAPEAMENTOS: dict[str, dict[str, str]] = {
    "siros_v1": _SIROS,
    "siros_v2": {**_SIROS, "codeshare": "codeshare"},
    "basico": {
        "icao_empresa_aerea": "empresa_sigla",
        "numero_voo": "numero_voo",
        "codigo_autorizacao_di": "codigo_di",
        "codigo_tipo_linha": "tipo_linha",
        "icao_aerodromo_origem": "aeroporto_origem",
        "icao_aerodromo_destino": "aeroporto_destino",
        # Erro de digitação presente nos arquivos legados da ANAC.
        "icao_aerodromoo_destino": "aeroporto_destino",
        "partida_prevista": "partida_prevista",
        "partida_real": "partida_real",
        "chegada_prevista": "chegada_prevista",
        "chegada_real": "chegada_real",
        "situacao_voo": "situacao_voo",
        "codigo_justificativa": "justificativa",
    },
}


class LayoutDesconhecido(ValueError):
    """O cabeçalho do arquivo não corresponde a nenhum layout conhecido."""


@dataclass(frozen=True)
class InfoArquivo:
    """O que precisamos saber para o Spark ler o arquivo corretamente."""

    layout: str
    encoding: str
    separador: str
    cabecalho_original: list[str]
    colunas: list[str]
    linhas_preambulo: int


def normalizar_nome(nome: str) -> str:
    """'Número de Assentos' -> 'numero_de_assentos' (sem acentos, snake_case)."""
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "_", sem_acento.lower()).strip("_")


def identificar_layout(colunas: list[str]) -> str:
    """Retorna o nome do layout a partir das colunas já normalizadas."""
    conjunto = set(colunas)
    if {"sigla_icao_empresa_aerea", "descricao_aeroporto_origem"} <= conjunto:
        return "siros_v2" if "codeshare" in conjunto else "siros_v1"
    if {"icao_empresa_aerea", "icao_aerodromo_origem"} <= conjunto:
        return "basico"
    raise LayoutDesconhecido(f"Colunas não reconhecidas: {colunas}")


def _decodificar_inicio(dados: bytes) -> tuple[str, str]:
    """Tenta UTF-8 (com ou sem BOM) e cai para ISO-8859-1."""
    try:
        texto = codecs.getincrementaldecoder("utf-8-sig")().decode(dados, final=False)
        return texto, "UTF-8"
    except UnicodeDecodeError:
        return dados.decode("iso-8859-1"), "ISO-8859-1"


def inspecionar_arquivo(caminho: Path | str, bytes_amostra: int = 1 << 16) -> InfoArquivo:
    """Lê o início do arquivo e descobre encoding, separador, preâmbulo e layout."""
    with Path(caminho).open("rb") as arquivo:
        texto, encoding = _decodificar_inicio(arquivo.read(bytes_amostra))
    linhas = texto.splitlines()
    for indice, linha in enumerate(linhas[:20]):
        separador = ";" if linha.count(";") >= linha.count(",") else ","
        campos = [c.strip().strip('"').strip() for c in linha.split(separador)]
        if len(campos) >= 8:
            colunas = [normalizar_nome(c) for c in campos]
            return InfoArquivo(
                layout=identificar_layout(colunas),
                encoding=encoding,
                separador=separador,
                cabecalho_original=campos,
                colunas=colunas,
                linhas_preambulo=indice,
            )
    raise LayoutDesconhecido(f"Cabeçalho não encontrado nas primeiras linhas de {caminho}")
