"""Carrega a configuração do projeto (config.yaml + variáveis de ambiente)."""

from __future__ import annotations

import copy
import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

PREFIXO_ENV = "RADAR_"
ALIASES_ENV = {"RADAR_DATA_DIR": ("caminhos", "data_dir")}


def _localizar_config() -> Path:
    """Procura o config.yaml: RADAR_CONFIG, diretório atual ou raiz do repositório."""
    candidatos = []
    if os.getenv("RADAR_CONFIG"):
        candidatos.append(Path(os.environ["RADAR_CONFIG"]))
    candidatos.append(Path.cwd() / "config" / "config.yaml")
    candidatos.append(Path(__file__).resolve().parents[2] / "config" / "config.yaml")
    for caminho in candidatos:
        if caminho.is_file():
            return caminho
    raise FileNotFoundError(f"config.yaml não encontrado. Tentativas: {candidatos}")


def _converter(valor: str, referencia: Any) -> Any:
    """Converte o texto da variável de ambiente para o tipo do valor padrão."""
    if isinstance(referencia, bool):
        return valor.strip().lower() in {"1", "true", "sim", "yes"}
    if isinstance(referencia, int):
        return int(valor)
    if isinstance(referencia, float):
        return float(valor)
    return valor


def aplicar_overrides_env(dados: dict[str, Any], env: dict[str, str]) -> dict[str, Any]:
    """Sobrescreve chaves do YAML com variáveis RADAR_<SECAO>_<CHAVE>."""
    resultado = copy.deepcopy(dados)
    for secao, valores in resultado.items():
        if not isinstance(valores, dict):
            continue
        for chave, padrao in valores.items():
            nome = f"{PREFIXO_ENV}{secao}_{chave}".upper()
            if nome in env:
                valores[chave] = _converter(env[nome], padrao)
    for nome, (secao, chave) in ALIASES_ENV.items():
        if nome in env:
            resultado[secao][chave] = env[nome]
    return resultado


@dataclass(frozen=True)
class Config:
    """Configuração resolvida, com caminhos absolutos."""

    raiz: Path
    dados: dict[str, Any]

    def secao(self, nome: str) -> dict[str, Any]:
        return self.dados[nome]

    @property
    def data_dir(self) -> Path:
        caminho = Path(self.dados["caminhos"]["data_dir"])
        return caminho if caminho.is_absolute() else (self.raiz / caminho).resolve()

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / self.dados["caminhos"]["landing"]

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / self.dados["caminhos"]["lake"]

    @property
    def qualidade_dir(self) -> Path:
        return self.data_dir / self.dados["caminhos"]["qualidade"]

    def tabela(self, camada: str, nome: str) -> str:
        """Caminho de uma tabela Delta, ex.: tabela('silver', 'voos')."""
        return str(self.lake_dir / camada / nome)


def carregar_config(caminho: Path | None = None, env: dict[str, str] | None = None) -> Config:
    """Lê o YAML e aplica overrides de ambiente (inclusive do arquivo .env)."""
    load_dotenv(override=False)
    caminho = caminho or _localizar_config()
    with caminho.open(encoding="utf-8") as arquivo:
        dados = yaml.safe_load(arquivo)
    dados = aplicar_overrides_env(dados, dict(os.environ) if env is None else env)
    return Config(raiz=caminho.resolve().parent.parent, dados=dados)


@lru_cache(maxsize=1)
def get_config() -> Config:
    """Configuração padrão do processo (cacheada)."""
    return carregar_config()
