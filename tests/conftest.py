"""Fixtures compartilhadas: SparkSession local, config isolada e servidor HTTP falso."""

from __future__ import annotations

import functools
import http.server
import shutil
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from radar_voos.config import Config, carregar_config

RAIZ = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Uma SparkSession com Delta para toda a sessão de testes."""
    from radar_voos.spark import criar_spark

    config = carregar_config(
        RAIZ / "config" / "config.yaml",
        env={
            "RADAR_SPARK_MASTER": "local[2]",
            "RADAR_SPARK_SHUFFLE_PARTITIONS": "2",
            "RADAR_SPARK_DRIVER_MEMORY": "1g",
        },
    )
    sessao = criar_spark(config)
    yield sessao
    sessao.stop()


class _SilencioHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args) -> None:
        pass


@pytest.fixture
def servidor_http(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """Servidor HTTP local que imita o diretório da ANAC (sem internet)."""
    raiz = tmp_path / "anac"
    raiz.mkdir()
    handler = functools.partial(_SilencioHandler, directory=str(raiz))
    servidor = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=servidor.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{servidor.server_address[1]}", raiz
    servidor.shutdown()


def publicar_fixture(raiz: Path, nome_fixture: str, ano: int, mes: int) -> Path:
    """Copia uma fixture para o servidor falso no caminho que a ingestão espera."""
    destino = raiz / str(ano) / f"VRA_{ano}_{mes:02d}.csv"
    destino.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(FIXTURES / nome_fixture, destino)
    return destino


@pytest.fixture
def config_factory(tmp_path: Path):
    """Cria uma Config apontando para um data_dir temporário."""

    def _criar(url_base: str = "http://127.0.0.1:9", **extras: str) -> Config:
        env = {
            "RADAR_DATA_DIR": str(tmp_path / "data"),
            "RADAR_FONTE_URL_TEMPLATE": url_base + "/{ano}/VRA_{ano}_{mes:02d}.csv",
            "RADAR_FONTE_TAMANHO_MINIMO_BYTES": "100",
            "RADAR_FONTE_TENTATIVAS": "2",
            "RADAR_FONTE_BACKOFF_SEGUNDOS": "0",
            "RADAR_FONTE_TIMEOUT_SEGUNDOS": "10",
            "RADAR_QUALIDADE_MIN_LINHAS_BRONZE": "10",
            "RADAR_GOLD_MIN_VOOS_RANKING": "5",
            **extras,
        }
        return carregar_config(RAIZ / "config" / "config.yaml", env=env)

    return _criar
