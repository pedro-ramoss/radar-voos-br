"""Configuração de logging padronizada."""

from __future__ import annotations

import logging
import os

FORMATO = "%(asctime)s %(levelname)s [%(name)s] %(message)s"


def configurar_logging(nivel: str | None = None) -> None:
    """Configura o logger raiz uma única vez e silencia bibliotecas ruidosas."""
    nivel = (nivel or os.getenv("RADAR_LOG_LEVEL", "INFO")).upper()
    raiz = logging.getLogger()
    if not raiz.handlers:
        logging.basicConfig(level=nivel, format=FORMATO)
    else:
        raiz.setLevel(nivel)
    for ruidoso in ("py4j", "urllib3"):
        logging.getLogger(ruidoso).setLevel(logging.WARNING)
