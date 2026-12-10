"""Ingestão: baixa o CSV mensal do VRA para a landing zone de forma idempotente."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from radar_voos.config import Config, get_config

logger = logging.getLogger(__name__)

NOME_MANIFESTO = "_manifesto.json"
STATUS_RETENTAVEIS = {429, 500, 502, 503, 504}


class ErroIngestao(RuntimeError):
    """Falha definitiva ao baixar ou validar um arquivo."""


class ArquivoNaoPublicado(ErroIngestao):
    """O mês solicitado ainda não está disponível na ANAC (HTTP 404)."""


@dataclass
class ResultadoIngestao:
    """Resumo do que aconteceu na ingestão de um mês."""

    ano: int
    mes: int
    caminho: str
    url: str
    sha256: str
    tamanho_bytes: int
    baixado: bool
    status: str


def url_do_mes(ano: int, mes: int, config: Config | None = None) -> str:
    """Monta a URL do arquivo mensal (a ANAC usa outro padrão antes de 2010)."""
    fonte = (config or get_config()).secao("fonte")
    if ano < int(fonte["ano_inicio_template_atual"]):
        return fonte["url_template_legado"].format(ano=ano, mes=mes)
    return fonte["url_template"].format(ano=ano, mes=mes)


def diretorio_landing(ano: int, mes: int, config: Config | None = None) -> Path:
    """Partição da landing zone para o mês."""
    return (config or get_config()).landing_dir / f"ano={ano:04d}" / f"mes={mes:02d}"


def calcular_sha256(caminho: Path, bloco: int = 1 << 20) -> str:
    """SHA-256 do arquivo, lido em blocos."""
    digest = hashlib.sha256()
    with caminho.open("rb") as arquivo:
        while dados := arquivo.read(bloco):
            digest.update(dados)
    return digest.hexdigest()


def _com_retry(funcao, tentativas: int, backoff: float, descricao: str):
    """Executa `funcao` com backoff exponencial para erros de rede e HTTP retentáveis."""
    ultimo_erro: Exception | None = None
    for tentativa in range(1, tentativas + 1):
        try:
            return funcao()
        except ArquivoNaoPublicado:
            raise
        except (requests.RequestException, ErroIngestao) as erro:
            ultimo_erro = erro
            if tentativa == tentativas:
                break
            espera = backoff * 2 ** (tentativa - 1)
            logger.warning(
                "%s falhou (tentativa %d/%d): %s. Nova tentativa em %.0fs",
                descricao,
                tentativa,
                tentativas,
                erro,
                espera,
            )
            time.sleep(espera)
    raise ErroIngestao(f"{descricao} falhou após {tentativas} tentativas: {ultimo_erro}")


def _checar_resposta(resposta: requests.Response, url: str) -> None:
    if resposta.status_code == 404:
        raise ArquivoNaoPublicado(f"Arquivo ainda não publicado: {url}")
    if resposta.status_code in STATUS_RETENTAVEIS:
        raise ErroIngestao(f"HTTP {resposta.status_code} em {url}")
    resposta.raise_for_status()


def consultar_metadados_remotos(
    url: str, sessao: requests.Session, config: Config | None = None
) -> dict[str, Any]:
    """HEAD no arquivo remoto: tamanho, ETag e Last-Modified."""
    fonte = (config or get_config()).secao("fonte")

    def _head() -> dict[str, Any]:
        resposta = sessao.head(url, timeout=fonte["timeout_segundos"], allow_redirects=True)
        _checar_resposta(resposta, url)
        tamanho = resposta.headers.get("Content-Length")
        return {
            "tamanho_bytes": int(tamanho) if tamanho else None,
            "etag": resposta.headers.get("ETag"),
            "last_modified": resposta.headers.get("Last-Modified"),
        }

    return _com_retry(_head, fonte["tentativas"], fonte["backoff_segundos"], f"HEAD {url}")


def _validar_conteudo(caminho: Path, tamanho_esperado: int | None, minimo: int) -> None:
    """Confere tamanho e se o arquivo parece um CSV (e não uma página HTML de erro)."""
    tamanho = caminho.stat().st_size
    if tamanho_esperado is not None and tamanho != tamanho_esperado:
        raise ErroIngestao(f"Tamanho divergente: esperado {tamanho_esperado}, recebido {tamanho}")
    if tamanho < minimo:
        raise ErroIngestao(f"Arquivo muito pequeno ({tamanho} bytes); mínimo {minimo}")
    with caminho.open("rb") as arquivo:
        inicio = arquivo.read(512).lstrip(b"\xef\xbb\xbf").lstrip().lower()
    if inicio.startswith((b"<!doctype", b"<html")):
        raise ErroIngestao("Servidor devolveu HTML em vez de CSV")
    if b";" not in inicio and b"," not in inicio:
        raise ErroIngestao("Conteúdo não parece CSV (nenhum separador encontrado)")


def _baixar_para(
    url: str, destino_tmp: Path, sessao: requests.Session, config: Config
) -> tuple[str, int | None]:
    """Faz o download em streaming para um arquivo temporário e devolve (sha256, tamanho HTTP)."""
    fonte = config.secao("fonte")

    def _download() -> tuple[str, int | None]:
        digest = hashlib.sha256()
        with sessao.get(url, stream=True, timeout=fonte["timeout_segundos"]) as resposta:
            _checar_resposta(resposta, url)
            tamanho = resposta.headers.get("Content-Length")
            with destino_tmp.open("wb") as arquivo:
                for bloco in resposta.iter_content(chunk_size=1 << 20):
                    arquivo.write(bloco)
                    digest.update(bloco)
        tamanho_http = int(tamanho) if tamanho else None
        _validar_conteudo(destino_tmp, tamanho_http, int(fonte["tamanho_minimo_bytes"]))
        return digest.hexdigest(), tamanho_http

    return _com_retry(_download, fonte["tentativas"], fonte["backoff_segundos"], f"GET {url}")


def ler_manifesto(diretorio: Path) -> dict[str, Any] | None:
    """Manifesto da última ingestão do mês, se existir."""
    caminho = diretorio / NOME_MANIFESTO
    if not caminho.is_file():
        return None
    return json.loads(caminho.read_text(encoding="utf-8"))


def _mesma_versao_remota(manifesto: dict[str, Any], remoto: dict[str, Any]) -> bool:
    campos = ("tamanho_bytes", "etag", "last_modified")
    return all(manifesto.get(c) == remoto.get(c) for c in campos if remoto.get(c) is not None)


def criar_sessao(config: Config | None = None) -> requests.Session:
    """Sessão HTTP com User-Agent identificável."""
    sessao = requests.Session()
    sessao.headers["User-Agent"] = (config or get_config()).secao("fonte")["user_agent"]
    return sessao


def ingerir_mes(
    ano: int,
    mes: int,
    config: Config | None = None,
    sessao: requests.Session | None = None,
    forcar: bool = False,
) -> ResultadoIngestao:
    """Baixa o CSV do mês para landing/ano=YYYY/mes=MM, pulando se nada mudou."""
    config = config or get_config()
    sessao = sessao or criar_sessao(config)
    url = url_do_mes(ano, mes, config)
    diretorio = diretorio_landing(ano, mes, config)
    diretorio.mkdir(parents=True, exist_ok=True)
    destino = diretorio / url.rsplit("/", 1)[-1]
    manifesto = ler_manifesto(diretorio)
    remoto = consultar_metadados_remotos(url, sessao, config)

    if (
        not forcar
        and manifesto
        and destino.is_file()
        and _mesma_versao_remota(manifesto, remoto)
        and calcular_sha256(destino) == manifesto["sha256"]
    ):
        logger.info("Arquivo %s já está atualizado; download ignorado", destino.name)
        return ResultadoIngestao(
            ano,
            mes,
            str(destino),
            url,
            manifesto["sha256"],
            destino.stat().st_size,
            False,
            "inalterado",
        )

    tmp = destino.with_suffix(destino.suffix + ".part")
    logger.info("Baixando %s", url)
    try:
        sha256, _ = _baixar_para(url, tmp, sessao, config)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise

    status = "novo" if manifesto is None else "atualizado"
    if manifesto and manifesto.get("sha256") == sha256 and destino.is_file():
        status = "inalterado"
    tmp.replace(destino)
    tamanho = destino.stat().st_size
    novo_manifesto = {
        "url": url,
        "arquivo": destino.name,
        "sha256": sha256,
        "tamanho_bytes": remoto.get("tamanho_bytes") or tamanho,
        "etag": remoto.get("etag"),
        "last_modified": remoto.get("last_modified"),
        "baixado_em": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    (diretorio / NOME_MANIFESTO).write_text(
        json.dumps(novo_manifesto, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    logger.info(
        "Arquivo salvo em %s (%d bytes, sha256=%s, status=%s)",
        destino,
        tamanho,
        sha256[:12],
        status,
    )
    return ResultadoIngestao(ano, mes, str(destino), url, sha256, tamanho, True, status)


def mes_publicado(ano: int, mes: int, config: Config | None = None) -> bool:
    """True se o arquivo do mês já existe na ANAC (usado pelo sensor do Airflow)."""
    config = config or get_config()
    try:
        consultar_metadados_remotos(url_do_mes(ano, mes, config), criar_sessao(config), config)
    except ArquivoNaoPublicado:
        return False
    return True


def resultado_como_dict(resultado: ResultadoIngestao) -> dict[str, Any]:
    """Serializa o resultado (para XCom/logs)."""
    return asdict(resultado)
