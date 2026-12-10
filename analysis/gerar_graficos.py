"""Gera os gráficos do README a partir da camada gold.

Uso: python analysis/gerar_graficos.py [--saida docs/img]
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from radar_voos.config import get_config
from radar_voos.gold import ler_gold
from radar_voos.logs import configurar_logging
from radar_voos.spark import criar_spark

logger = logging.getLogger("radar_voos.analise")

AZUL, LARANJA, VERMELHO = "#257de0", "#f47230", "#ec4647"
TEXTO, TEXTO_2, GRADE = "#191919", "#666666", "#e6e6e6"
MIN_VOOS_COMPANHIA = 3000
MIN_VOOS_AEROPORTO = 3000

plt.rcParams.update(
    {
        "font.size": 10,
        "axes.edgecolor": GRADE,
        "axes.labelcolor": TEXTO_2,
        "axes.titlesize": 13,
        "axes.titleweight": "bold",
        "axes.titlecolor": TEXTO,
        "axes.titlelocation": "left",
        "xtick.color": TEXTO_2,
        "ytick.color": TEXTO,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.dpi": 110,
        "savefig.bbox": "tight",
    }
)


def _periodo(df: pd.DataFrame) -> str:
    meses = sorted({f"{a:04d}-{m:02d}" for a, m in zip(df["ano"], df["mes"], strict=True)})
    return ", ".join(meses)


def _taxas(df: pd.DataFrame, chaves: list[str]) -> pd.DataFrame:
    """Reagrega contagens mensais e recalcula os percentuais (não faz média de médias)."""
    soma = df.groupby(chaves, as_index=False)[
        ["voos_programados", "realizados", "atrasados", "cancelados"]
    ].sum()
    base = soma["voos_programados"]
    soma["pct_atrasado"] = 100 * soma["atrasados"] / base
    soma["pct_cancelado"] = 100 * soma["cancelados"] / base
    soma["pct_no_horario"] = 100 - soma["pct_atrasado"] - soma["pct_cancelado"]
    return soma


def _rodape(fig: plt.Figure, texto: str) -> None:
    fig.text(0.01, -0.02, texto, fontsize=8, color=TEXTO_2, ha="left")


# Nomes comerciais para o leitor (o VRA traz o código ICAO e a razão social).
NOMES_COMPANHIAS = {
    "ACN": "Azul Conecta",
    "ARG": "Aerolíneas Argentinas",
    "AZU": "Azul",
    "GLO": "Gol",
    "ONE": "Avianca Brasil",
    "TAM": "LATAM",
}


def grafico_companhias(pont: pd.DataFrame, saida: Path) -> dict:
    df = _taxas(pont, ["ano", "empresa_sigla"])
    nomes = pont.groupby("empresa_sigla")["empresa_nome"].max()
    selecionadas = (
        df[df["voos_programados"] >= MIN_VOOS_COMPANHIA]
        .groupby("empresa_sigla")["voos_programados"]
        .sum()
        .sort_values(ascending=False)
        .index
    )
    anos = sorted(df["ano"].unique())
    linhas, rotulos, posicoes, y = [], [], [], 0.0
    for sigla in selecionadas:
        nome = NOMES_COMPANHIAS.get(sigla, str(nomes.get(sigla, sigla)).title())
        for ano in anos:
            achado = df[(df["empresa_sigla"] == sigla) & (df["ano"] == ano)]
            linhas.append(achado.iloc[0] if len(achado) else None)
            rotulos.append(f"{nome} · {ano}")
            posicoes.append(y)
            y += 0.85
        y += 0.6  # espaço entre companhias
    fig, ax = plt.subplots(figsize=(9, 0.36 * len(posicoes) + 1.6))
    presentes = [
        (pos, linha) for pos, linha in zip(posicoes, linhas, strict=True) if linha is not None
    ]
    esquerda = [0.0] * len(presentes)
    for coluna, cor, legenda in [
        ("pct_no_horario", AZUL, "No horário"),
        ("pct_atrasado", LARANJA, "Atrasado (> 15 min)"),
        ("pct_cancelado", VERMELHO, "Cancelado"),
    ]:
        larguras = [linha[coluna] for _, linha in presentes]
        ax.barh(
            [pos for pos, _ in presentes],
            larguras,
            left=esquerda,
            color=cor,
            label=legenda,
            edgecolor="white",
            linewidth=1.5,
            height=0.7,
        )
        esquerda = [e + w for e, w in zip(esquerda, larguras, strict=True)]
    for pos, linha in zip(posicoes, linhas, strict=True):
        if linha is None:
            ax.text(
                1,
                pos,
                "sem voos regulares no período",
                va="center",
                color=TEXTO_2,
                fontsize=8,
                style="italic",
            )
            continue
        ax.text(
            linha["pct_no_horario"] - 1,
            pos,
            f"{linha['pct_no_horario']:.1f}%",
            va="center",
            ha="right",
            color="white",
            fontsize=8.5,
            fontweight="bold",
        )
        ax.text(
            101,
            pos,
            f"{linha['pct_atrasado']:.1f}% atr. · {linha['pct_cancelado']:.1f}% canc.",
            va="center",
            ha="left",
            color=TEXTO_2,
            fontsize=8,
        )
    ax.set_yticks(posicoes, rotulos)
    ax.invert_yaxis()
    df = df[df["empresa_sigla"].isin(selecionadas)].copy()
    ax.set_xlim(0, 100)
    ax.set_xlabel("% dos voos programados")
    ax.set_title("Pontualidade das maiores companhias que voam no Brasil", pad=26)
    ax.legend(ncols=3, loc="lower left", bbox_to_anchor=(0, 1.0), frameon=False, fontsize=9)
    ax.grid(axis="x", color=GRADE)
    ax.set_axisbelow(True)
    _rodape(
        fig,
        f"Fonte: ANAC/VRA, meses: {_periodo(pont)}. Companhias com ≥ "
        f"{MIN_VOOS_COMPANHIA} voos em algum dos anos, incluindo\n"
        "estrangeiras (voos internacionais operados no Brasil). "
        "A Avianca Brasil parou de voar em 2019.",
    )
    fig.savefig(saida / "01_pontualidade_companhias.png")
    plt.close(fig)
    df["empresa_nome"] = df["empresa_sigla"].map(nomes)
    return df.round(2).to_dict(orient="records")


def grafico_aeroportos(aero: pd.DataFrame, saida: Path) -> dict:
    df = _taxas(aero, ["icao"])
    info = aero.drop_duplicates("icao").set_index("icao")[["cidade", "uf"]]
    # Só aeroportos brasileiros (os estrangeiros aparecem apenas em voos internacionais).
    df = df[df["voos_programados"] >= MIN_VOOS_AEROPORTO].join(info, on="icao")
    df = df[df["uf"].notna()]
    df = df.sort_values("pct_atrasado", ascending=False).head(15).iloc[::-1]
    df["rotulo"] = df["icao"] + " · " + df["cidade"].fillna("").str.title()
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(df["rotulo"], df["pct_atrasado"], color=LARANJA, height=0.65)
    for y, (_, linha) in enumerate(df.iterrows()):
        ax.text(
            linha["pct_atrasado"] + 0.2,
            y,
            f"{linha['pct_atrasado']:.1f}%  ({int(linha['voos_programados']):,} partidas)".replace(
                ",", "."
            ),
            va="center",
            fontsize=8,
            color=TEXTO_2,
        )
    ax.set_xlim(0, df["pct_atrasado"].max() * 1.35)
    ax.set_xlabel("% das partidas programadas com atraso > 15 min")
    ax.set_title("Aeroportos brasileiros com maior taxa de atraso na partida")
    ax.grid(axis="x", color=GRADE)
    ax.set_axisbelow(True)
    _rodape(
        fig,
        f"Fonte: ANAC/VRA, meses: {_periodo(aero)}. Aeroportos com ≥ "
        f"{MIN_VOOS_AEROPORTO} partidas no período.",
    )
    fig.savefig(saida / "02_aeroportos_atraso.png")
    plt.close(fig)
    return df.iloc[::-1].round(2).to_dict(orient="records")


def grafico_rotas(rotas: pd.DataFrame, saida: Path) -> dict:
    df = _taxas(rotas, ["rota"]).sort_values("voos_programados", ascending=False).head(15)
    df = df.iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(df["rota"], df["voos_programados"], color=AZUL, height=0.65)
    for y, (_, linha) in enumerate(df.iterrows()):
        ax.text(
            linha["voos_programados"] * 1.01,
            y,
            f"{int(linha['voos_programados']):,}".replace(",", ".")
            + f"  ·  {linha['pct_atrasado']:.1f}% atrasados",
            va="center",
            fontsize=8,
            color=TEXTO_2,
        )
    ax.set_xlim(0, df["voos_programados"].max() * 1.35)
    ax.set_xlabel("Voos programados no período")
    ax.set_title("Rotas mais movimentadas (origem-destino)")
    ax.grid(axis="x", color=GRADE)
    ax.set_axisbelow(True)
    _rodape(
        fig,
        f"Fonte: ANAC/VRA, meses: {_periodo(rotas)}. Códigos ICAO: SBSP Congonhas, "
        "SBRJ Santos Dumont, SBGR Guarulhos, SBPA Porto Alegre, SBBR Brasília.",
    )
    fig.savefig(saida / "03_rotas_movimentadas.png")
    plt.close(fig)
    return df.iloc[::-1].round(2).to_dict(orient="records")


def grafico_hora_dia(hora: pd.DataFrame, saida: Path) -> dict:
    df = _taxas(hora, ["dia_semana", "hora"])
    nomes = hora.drop_duplicates("dia_semana").set_index("dia_semana")["nome_dia"]
    tabela = df.pivot(index="dia_semana", columns="hora", values="pct_atrasado").sort_index()
    ordem = [2, 3, 4, 5, 6, 7, 1]
    tabela = tabela.reindex(ordem)
    fig, ax = plt.subplots(figsize=(11, 3.8))
    imagem = ax.imshow(tabela.values, cmap="Blues", aspect="auto", vmin=0)
    ax.set_yticks(range(len(ordem)), [nomes.get(d, d) for d in ordem])
    ax.set_xticks(range(24), [f"{h}h" for h in range(24)], fontsize=8)
    ax.set_title("% de voos domésticos atrasados por dia e hora prevista de partida")
    barra = fig.colorbar(imagem, ax=ax, fraction=0.025, pad=0.01)
    barra.set_label("% atrasados", color=TEXTO_2)
    barra.outline.set_visible(False)
    for spine in ax.spines.values():
        spine.set_visible(False)
    _rodape(
        fig,
        f"Fonte: ANAC/VRA, meses: {_periodo(hora)}. Linhas N/R/H (domésticas), "
        "horário como publicado pela ANAC.",
    )
    fig.savefig(saida / "04_atraso_hora_dia.png")
    plt.close(fig)
    por_hora = _taxas(hora, ["hora"]).set_index("hora")["pct_atrasado"].round(2)
    return {"por_hora": por_hora.to_dict()}


def grafico_justificativas(just: pd.DataFrame, saida: Path) -> dict:
    df = just.groupby(["categoria", "justificativa"], as_index=False)["quantidade"].sum()
    fig, eixos = plt.subplots(1, 2, figsize=(13, 5))
    resumo = {}
    for ax, (categoria, cor) in zip(
        eixos, [("atraso", LARANJA), ("cancelamento", VERMELHO)], strict=True
    ):
        parte = df[df["categoria"] == categoria].copy()
        parte["pct"] = 100 * parte["quantidade"] / parte["quantidade"].sum()
        parte = parte.sort_values("quantidade", ascending=False).head(8).iloc[::-1]
        rotulos = [
            (t[:47] + "…" if len(t) > 48 else t).capitalize() for t in parte["justificativa"]
        ]
        posicoes = range(len(parte))
        ax.barh(posicoes, parte["pct"], color=cor, height=0.65)
        ax.set_yticks(posicoes, rotulos)
        for y, valor in enumerate(parte["pct"]):
            ax.text(valor + 0.3, y, f"{valor:.1f}%", va="center", fontsize=8, color=TEXTO_2)
        ax.set_xlim(0, parte["pct"].max() * 1.2)
        ax.set_title(f"Justificativas de {categoria}", fontsize=11)
        ax.set_xlabel(f"% dos {categoria}s com justificativa")
        ax.tick_params(axis="y", labelsize=8)
        ax.grid(axis="x", color=GRADE)
        ax.set_axisbelow(True)
        resumo[categoria] = parte.iloc[::-1][["justificativa", "pct"]].round(2).to_dict("records")
    fig.tight_layout()
    _rodape(
        fig,
        f"Fonte: ANAC/VRA, meses com justificativa publicada: {_periodo(just)}. "
        "A partir de 2021 a ANAC deixou de preencher esse campo.",
    )
    fig.savefig(saida / "05_justificativas.png")
    plt.close(fig)
    return resumo


def main() -> None:
    configurar_logging()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--saida", default="docs/img")
    args = parser.parse_args()
    saida = Path(args.saida)
    saida.mkdir(parents=True, exist_ok=True)

    config = get_config()
    spark = criar_spark(config)

    def ler(nome: str) -> pd.DataFrame:
        return ler_gold(spark, nome, config).toPandas()

    resumo = {
        "companhias": grafico_companhias(ler("pontualidade_companhia_mensal"), saida),
        "aeroportos": grafico_aeroportos(ler("ranking_aeroportos_mensal"), saida),
        "rotas": grafico_rotas(ler("rotas_mensal"), saida),
        "hora_dia": grafico_hora_dia(ler("atraso_hora_dia_semana_mensal"), saida),
        "justificativas": grafico_justificativas(ler("justificativas_mensal"), saida),
    }
    (saida / "resumo_insights.json").write_text(
        json.dumps(resumo, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    logger.info("Gráficos salvos em %s", saida.resolve())
    spark.stop()


if __name__ == "__main__":
    main()
