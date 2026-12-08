"""Gera os gráficos de docs/visualizacao.md a partir dos CSVs reais em docs/img/dados/.
Uso (no host, fora do container; matplotlib não está no requirements.txt):
    python3 docs/img/gerar_graficos.py
"""
import csv
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

AQUI = os.path.dirname(os.path.abspath(__file__))
DADOS = os.path.join(AQUI, "dados")
FONTE = "Fonte: dataset de escala (5.000.000 eventos), estágios sql → dw → viz"


def ler(nome):
    with open(os.path.join(DADOS, nome), newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def fmt_milhoes(v):
    return "R$ " + f"{v / 1e6:,.2f}".replace(".", ",") + " mi"


def grafico_receita():
    rows = sorted(ler("escala_dashboard_dataset.csv"), key=lambda r: int(r["rank"]))
    cats = [f'{r["rank"]}º {r["category"]}' for r in rows]
    rev = [float(r["revenue"]) / 1e6 for r in rows]
    pct = [float(r["pct_share"]) for r in rows]
    fig, ax = plt.subplots(figsize=(9, 5.5))
    bars = ax.bar(cats, rev, color="#2b6cb0")
    for b, v, p in zip(bars, rev, pct):
        ax.text(b.get_x() + b.get_width() / 2, v + 0.4,
                f"R$ {v:.2f} mi\n{p:.2f}%".replace(".", ","),
                ha="center", va="bottom", fontsize=10)
    ax.set_ylim(0, max(rev) * 1.2)  # eixo começa em zero
    ax.set_ylabel("Receita de compras (R$ milhões)")
    ax.set_xlabel("Categoria (ordenada por rank de receita)")
    ax.set_title("Receita por categoria: as 5 categorias são equilibradas (~20% cada)", fontsize=12)
    ax.spines[["top", "right"]].set_visible(False)
    fig.text(0.01, 0.01, FONTE, fontsize=8, color="#555")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(os.path.join(AQUI, "receita_por_categoria.png"), dpi=150)
    plt.close(fig)


def grafico_funil():
    c = {r["event_type"]: int(r["count"]) for r in ler("escala_event_counts.csv")}
    etapas = [("view", "view (visualização)"), ("add_to_cart", "add_to_cart (carrinho)"),
              ("purchase", "purchase (compra)")]
    vals = [c[k] for k, _ in etapas]
    labels = [l for _, l in etapas]
    fig, ax = plt.subplots(figsize=(10, 5))
    cores = ["#2b6cb0", "#3182ce", "#63b3ed"]
    bars = ax.barh(labels[::-1], vals[::-1], color=cores[::-1])
    for b, v in zip(bars, vals[::-1]):
        ax.text(v + max(vals) * 0.01, b.get_y() + b.get_height() / 2,
                f"{v:,}".replace(",", "."), va="center", fontsize=10)
    t1 = vals[1] / vals[0] * 100
    t2 = vals[2] / vals[1] * 100
    t3 = vals[2] / vals[0] * 100
    ax.set_xlim(0, max(vals) * 1.15)
    ax.set_xlabel("Quantidade de eventos")
    ax.set_title("Funil de eventos: view → add_to_cart → purchase", fontsize=12)
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda x, _: f"{int(x):,}".replace(",", ".")))
    ax.spines[["top", "right"]].set_visible(False)
    resumo = (f"view → carrinho: {t1:.1f}%\ncarrinho → compra: {t2:.1f}%\n"
              f"view → compra: {t3:.1f}%").replace(".", ",")
    ax.text(0.98, 0.05, resumo, transform=ax.transAxes, ha="right", va="bottom", fontsize=10,
            bbox=dict(boxstyle="round", fc="#f7fafc", ec="#cbd5e0"))
    fig.text(0.01, 0.01, "Fonte: dataset de escala (5.000.000 eventos), contagem por event_type",
             fontsize=8, color="#555")
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(os.path.join(AQUI, "funil_eventos.png"), dpi=150)
    plt.close(fig)
    print(f"taxas: {t1:.2f} {t2:.2f} {t3:.2f}")


if __name__ == "__main__":
    grafico_receita()
    grafico_funil()
