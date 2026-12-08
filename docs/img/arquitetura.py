"""Fonte editável do desenho docs/img/arquitetura.png.

Gerar (precisa de matplotlib):
    python3 docs/img/arquitetura.py

Cores: azul = roda local/container Docker; laranja = roda na nuvem AWS
(Learner Lab, us-east-1); verde = camada de consumo; cinza = dados/arquivos.
"""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

W, H = 22, 13.4
fig, ax = plt.subplots(figsize=(W, H), dpi=100)
ax.set_xlim(0, W)
ax.set_ylim(0, H)
ax.axis("off")

AZUL, AZUL_C = "#1f5fa8", "#dbe9f8"
LARANJA, LARANJA_C = "#c25e00", "#fdebd6"
VERDE, VERDE_C = "#2e7d32", "#dff1e0"
CINZA, CINZA_C = "#555555", "#eeeeee"


def zona(x, y, w, h, titulo, cor, fundo):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.25",
                                fc=fundo, ec=cor, lw=2.5, ls="--", alpha=0.35, zorder=0))
    ax.text(x + 0.25, y + h - 0.3, titulo, fontsize=15, fontweight="bold",
            color=cor, va="top", zorder=5)


def caixa(x, y, w, h, texto, cor, fundo, fs=10.5, bold_first=True):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=fundo, ec=cor, lw=1.8, zorder=2))
    linhas = texto.split("\n")
    if bold_first and len(linhas) > 1:
        ax.text(x + w / 2, y + h - 0.12, linhas[0], ha="center", va="top",
                fontsize=fs + 0.5, fontweight="bold", color=cor, zorder=3)
        ax.text(x + w / 2, y + h - 0.12 - 0.34, "\n".join(linhas[1:]), ha="center",
                va="top", fontsize=fs - 0.5, color="#222222", zorder=3, linespacing=1.3)
    else:
        ax.text(x + w / 2, y + h / 2, texto, ha="center", va="center",
                fontsize=fs, fontweight="bold" if bold_first else "normal",
                color=cor, zorder=3)


def seta(x1, y1, x2, y2, cor="#333333", rot=None, ls="-", rad=0.0, dx=0, dy=0.12):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=18,
                                 lw=1.8, color=cor, ls=ls, zorder=4,
                                 connectionstyle=f"arc3,rad={rad}"))
    if rot:
        ax.text((x1 + x2) / 2 + dx, (y1 + y2) / 2 + dy, rot, ha="center", va="bottom",
                fontsize=9.5, color=cor, style="italic", zorder=6,
                bbox=dict(fc="white", ec="none", alpha=0.85, pad=1.2))


# Título
ax.text(W / 2, H - 0.3, "MercadoFacil: arquitetura do pipeline de dados (local + AWS)",
        ha="center", va="top", fontsize=20, fontweight="bold")

# Cabeçalhos de camada (colunas aproximadas)
for x, t in [(1.7, "1. Origem"), (5.4, "2. Ingestão"), (9.6, "3. Processamento"),
             (14.0, "4. Armazenamento / saída"), (18.9, "5. Consumo")]:
    ax.text(x, H - 1.0, t, ha="center", va="top", fontsize=13, fontweight="bold",
            color=CINZA)

# ---------------- ZONA LOCAL ----------------
zona(0.2, 6.55, 21.6, 5.1, "LOCAL: máquina do aluno, dentro do container Docker "
     "(python:3.10-slim-bookworm, JDK 17, Spark 3.5.1 local[*])", AZUL, AZUL_C)

caixa(0.4, 8.0, 2.7, 1.7, "gerar_dados.py\n--modo amostra / escala\nseed 42 (não alterado)",
      CINZA, CINZA_C)
caixa(0.4, 6.8, 2.7, 1.0, "data/amostra/\nevents, products,\nreviews, titles, features", CINZA, CINZA_C, fs=9.5)

caixa(4.0, 9.35, 3.2, 1.0, "./run.sh <estágio>\n--input / --output", AZUL, AZUL_C)

caixa(4.0, 7.7, 3.2, 1.3, "Estágios de leitura simples\nwordcount (MapReduce)\nnosql (documentos)  nlp  ml (sklearn)", AZUL, AZUL_C, fs=9.5)

caixa(8.1, 9.35, 3.4, 1.0, "Spark (PySpark local)\nstream  rdd  sql", AZUL, AZUL_C)
caixa(8.1, 7.7, 3.4, 1.3, "Cadeia analítica\nsql → dw (top 5) → viz\n(pct_share)", AZUL, AZUL_C, fs=9.5)
caixa(8.1, 6.75, 3.4, 0.8, "pipeline: orquestra os estágios", AZUL, AZUL_C, fs=9.5, bold_first=False)

caixa(12.4, 9.1, 3.4, 1.3, "Arquivos de saída\nCSV/JSON no --output\nrevenue_by_category, top_categories,\ndashboard_dataset, pipeline_summary", CINZA, CINZA_C, fs=9)
caixa(12.4, 7.2, 3.4, 1.5, "Job local (aws-lab/job)\nmesmo PySpark do Glue,\nlê data/amostra, grava em disco\n(volume pequeno)", AZUL, AZUL_C, fs=9.5)

caixa(17.0, 9.1, 4.5, 1.3, "API HTTP (estágio api)\nFastAPI + uvicorn, 0.0.0.0:8000\nsó leitura dos 4 arquivos de saída\n/health /receita-por-categoria /top-categorias /resumo",
      VERDE, VERDE_C, fs=9)
caixa(17.0, 7.2, 4.5, 1.5, "Clientes HTTP\ncurl, navegador, dashboard\n(gráficos PNG gerados em docs/img\na partir dos resultados)", VERDE, VERDE_C, fs=9.5)

# Setas locais
seta(3.1, 8.85, 4.0, 9.85, rot=None)
seta(3.1, 8.5, 4.0, 8.4)
seta(2.0, 8.0, 2.0, 7.8)
seta(7.2, 9.85, 8.1, 9.85)
seta(7.2, 8.3, 8.1, 8.3)
seta(9.8, 9.35, 9.8, 9.0, )
seta(9.8, 7.7, 9.8, 7.55)
seta(11.5, 9.85, 12.4, 9.8)
seta(11.5, 8.3, 12.4, 9.3, rad=-0.1)
seta(15.8, 9.75, 17.0, 9.75, rot="lê na subida", dy=0.1)
seta(19.25, 9.1, 19.25, 8.7, rot="HTTP/JSON", dx=0.9, dy=-0.05)
ax.text(4.0, 10.75, "Parte A: 11 estágios via ./run.sh (sem rede, sem credenciais AWS)",
        fontsize=11, color=AZUL, style="italic")

# ---------------- ZONA NUVEM ----------------
zona(0.2, 0.3, 21.6, 5.9, "NUVEM: AWS Academy Learner Lab, us-east-1, permissões da LabRole (por ARN)",
     LARANJA, LARANJA_C)

caixa(0.4, 1.0, 2.9, 1.6, "Terraform (local)\naws 5.31.0 + awscc 1.9.0\napply / destroy\ncria bucket, DB, job, crawler", AZUL, AZUL_C, fs=9)
caixa(0.4, 3.0, 2.9, 1.5, "aws-lab/data/escala\n5 M eventos\n(gerado local, gitignored)", CINZA, CINZA_C, fs=9.5)

caixa(4.0, 2.5, 3.2, 1.5, "ingest_raw.sh\naws s3 cp  (roda local)\nenvia sem alterar\npara raw/", AZUL, AZUL_C, fs=9.5)

caixa(8.1, 3.4, 3.4, 1.3, "Glue Job (glueetl, Glue 4.0)\nPySpark: G.1X × 2 workers\nraw → silver → gold", LARANJA, LARANJA_C, fs=9.5)
caixa(8.1, 1.5, 3.4, 1.4, "Glue Crawler\nmercado-gold-crawler\nlê gold/ e cria tabelas\nno Data Catalog", LARANJA, LARANJA_C, fs=9.5)

caixa(12.4, 4.2, 3.4, 0.9, "S3  raw/  (imutável)", LARANJA, LARANJA_C, bold_first=False, fs=10.5)
caixa(12.4, 3.05, 3.4, 0.95, "S3  silver/  + silver/quarentena/\nParquet tipado; rejeitados com motivo", LARANJA, LARANJA_C, bold_first=False, fs=9)
caixa(12.4, 1.75, 3.4, 1.1, "S3  gold/  Parquet\nreceita_por_categoria\nmetricas_por_event_type", LARANJA, LARANJA_C, fs=9)
caixa(12.4, 0.55, 3.4, 0.9, "Glue Data Catalog: bigdata_db", LARANJA, LARANJA_C, bold_first=False, fs=9.5)

caixa(17.0, 2.9, 4.5, 1.6, "Athena (SQL serverless)\nconsulta a gold via Data Catalog\ncobrança por TB escaneado\nresultados em athena-results/", LARANJA, LARANJA_C, fs=9.5)
caixa(17.0, 1.0, 4.5, 1.3, "Analista\nconsole Athena / scripts\n(evidências 1 a 6 em aws-lab/evidencias)", VERDE, VERDE_C, fs=9.5)

# Setas nuvem
seta(3.3, 3.8, 4.0, 3.5)
seta(5.6, 4.0, 12.4, 4.85, cor=LARANJA, rot="upload (S3 PUT)", rad=-0.3, dy=0.75, dx=-0.3)
seta(12.4, 4.65, 11.5, 4.35, cor=LARANJA, rot="lê", dy=0.1)
seta(11.5, 3.9, 12.4, 3.55, cor=LARANJA)
seta(11.5, 3.6, 12.4, 2.4, cor=LARANJA)
seta(12.4, 2.1, 11.5, 2.2, cor=LARANJA, rot="lê gold/", dy=0.1)
seta(9.8, 1.5, 12.4, 1.0, cor=LARANJA, rot="registra tabelas", dy=-0.35)
seta(15.8, 1.0, 17.0, 3.2, cor=LARANJA, rot="schema", dx=0.4, dy=-0.1)
seta(15.8, 2.3, 17.0, 3.6, cor=LARANJA, rot="dados Parquet", dx=0.7, dy=0.05)
seta(19.25, 2.9, 19.25, 2.3, cor=LARANJA)
# Terraform provisiona (pontilhado até o Glue Job)
seta(3.3, 1.7, 8.1, 2.0, cor=AZUL, ls=":", rot="provisiona bucket, DB, job, crawler", dy=-0.4)

# Ponte local -> nuvem
seta(1.85, 6.8, 1.85, 4.5, cor=CINZA, ls="--", rot="gerar --modo escala", dx=1.3, dy=0.3)

# Legenda
ly = 0.05
for i, (c, f, t) in enumerate([(AZUL, AZUL_C, "roda local / container"),
                               (LARANJA, LARANJA_C, "roda na nuvem AWS"),
                               (VERDE, VERDE_C, "consumo"),
                               (CINZA, CINZA_C, "dados / arquivos")]):
    x = 0.4 + i * 4.2
    ax.add_patch(FancyBboxPatch((x, ly), 0.4, 0.25, boxstyle="round,pad=0.01", fc=f, ec=c, lw=1.5))
    ax.text(x + 0.55, ly + 0.12, t, va="center", fontsize=10)

destino = os.path.join(os.path.dirname(os.path.abspath(__file__)), "arquitetura.png")
fig.savefig(destino, dpi=100, bbox_inches="tight", facecolor="white")
print("gerado", destino)
