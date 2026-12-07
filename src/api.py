"""Estágio api: API REST (sem --output; aceita --port, default 8000).

Lê os arquivos de saída dos estágios anteriores na inicialização e expõe
endpoints JSON sobre os dados processados.

Concorrência: FastAPI + uvicorn (ASGI, múltiplos workers assíncronos).
"""

import argparse
import csv
import json
import os
import sys

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException
import uvicorn

app = FastAPI()

# Dados carregados na inicialização (imutáveis durante a execução)
_dados: dict = {}


# ---------------------------------------------------------------------------
# Carregamento dos arquivos
# ---------------------------------------------------------------------------

def carregar_dados(input_dir: str) -> None:
    """Lê os quatro arquivos do diretório de entrada e popula _dados."""

    # 1. revenue_by_category.csv → lista de {category, revenue: "0.00"}
    rev_path = os.path.join(input_dir, "revenue_by_category.csv")
    receitas = []
    with open(rev_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            receitas.append({
                "category": row["category"],
                "revenue": f"{float(row['revenue']):.2f}",
            })
    receitas.sort(key=lambda r: r["category"])
    _dados["receita_por_categoria"] = receitas

    # Índice para busca O(1) por categoria (chave normalizada: strip+lower)
    _dados["receita_index"] = {r["category"].strip().lower(): r for r in receitas}

    # 2. dashboard_dataset.csv → lista de {category, revenue, rank (int), pct_share}
    #    Este arquivo é a fonte canônica para /top-categorias pois contém pct_share.
    dash_path = os.path.join(input_dir, "dashboard_dataset.csv")
    top = []
    with open(dash_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            top.append({
                "category": row["category"],
                "revenue": f"{float(row['revenue']):.2f}",
                "rank": int(row["rank"]),
                "pct_share": f"{float(row['pct_share']):.2f}",
            })
    top.sort(key=lambda r: r["rank"])
    _dados["top_categorias"] = top

    # 3. top_categories.csv — também carregado (pode ser necessário para verificações)
    top_path = os.path.join(input_dir, "top_categories.csv")
    top_raw = []
    with open(top_path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            top_raw.append({
                "category": row["category"],
                "revenue": f"{float(row['revenue']):.2f}",
                "rank": int(row["rank"]),
            })
    _dados["top_raw"] = top_raw

    # 4. pipeline_summary.json → dict
    summary_path = os.path.join(input_dir, "pipeline_summary.json")
    with open(summary_path, encoding="utf-8") as fh:
        _dados["resumo"] = json.load(fh)


# ---------------------------------------------------------------------------
# Resposta JSON com chaves ordenadas
# ---------------------------------------------------------------------------

def _json_response(data, status_code: int = 200) -> JSONResponse:
    content = json.dumps(data, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return JSONResponse(content=None, status_code=status_code,
                        media_type="application/json; charset=utf-8",
                        headers={"content-length": str(len(content))},
                        background=None)


def ordered_json(data, status_code: int = 200) -> JSONResponse:
    body = json.dumps(data, sort_keys=True, ensure_ascii=False)
    return JSONResponse(
        content=json.loads(body),  # garante serialização interna consistente
        status_code=status_code,
    )


# ---------------------------------------------------------------------------
# Handlers de exceção
# ---------------------------------------------------------------------------

@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request, exc):
    return ordered_json({"erro": str(exc.detail)}, status_code=exc.status_code)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    return ordered_json({"status": "ok"})


@app.get("/receita-por-categoria")
def receita_por_categoria():
    return ordered_json(_dados["receita_por_categoria"])


@app.get("/receita-por-categoria/{categoria}")
def receita_por_categoria_categoria(categoria: str):
    chave = categoria.strip().lower()
    item = _dados["receita_index"].get(chave)
    if item is None:
        return ordered_json(
            {"erro": f"categoria '{categoria}' não encontrada"},
            status_code=404,
        )
    return ordered_json(item)


@app.get("/top-categorias")
def top_categorias():
    return ordered_json(_dados["top_categorias"])


@app.get("/resumo")
def resumo():
    return ordered_json(_dados["resumo"])


# ---------------------------------------------------------------------------
# Ponto de entrada
# ---------------------------------------------------------------------------

def main(input_path: str, port: int = 8000) -> int:
    """Carrega os dados e sobe o servidor uvicorn em primeiro plano."""
    try:
        carregar_dados(input_path)
    except FileNotFoundError as exc:
        print(f"[api] arquivo não encontrado: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"[api] erro ao carregar dados: {exc}", file=sys.stderr)
        return 1

    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio api — API REST dos dados processados")
    parser.add_argument("--input", required=True, help="Diretório com os CSVs e JSON de saída do pipeline")
    parser.add_argument("--port", type=int, default=8000, help="Porta HTTP (default 8000)")
    args = parser.parse_args()
    sys.exit(main(args.input, args.port))
