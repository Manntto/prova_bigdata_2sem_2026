"""Estágio nosql: catálogo de produtos em modelo de documento NoSQL.

Modelo NoSQL escolhido: modelo de **documento** (document store), onde cada
produto é um documento independente com todos os seus campos. Essa escolha é
adequada para catálogos de e-commerce porque os produtos têm atributos
heterogêneos que variam por categoria, o acesso típico é por product_id (chave
primária do documento) e a contagem por categoria é uma operação de agregação
natural nesse modelo.

Contrato:
  - parse(raw_list)       : lista de dicts → lista normalizada de dicts ordenados
                            (product_id: int, price: float; ordem de campos
                             product_id, category, brand, price, title)
  - printer(catalog)      : lista normalizada → string JSON (array)
  - query_por_categoria(catalog) : lista normalizada → dict {categoria: count}
  - main(input_path, output_path) : lê JSON, processa, grava catalog_query.json

Round-trip garantido: parse(printer(parse(x))) == parse(x)
"""

import argparse
import json
import sys
from collections import OrderedDict


# ---------------------------------------------------------------------------
# Modelo de documento
# ---------------------------------------------------------------------------

FIELD_ORDER = ["product_id", "category", "brand", "price", "title"]


def _normalizar_documento(raw: dict) -> dict:
    """Normaliza um produto para o modelo de documento NoSQL.

    Regras:
    - product_id → int
    - price → float
    - Ordem de campos: product_id, category, brand, price, title
    """
    return {
        "product_id": int(raw["product_id"]),
        "category": raw["category"],
        "brand": raw["brand"],
        "price": float(raw["price"]),
        "title": raw["title"],
    }


def parse(raw_list: list) -> list:
    """Recebe uma lista de dicts brutos e retorna a lista normalizada.

    Cada documento normalizado segue o schema do modelo de documento NoSQL:
      { product_id: int, category: str, brand: str, price: float, title: str }

    A ordem dos campos é fixada em product_id, category, brand, price, title.
    """
    return [_normalizar_documento(doc) for doc in raw_list]


def printer(catalog: list) -> str:
    """Serializa a lista normalizada de documentos de volta para JSON (array).

    É o inverso de parse: printer produz a representação canônica que,
    ao ser re-parseada, gera um resultado idêntico ao parse original.
    Garante a propriedade: parse(printer(parse(x))) == parse(x).
    """
    return json.dumps(catalog, ensure_ascii=False, separators=(", ", ": "))


# ---------------------------------------------------------------------------
# Consulta / agregação NoSQL
# ---------------------------------------------------------------------------

def query_por_categoria(catalog: list) -> dict:
    """Conta documentos por categoria (agregação no modelo de documento).

    Equivale a uma operação GROUP BY category COUNT(*) em SQL, ou a um
    pipeline de agregação { $group: { _id: "$category", count: { $sum: 1 } } }
    em MongoDB — operação natural no modelo de documento.

    Retorna: dict { categoria: quantidade_de_produtos }
    """
    contagem: dict = {}
    for doc in catalog:
        cat = doc["category"]
        contagem[cat] = contagem.get(cat, 0) + 1
    return contagem


# ---------------------------------------------------------------------------
# Entrypoint principal
# ---------------------------------------------------------------------------

def main(input_path: str, output_path: str) -> int:
    """Lê products.json, executa parse + query, grava catalog_query.json.

    Retorna 0 em sucesso, != 0 em falha.
    """
    try:
        with open(input_path, "r", encoding="utf-8") as fh:
            raw_list = json.load(fh)
    except FileNotFoundError:
        print(f"[nosql] arquivo de entrada não encontrado: {input_path}", file=sys.stderr)
        return 1
    except json.JSONDecodeError as exc:
        print(f"[nosql] JSON inválido em {input_path}: {exc}", file=sys.stderr)
        return 1

    if not isinstance(raw_list, list):
        print(f"[nosql] esperava array JSON, got {type(raw_list).__name__}", file=sys.stderr)
        return 1

    try:
        catalog = parse(raw_list)
        result = query_por_categoria(catalog)

        output_json = json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2)

        with open(output_path, "w", encoding="utf-8") as fh:
            fh.write(output_json)
            fh.write("\n")
    except Exception as exc:  # noqa: BLE001
        print(f"[nosql] erro ao processar: {exc}", file=sys.stderr)
        return 1

    return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Estágio nosql: contagem de produtos por categoria"
    )
    parser.add_argument("--input", required=True, help="Caminho para products.json")
    parser.add_argument("--output", required=True, help="Caminho do arquivo de saída catalog_query.json")
    args = parser.parse_args()

    sys.exit(main(args.input, args.output))
