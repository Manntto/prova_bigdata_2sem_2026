"""Smoke tests das transformações silver → gold (transforms.py).

Constrói DataFrames pequenos com Spark (fixture do conftest) e confere a
receita esperada calculada à mão (2 categorias com valores conhecidos,
round 2) e o schema exato das duas tabelas gold. Também valida a
consolidação em CSV único (header, 2 casas, ordenação).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "aws-lab"))

from job import transforms  # noqa: E402


@pytest.fixture(scope="module")
def spark_mod(spark):
    """Delega à SparkSession de sessão do conftest.

    `getOrCreate` devolveria a MESMA sessão compartilhada; chamando
    `stop()` nela os testes seguintes (ex.: validação) quebrariam. Por
    isso este módulo apenas reutiliza a fixture `spark` de sessão.
    """
    return spark


SILVER_ROWS = [
    # eletronicos: 2 purchases (100.00 + 49.99 = 149.99)
    ("e1", "u1", "p1", "view", 100.00),
    ("e2", "u1", "p1", "purchase", 100.00),
    ("e3", "u2", "p2", "purchase", 49.99),
    # livros: 1 purchase (10.10)
    ("e4", "u3", "p3", "purchase", 10.10),
    ("e5", "u3", "p3", "add_to_cart", 10.10),
    ("e6", "u4", "p4", "add_to_cart", 25.50),
]
PRODUCTS_ROWS = [
    ("p1", "eletronicos"),
    ("p2", "eletronicos"),
    ("p3", "livros"),
    ("p4", "livros"),
    ("p9", "brinquedos"),  # sem purchase: nao pode aparecer
]


def _silver(spark_mod):
    from pyspark.sql import functions as F

    base = spark_mod.createDataFrame(
        SILVER_ROWS,
        schema="event_id string, user_id string, product_id string, "
        "event_type string, price double",
    )
    return base.withColumn(
        "event_time", F.to_timestamp(F.lit("2023-11-14 22:13:20"))
    ).select("event_id", "user_id", "product_id", "event_type", "price", "event_time")


def _products(spark_mod):
    return spark_mod.createDataFrame(
        PRODUCTS_ROWS,
        schema="product_id string, category string",
    )


def test_receita_por_categoria_valores_e_schema(spark_mod):
    silver = _silver(spark_mod)
    products = _products(spark_mod)

    df = transforms.receita_por_categoria(silver, products)
    rows = df.collect()

    # receita calculada à mão
    # eletronicos: 100.00 + 49.99 = 149.99
    # livros: 10.10
    assert len(rows) == 2
    by_cat = {r["category"]: r["revenue"] for r in rows}
    assert set(by_cat) == {"eletronicos", "livros"}
    assert by_cat["livros"] == pytest.approx(10.10, abs=0.01)
    assert by_cat["eletronicos"] == pytest.approx(149.99, abs=0.01)

    # categoria sem purchase nao aparece
    assert "brinquedos" not in by_cat

    # schema exato: (category: string, revenue: double)
    fields = df.schema.fields
    assert [f.name for f in fields] == ["category", "revenue"]
    assert fields[0].dataType.simpleString() == "string"
    assert fields[1].dataType.simpleString() == "double"

    # 1 linha por categoria
    cats = [r["category"] for r in rows]
    assert cats == sorted(cats)


def test_metricas_por_event_type_valores_e_schema(spark_mod):
    silver = _silver(spark_mod)
    df = transforms.metricas_por_event_type(silver)
    rows = df.collect()

    by_type = {r["event_type"]: r for r in rows}
    assert set(by_type) == {"view", "add_to_cart", "purchase"}

    # add_to_cart: 2 eventos, receita 0.0, preco_medio (10.10+25.50)/2 = 17.80
    atc = by_type["add_to_cart"]
    assert atc["total_eventos"] == 2
    assert atc["receita"] == pytest.approx(0.0, abs=0.001)
    assert atc["preco_medio"] == pytest.approx(17.80, abs=0.01)

    # view: 1 evento, receita 0.0, preco_medio 100.00
    v = by_type["view"]
    assert v["total_eventos"] == 1
    assert v["receita"] == pytest.approx(0.0, abs=0.001)
    assert v["preco_medio"] == pytest.approx(100.00, abs=0.01)

    # purchase: 3 eventos, receita 100.00+49.99+10.10 = 160.09,
    # preco_medio 160.09/3 = 53.3633 -> 53.36
    p = by_type["purchase"]
    assert p["total_eventos"] == 3
    assert p["receita"] == pytest.approx(160.09, abs=0.01)
    assert p["preco_medio"] == pytest.approx(53.36, abs=0.01)

    # schema exato
    fields = df.schema.fields
    assert [f.name for f in fields] == [
        "event_type", "total_eventos", "receita", "preco_medio",
    ]
    assert [f.dataType.simpleString() for f in fields] == [
        "string", "bigint", "double", "double",
    ]

    types = [r["event_type"] for r in rows]
    assert types == sorted(types)


def test_consolidar_csv(spark_mod, tmp_path):
    silver = _silver(spark_mod)
    products = _products(spark_mod)
    df = transforms.receita_por_categoria(silver, products)

    csv_path = tmp_path / "receita_por_categoria.csv"
    transforms.consolidar_csv(df, str(csv_path))

    conteudo = csv_path.read_text(encoding="utf-8")
    linhas = conteudo.split("\n")
    assert linhas[0] == "category,revenue"
    assert linhas[1] == "eletronicos,149.99"
    assert linhas[2] == "livros,10.10"
    assert conteudo.endswith("\n")
