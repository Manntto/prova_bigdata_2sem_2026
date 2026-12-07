"""Testes de propriedade P3 e P4 — transforms.py (aws-bigdata-pipeline).

# Feature: aws-bigdata-pipeline, Property 3
# Feature: aws-bigdata-pipeline, Property 4

P3: Receita por categoria iguala modelo de referência (defaultdict Python puro).
    Validates: Requirements 4.2, 4.5

P4: Schema gold válido e sem nulos obrigatórios; arredondamento a 2 casas.
    Validates: Requirements 4.1, 5.2, 5.4
"""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path

import pytest
from hypothesis import given, settings, assume
from hypothesis import strategies as st
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType

# ---------------------------------------------------------------------------
# sys.path: garante importação de aws-lab/ e src/
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[2]
for _p in (str(REPO_ROOT), str(REPO_ROOT / "aws-lab")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from job import transforms  # noqa: E402
from tests.aws_lab.conftest import (  # noqa: E402
    CATEGORIAS,
    eventos_strategy,
    produtos_strategy,
)

# ---------------------------------------------------------------------------
# Estratégias específicas para P3/P4: eventos válidos (sem defeitos)
# ---------------------------------------------------------------------------

EVENT_TYPES_VALIDOS = ("view", "add_to_cart", "purchase")
_LETRA_DIGITO = "0123456789abcdefghijklmnopqrstuvwxyz"
_id_st = st.text(alphabet=_LETRA_DIGITO, min_size=1, max_size=12)


@st.composite
def _evento_valido_com_produto(draw, product_ids):
    """Evento sem defeitos que referencia um product_id do catálogo."""
    return {
        "event_id": draw(_id_st),
        "user_id": draw(_id_st),
        "product_id": draw(st.sampled_from(product_ids)),
        "event_type": draw(st.sampled_from(EVENT_TYPES_VALIDOS)),
        "price": draw(st.floats(min_value=0.01, max_value=5000.0, allow_nan=False)),
        "ts": draw(st.integers(min_value=1_500_000_000, max_value=1_900_000_000)),
    }


@st.composite
def eventos_validos_com_produtos(draw, min_eventos=1, max_eventos=60):
    """Par (eventos válidos, produtos) coerente, sem defeitos de validação."""
    produtos = draw(
        st.lists(
            st.fixed_dictionaries(
                {
                    "product_id": _id_st,
                    "category": st.sampled_from(CATEGORIAS),
                }
            ),
            min_size=1,
            max_size=10,
            unique_by=lambda p: p["product_id"],
        )
    )
    product_ids = [p["product_id"] for p in produtos]

    eventos = draw(
        st.lists(
            _evento_valido_com_produto(product_ids=product_ids),
            min_size=min_eventos,
            max_size=max_eventos,
        )
    )
    return eventos, produtos


# ---------------------------------------------------------------------------
# Modelo de referência Python puro (Property 3)
# ---------------------------------------------------------------------------


def modelo_referencia_receita(eventos: list[dict], produtos: list[dict]) -> dict[str, float]:
    """Calcula receita por categoria em Python puro (defaultdict).

    Lógica equivalente a receita_por_categoria(silver, products):
    - filtra event_type == 'purchase';
    - junta por product_id → category;
    - soma os prices por category;
    - arredonda a 2 casas decimais.

    Retorna: dict {category: revenue} ordenado por category.
    """
    cat_por_produto: dict[str, str] = {p["product_id"]: p["category"] for p in produtos}
    acumulador: defaultdict[str, float] = defaultdict(float)

    for ev in eventos:
        if ev.get("event_type") != "purchase":
            continue
        pid = str(ev.get("product_id", ""))
        cat = cat_por_produto.get(pid)
        if cat is None:
            continue
        price = ev.get("price", 0.0)
        try:
            acumulador[cat] += float(price)
        except (TypeError, ValueError):
            continue

    return {cat: round(total, 2) for cat, total in acumulador.items()}


# ---------------------------------------------------------------------------
# Helpers para construir DataFrames silver e products
# ---------------------------------------------------------------------------


def _make_silver(spark, eventos: list[dict]):
    """Cria DataFrame silver a partir de eventos válidos."""
    rows = [
        (
            str(ev["event_id"]),
            str(ev.get("user_id", "")),
            str(ev["product_id"]),
            str(ev["event_type"]),
            float(ev["price"]),
        )
        for ev in eventos
    ]
    base = spark.createDataFrame(
        rows,
        schema=(
            "event_id string, user_id string, product_id string, "
            "event_type string, price double"
        ),
    )
    return base.withColumn(
        "event_time", F.to_timestamp(F.lit("2023-11-14 22:13:20"))
    ).select("event_id", "user_id", "product_id", "event_type", "price", "event_time")


def _make_products(spark, produtos: list[dict]):
    """Cria DataFrame products a partir de lista de dicts."""
    rows = [(str(p["product_id"]), str(p["category"])) for p in produtos]
    return spark.createDataFrame(rows, schema="product_id string, category string")


# ---------------------------------------------------------------------------
# Property 3: Receita por categoria iguala modelo de referência
# ---------------------------------------------------------------------------


# Feature: aws-bigdata-pipeline, Property 3
@settings(max_examples=100, deadline=None)
@given(par=eventos_validos_com_produtos())
def test_p3_receita_por_categoria_iguala_modelo_referencia(spark, par):
    """**Validates: Requirements 4.2, 4.5**

    Para qualquer conjunto de eventos válidos e produtos, o resultado de
    receita_por_categoria(silver, products) é igual, linha a linha
    (tolerância ≤ 0,01), ao modelo de referência implementado em Python
    puro (defaultdict: soma dos preços dos eventos purchase, agrupado por
    category do produto). Uma linha por categoria com ≥1 purchase,
    ordenado por category asc.
    """
    eventos, produtos = par

    # Modelo de referência (Python puro, sem Spark)
    esperado = modelo_referencia_receita(eventos, produtos)

    # Resultado do job Spark
    silver_df = _make_silver(spark, eventos)
    products_df = _make_products(spark, produtos)
    resultado_df = transforms.receita_por_categoria(silver_df, products_df)
    resultado = {r["category"]: r["revenue"] for r in resultado_df.collect()}

    # 1) As categorias presentes devem ser exatamente as do modelo
    assert set(resultado.keys()) == set(esperado.keys()), (
        f"Categorias divergem.\n"
        f"  Esperado (referência): {sorted(esperado.keys())}\n"
        f"  Obtido   (Spark):      {sorted(resultado.keys())}"
    )

    # 2) Valores linha a linha com tolerância ≤ 0,01
    for cat, rev_esperado in esperado.items():
        rev_obtido = resultado[cat]
        assert abs(rev_obtido - rev_esperado) <= 0.01, (
            f"category={cat!r}: esperado={rev_esperado}, obtido={rev_obtido}, "
            f"diff={abs(rev_obtido - rev_esperado):.4f} > 0.01"
        )

    # 3) Resultado ordenado por category asc
    cats = resultado_df.select("category").rdd.flatMap(lambda x: x).collect()
    assert cats == sorted(cats), f"Ordem incorreta: {cats}"

    # 4) Exatamente 1 linha por categoria
    assert len(resultado) == len(set(resultado.keys()))


# ---------------------------------------------------------------------------
# Property 4: Schema gold válido e sem nulos obrigatórios
# ---------------------------------------------------------------------------


# Feature: aws-bigdata-pipeline, Property 4
@settings(max_examples=100, deadline=None)
@given(par=eventos_validos_com_produtos(min_eventos=1, max_eventos=50))
def test_p4_schema_receita_por_categoria(spark, par):
    """**Validates: Requirements 4.1, 5.2, 5.4**

    Para qualquer entrada válida, receita_por_categoria tem exatamente o
    schema (category: StringType, revenue: DoubleType); nenhuma linha tem
    campo obrigatório nulo; revenue tem 2 casas decimais.
    """
    eventos, produtos = par

    silver_df = _make_silver(spark, eventos)
    products_df = _make_products(spark, produtos)
    df = transforms.receita_por_categoria(silver_df, products_df)

    # 4.1a — schema exato: exatamente 2 campos, na ordem e tipos corretos
    fields = df.schema.fields
    assert len(fields) == 2, f"receita_por_categoria deve ter 2 campos, tem {len(fields)}: {[f.name for f in fields]}"
    assert fields[0].name == "category", f"campo 0 deve ser 'category', é '{fields[0].name}'"
    assert isinstance(fields[0].dataType, StringType), (
        f"category deve ser StringType, é {fields[0].dataType}"
    )
    assert fields[1].name == "revenue", f"campo 1 deve ser 'revenue', é '{fields[1].name}'"
    assert isinstance(fields[1].dataType, DoubleType), (
        f"revenue deve ser DoubleType, é {fields[1].dataType}"
    )

    rows = df.collect()
    for row in rows:
        # 4.1b — sem nulos obrigatórios
        assert row["category"] is not None, "category não pode ser nulo"
        assert row["revenue"] is not None, "revenue não pode ser nulo"

        # 4.1c — revenue com 2 casas decimais (arredondamento correto)
        rev = row["revenue"]
        assert round(rev, 2) == rev, (
            f"revenue={rev} deve ter no máximo 2 casas decimais "
            f"(round(rev, 2)={round(rev, 2)})"
        )


# Feature: aws-bigdata-pipeline, Property 4
@settings(max_examples=100, deadline=None)
@given(par=eventos_validos_com_produtos(min_eventos=1, max_eventos=50))
def test_p4_schema_metricas_por_event_type(spark, par):
    """**Validates: Requirements 4.1, 5.2, 5.4**

    Para qualquer entrada válida, metricas_por_event_type tem exatamente o
    schema (event_type: StringType, total_eventos: LongType, receita:
    DoubleType, preco_medio: DoubleType); nenhuma linha tem campo
    obrigatório nulo; receita e preco_medio têm 2 casas decimais.
    """
    eventos, produtos = par

    silver_df = _make_silver(spark, eventos)
    df = transforms.metricas_por_event_type(silver_df)

    # 4.1a — schema exato: 4 campos, nomes, tipos e ordem corretos
    fields = df.schema.fields
    expected_schema = [
        ("event_type", StringType),
        ("total_eventos", LongType),
        ("receita", DoubleType),
        ("preco_medio", DoubleType),
    ]
    assert len(fields) == 4, (
        f"metricas_por_event_type deve ter 4 campos, tem {len(fields)}: "
        f"{[f.name for f in fields]}"
    )
    for i, (nome_esp, tipo_esp) in enumerate(expected_schema):
        assert fields[i].name == nome_esp, (
            f"campo {i} deve ser '{nome_esp}', é '{fields[i].name}'"
        )
        assert isinstance(fields[i].dataType, tipo_esp), (
            f"campo {i} ('{nome_esp}') deve ser {tipo_esp.__name__}, "
            f"é {type(fields[i].dataType).__name__}"
        )

    rows = df.collect()
    for row in rows:
        # 4.1b — sem nulos obrigatórios
        assert row["event_type"] is not None, "event_type não pode ser nulo"
        assert row["total_eventos"] is not None, "total_eventos não pode ser nulo"
        assert row["receita"] is not None, "receita não pode ser nulo"
        assert row["preco_medio"] is not None, "preco_medio não pode ser nulo"

        # 4.1c — receita e preco_medio com 2 casas decimais
        for campo in ("receita", "preco_medio"):
            val = row[campo]
            assert round(val, 2) == val, (
                f"{campo}={val} deve ter no máximo 2 casas decimais "
                f"(round({campo}, 2)={round(val, 2)})"
            )

        # 4.1d — total_eventos >= 1 (sem linhas fantasma)
        assert row["total_eventos"] >= 1, (
            f"total_eventos deve ser >= 1, é {row['total_eventos']}"
        )

        # 4.1e — event_type deve ser do domínio válido (pois silver só tem válidos)
        assert row["event_type"] in EVENT_TYPES_VALIDOS, (
            f"event_type inválido: {row['event_type']!r}"
        )
