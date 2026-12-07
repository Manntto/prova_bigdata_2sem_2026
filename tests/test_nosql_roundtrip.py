"""Testes do round-trip do estágio nosql.

Propriedade verificada:
    parse(printer(parse(x))) == parse(x)

Validado de duas formas:
1. Determinístico — sobre a amostra real data/amostra/products.json
2. Property-based  — com hypothesis, gerando catálogos sintéticos

**Validates: Requirements nosql (round-trip, parser, printer)**
"""

import json
import os

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.nosql import parse, printer, query_por_categoria

# ---------------------------------------------------------------------------
# Helpers / estratégias
# ---------------------------------------------------------------------------

SAMPLE_PATH = os.path.join(
    os.path.dirname(__file__),
    "..",
    "data",
    "amostra",
    "products.json",
)


def load_sample() -> list:
    with open(SAMPLE_PATH, encoding="utf-8") as fh:
        return json.load(fh)


# Gerador de produto sintético com tipos que o parser pode normalizar
product_strategy = st.fixed_dictionaries(
    {
        "product_id": st.one_of(st.integers(min_value=1, max_value=99999), st.floats(min_value=1, max_value=99999, allow_nan=False, allow_infinity=False)),
        "category": st.text(min_size=1, max_size=30, alphabet=st.characters(whitelist_categories=("Ll", "Lu"))),
        "brand": st.text(min_size=1, max_size=30, alphabet=st.characters(whitelist_categories=("Ll", "Lu"))),
        "price": st.floats(min_value=0.01, max_value=99999.0, allow_nan=False, allow_infinity=False),
        "title": st.text(min_size=1, max_size=80),
    }
)

catalog_strategy = st.lists(product_strategy, min_size=1, max_size=50)

# ---------------------------------------------------------------------------
# Testes determinísticos sobre a amostra real
# ---------------------------------------------------------------------------


def test_parse_normaliza_tipos_amostra():
    """Todos os product_id são int e todos os price são float após parse."""
    raw = load_sample()
    catalog = parse(raw)
    for doc in catalog:
        assert isinstance(doc["product_id"], int), f"product_id não é int: {doc['product_id']}"
        assert isinstance(doc["price"], float), f"price não é float: {doc['price']}"


def test_parse_ordem_campos_amostra():
    """A ordem dos campos de cada documento é product_id, category, brand, price, title."""
    raw = load_sample()
    catalog = parse(raw)
    expected_keys = ["product_id", "category", "brand", "price", "title"]
    for doc in catalog:
        assert list(doc.keys()) == expected_keys, f"Ordem inesperada: {list(doc.keys())}"


def test_roundtrip_deterministic_amostra():
    """parse(printer(parse(x))) == parse(x) sobre a amostra real."""
    raw = load_sample()
    parsed_once = parse(raw)
    printed = printer(parsed_once)
    # printer produz JSON; ao re-parsear devemos obter a mesma lista normalizada
    reprinted_raw = json.loads(printed)
    parsed_twice = parse(reprinted_raw)
    assert parsed_twice == parsed_once, "Round-trip falhou sobre a amostra real"


def test_query_por_categoria_amostra():
    """query_por_categoria retorna contagem correta para a amostra."""
    raw = load_sample()
    catalog = parse(raw)
    result = query_por_categoria(catalog)
    # Verificação manual da amostra (seed 42, 10 produtos):
    # eletronicos: 2000, 2005, 2007, 2008 → 4
    # livros: 2001, 2003, 2006 → 3
    # moda: 2002, 2004, 2009 → 3
    assert result["eletronicos"] == 4
    assert result["livros"] == 3
    assert result["moda"] == 3
    assert sum(result.values()) == len(catalog)


def test_query_soma_total_igual_numero_produtos():
    """A soma de todas as contagens deve ser igual ao número de produtos."""
    raw = load_sample()
    catalog = parse(raw)
    result = query_por_categoria(catalog)
    assert sum(result.values()) == len(catalog)


# ---------------------------------------------------------------------------
# Property-based tests (hypothesis)
# ---------------------------------------------------------------------------


@given(raw_list=catalog_strategy)
@settings(max_examples=200)
def test_roundtrip_property(raw_list):
    """parse(printer(parse(x))) == parse(x) para qualquer catálogo sintético.

    **Validates: Requirements nosql (round-trip)**
    """
    parsed_once = parse(raw_list)
    printed = printer(parsed_once)
    reprinted_raw = json.loads(printed)
    parsed_twice = parse(reprinted_raw)
    assert parsed_twice == parsed_once


@given(raw_list=catalog_strategy)
@settings(max_examples=200)
def test_parse_always_produces_correct_field_order(raw_list):
    """Após parse, todo documento tem campos na ordem product_id, category, brand, price, title.

    **Validates: Requirements nosql (parser)**
    """
    expected_keys = ["product_id", "category", "brand", "price", "title"]
    catalog = parse(raw_list)
    for doc in catalog:
        assert list(doc.keys()) == expected_keys


@given(raw_list=catalog_strategy)
@settings(max_examples=200)
def test_parse_always_coerces_types(raw_list):
    """Após parse, product_id é sempre int e price sempre float.

    **Validates: Requirements nosql (parser)**
    """
    catalog = parse(raw_list)
    for doc in catalog:
        assert isinstance(doc["product_id"], int)
        assert isinstance(doc["price"], float)


@given(raw_list=catalog_strategy)
@settings(max_examples=200)
def test_query_sum_equals_catalog_length(raw_list):
    """A soma das contagens por categoria é igual ao número de produtos.

    **Validates: Requirements nosql (query)**
    """
    catalog = parse(raw_list)
    result = query_por_categoria(catalog)
    assert sum(result.values()) == len(catalog)


@given(raw_list=catalog_strategy)
@settings(max_examples=100)
def test_printer_produces_valid_json(raw_list):
    """printer sempre produz JSON válido.

    **Validates: Requirements nosql (printer)**
    """
    catalog = parse(raw_list)
    printed = printer(catalog)
    # Deve deserializar sem erro
    recovered = json.loads(printed)
    assert isinstance(recovered, list)
    assert len(recovered) == len(catalog)
