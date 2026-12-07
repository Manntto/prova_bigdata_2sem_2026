"""Fixtures e estratégias hypothesis compartilhadas pelos testes do aws_lab.

Fornece:
- fixture `spark`: SparkSession local[*] com escopo de sessão (shutdown no
  final), reutilizada por todos os testes de propriedade;
- estratégias `eventos_strategy` / `produtos_strategy`: lotes sintéticos de
  eventos/produtos com defeitos controlados (duplicatas de event_id, nulos,
  event_type fora do domínio, price <= 0, price não numérico);
- fixtures de diretórios temporários de saída (tmp_path / tmp_factory).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from hypothesis import strategies as st

# Garante que `src/` e `aws-lab/` (pacote `job`) sejam importáveis nos
# testes (raiz do repo = pai de tests/).
REPO_ROOT = Path(__file__).resolve().parents[2]
for _p in (str(REPO_ROOT), str(REPO_ROOT / "src"), str(REPO_ROOT / "aws-lab")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ---------------------------------------------------------------------------
# SparkSession local[*] compartilhada por toda a sessão de testes
# ---------------------------------------------------------------------------

_SPARK_SESSION = None


def _build_spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("aws-lab-pbt")
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


@pytest.fixture(scope="session")
def spark():
    """SparkSession local[*] única por sessão, encerrada ao final."""
    global _SPARK_SESSION
    if _SPARK_SESSION is None:
        _SPARK_SESSION = _build_spark()
    yield _SPARK_SESSION
    if _SPARK_SESSION is not None:
        _SPARK_SESSION.stop()
        _SPARK_SESSION = None


# ---------------------------------------------------------------------------
# Diretórios de saída temporários
# ---------------------------------------------------------------------------


@pytest.fixture
def output_dir(tmp_path):
    """Diretório base de saída espelhando os prefixos S3 (silver/, gold/...)."""
    base = tmp_path / "out"
    for sub in (
        "silver",
        "silver/quarentena",
        "gold/receita_por_categoria",
        "gold/metricas_por_event_type",
    ):
        (base / sub).mkdir(parents=True, exist_ok=True)
    return base


@pytest.fixture
def input_dir(tmp_path):
    """Diretório de entrada (raw) para o job local."""
    d = tmp_path / "raw"
    d.mkdir()
    return d


# ---------------------------------------------------------------------------
# Estratégias hypothesis: eventos e produtos sintéticos
# ---------------------------------------------------------------------------

EVENT_TYPES = ("view", "add_to_cart", "purchase")
# event_type fora do domínio (R4)
EVENT_TYPES_INVALIDOS = ("click", "", "purchasee", "VIEW", "add-to-cart", "remove")
CATEGORIAS = ("eletronicos", "livros", "casa", "moda", "esporte", "brinquedos")


_LETRA_DIGITO = "0123456789abcdefghijklmnopqrstuvwxyz"
_event_id_base = st.text(alphabet=_LETRA_DIGITO, min_size=1, max_size=12)


def _price_defeituoso():
    """price inválido: <= 0 (R5) ou não numérico (R1)."""
    return st.one_of(
        st.just(0),
        st.floats(max_value=-0.01, min_value=-1000.0, allow_nan=False),
        st.sampled_from(("abc", "", None, "12,90", [1], "n/a")),
    )


def _price_valido():
    return st.floats(min_value=0.01, max_value=5000.0, allow_nan=False)


def _price_qualquer():
    """price que pode ser válido, <= 0 ou não numérico."""
    return st.one_of(_price_valido(), _price_defeituoso())


def _ts_valido():
    return st.integers(min_value=1_500_000_000, max_value=1_900_000_000)


def _ts_defeituoso():
    return st.one_of(
        st.none(),
        st.sampled_from(("abc", "", "1700000000.5x")),
        st.integers(min_value=-10**12, max_value=-1),
    )


def evento_valido(event_id, user_id, product_id, event_type, price, ts):
    """Um evento válido individual (gerado fora do `st` normal)."""
    return {
        "event_id": event_id,
        "user_id": user_id,
        "product_id": product_id,
        "event_type": event_type,
        "price": price,
        "ts": ts,
    }


@st.composite
def _evento(draw, ids_validos=None, product_ids=None):
    """Um evento sintético, podendo carregar defeitos controlados."""
    return {
        "event_id": draw(
            st.one_of(
                _event_id_base,
                st.none(),
                st.just(""),
            )
        ),
        "user_id": draw(
            st.one_of(
                _event_id_base,
                st.none(),
            )
        ),
        "product_id": draw(
            st.one_of(
                st.sampled_from(product_ids) if product_ids else _event_id_base,
                st.none(),
                st.just(""),
            )
        ),
        "event_type": draw(
            st.one_of(
                st.sampled_from(EVENT_TYPES),
                st.none(),
                st.just(""),
                st.sampled_from(EVENT_TYPES_INVALIDOS),
            )
        ),
        "price": draw(_price_qualquer()),
        "ts": draw(st.one_of(_ts_valido(), _ts_defeituoso())),
    }


@st.composite
def eventos_strategy(draw, min_size=1, max_size=50, duplicatas=True):
    """Lote sintético de eventos com defeitos controlados.

    Gera `st.lists` de dicionários. Quando `duplicatas=True`, sorteia zero
    ou mais posições para repetir um event_id já presente (R3); a posição
    repetida reaproveita o event_id do primeiro registro com esse id.
    """
    lote = draw(
        st.lists(
            _evento(),
            min_size=min_size,
            max_size=max_size,
        )
    )
    if duplicatas and lote:
        n_dup = draw(st.integers(min_value=0, max_value=max(1, len(lote) // 2)))
        idxs = draw(
            st.lists(
                st.integers(min_value=0, max_value=len(lote) - 1),
                min_size=n_dup,
                max_size=n_dup,
            )
        )
        for i in idxs:
            outro = draw(st.integers(min_value=0, max_value=len(lote) - 1))
            if lote[outro].get("event_id"):
                lote[i] = dict(lote[i])
                lote[i]["event_id"] = lote[outro]["event_id"]
    return lote


@st.composite
def produtos_strategy(draw, min_size=1, max_size=12):
    """Catálogo sintético de produtos: product_id + category (sem defeitos)."""
    product_ids = draw(
        st.lists(
            _event_id_base,
            min_size=min_size,
            max_size=max_size,
            unique=True,
        )
    )
    return [
        {
            "product_id": pid,
            "category": draw(st.sampled_from(CATEGORIAS)),
        }
        for pid in product_ids
    ]


@st.composite
def eventos_com_produtos(draw, min_size=1, max_size=50):
    """Par (eventos, produtos) coerente: eventos referenciam products gerados."""
    produtos = draw(produtos_strategy(min_size=1, max_size=8))
    product_ids = [p["product_id"] for p in produtos]
    lote = draw(
        st.lists(
            _evento(product_ids=product_ids),
            min_size=min_size,
            max_size=max_size,
        )
    )
    return lote, produtos
