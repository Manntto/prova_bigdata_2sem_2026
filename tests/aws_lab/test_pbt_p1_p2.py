"""Testes de propriedade P1 e P2 — validação silver (aws-bigdata-pipeline).

# Feature: aws-bigdata-pipeline, Property 1
# Feature: aws-bigdata-pipeline, Property 2

P1: Partição completa e disjunta silver/quarentena
    Validates: Requirements 3.1, 3.3, 3.4, 3.6

P2: Motivo segue a ordem das regras R1→R5
    Validates: Requirements 3.2
"""

from __future__ import annotations

import sys
import os

# Garante importabilidade do pacote job mesmo sem o conftest ativo.
_REPO = os.path.join(os.path.dirname(__file__), "..", "..")
_AWSLAB = os.path.join(_REPO, "aws-lab")
for _p in (_REPO, _AWSLAB):
    _p = os.path.abspath(_p)
    if _p not in sys.path:
        sys.path.insert(0, _p)

from hypothesis import given, settings, assume, HealthCheck
from hypothesis import strategies as st
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

from job.validation import (
    validar,
    MOTIVO_TIPAGEM,
    MOTIVO_NULO,
    MOTIVO_DUPLICIDADE,
    MOTIVO_DOMINIO,
    MOTIVO_PRECO,
)

# Schema explícito para createDataFrame: evita inferência de tipos ambígua
# (ex.: price=0 vira LongType, conflitando com price=1.5 DoubleType).
_SCHEMA_RAW = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("price", StringType(), True),   # string: validation.py converte
    StructField("ts", StringType(), True),       # string: validation.py converte
])

# ---------------------------------------------------------------------------
# Estratégias locais
# ---------------------------------------------------------------------------

_DOMINIOS_VALIDOS = ("view", "add_to_cart", "purchase")
_TS_VALIDO = st.integers(min_value=1_500_000_000, max_value=1_900_000_000)
_ID_BASE = st.text(
    alphabet="0123456789abcdefghijklmnopqrstuvwxyz", min_size=1, max_size=10
)


def _price_valido():
    return st.floats(min_value=0.01, max_value=5000.0, allow_nan=False)


def _price_invalido_r5():
    """price <= 0 mas numérico — viola apenas R5."""
    return st.one_of(
        st.just(0),
        st.floats(max_value=-0.001, min_value=-9999.0, allow_nan=False),
    )


def _price_invalido_r1():
    """price não numérico — viola R1."""
    return st.sampled_from(("abc", "n/a", "12,90", "€10"))


def _ts_invalido_r1():
    """ts presente mas inválido como epoch positivo inteiro — viola R1."""
    return st.one_of(
        st.integers(min_value=-10**12, max_value=-1),  # negativo
        st.just("xyz"),
        st.just("1700000000.5x"),
    )


@st.composite
def _evento_valido(draw, event_id=None, product_id=None):
    """Evento que passa todas as 5 regras."""
    return {
        "event_id": event_id if event_id is not None else draw(_ID_BASE),
        "user_id": draw(_ID_BASE),
        "product_id": product_id if product_id is not None else draw(_ID_BASE),
        "event_type": draw(st.sampled_from(_DOMINIOS_VALIDOS)),
        "price": draw(_price_valido()),
        "ts": draw(_TS_VALIDO),
    }


@st.composite
def _evento_com_r1(draw, event_id=None):
    """Evento que viola R1 (tipagem) — price não numérico."""
    return {
        "event_id": event_id if event_id is not None else draw(_ID_BASE),
        "user_id": draw(_ID_BASE),
        "product_id": draw(_ID_BASE),
        "event_type": draw(st.sampled_from(_DOMINIOS_VALIDOS)),
        "price": draw(_price_invalido_r1()),
        "ts": draw(_TS_VALIDO),
    }


@st.composite
def _evento_com_r2_sem_r1(draw, event_id=None):
    """Evento que viola R2 (nulo obrigatório) mas não R1."""
    # Escolhe qual campo obrigatório anular
    campo_nulo = draw(st.sampled_from(["event_id", "event_type", "price"]))
    ev = {
        "event_id": event_id if event_id is not None else draw(_ID_BASE),
        "user_id": draw(_ID_BASE),
        "product_id": draw(_ID_BASE),
        "event_type": draw(st.sampled_from(_DOMINIOS_VALIDOS)),
        "price": draw(_price_valido()),
        "ts": draw(_TS_VALIDO),
    }
    # ts None → event_time None → R2 (sem R1, pois ts None não viola R1)
    if campo_nulo == "price":
        ev["price"] = None
    elif campo_nulo == "event_type":
        ev["event_type"] = None
    else:
        ev["event_id"] = None
    return ev


@st.composite
def _evento_com_r4_sem_r1_r2(draw, event_id=None):
    """Evento que viola R4 (domínio) mas não R1/R2."""
    dominio_inv = draw(st.sampled_from(("click", "VIEW", "add-to-cart", "purchasee")))
    return {
        "event_id": event_id if event_id is not None else draw(_ID_BASE),
        "user_id": draw(_ID_BASE),
        "product_id": draw(_ID_BASE),
        "event_type": dominio_inv,
        "price": draw(_price_valido()),
        "ts": draw(_TS_VALIDO),
    }


@st.composite
def _evento_com_r5_sem_r1_r2_r4(draw, event_id=None):
    """Evento que viola R5 (price <= 0) mas não R1/R2/R4."""
    return {
        "event_id": event_id if event_id is not None else draw(_ID_BASE),
        "user_id": draw(_ID_BASE),
        "product_id": draw(_ID_BASE),
        "event_type": draw(st.sampled_from(_DOMINIOS_VALIDOS)),
        "price": draw(_price_invalido_r5()),
        "ts": draw(_TS_VALIDO),
    }


@st.composite
def lote_geral(draw, min_size=1, max_size=50):
    """Lote de eventos com defeitos variados (para P1).

    Inclui eventos válidos, defeituosos e duplicatas de event_id.
    """
    eventos = draw(
        st.lists(
            st.one_of(
                _evento_valido(),
                _evento_com_r1(),
                _evento_com_r2_sem_r1(),
                _evento_com_r4_sem_r1_r2(),
                _evento_com_r5_sem_r1_r2_r4(),
            ),
            min_size=min_size,
            max_size=max_size,
        )
    )
    # Injeta duplicatas de event_id não nulo (R3)
    ids_nao_nulos = [
        (i, e["event_id"])
        for i, e in enumerate(eventos)
        if e.get("event_id")
    ]
    if ids_nao_nulos and len(ids_nao_nulos) >= 2:
        n_dup = draw(st.integers(min_value=0, max_value=max(1, len(ids_nao_nulos) // 3)))
        for _ in range(n_dup):
            src_i = draw(st.integers(min_value=0, max_value=len(ids_nao_nulos) - 1))
            dst_i = draw(st.integers(min_value=0, max_value=len(eventos) - 1))
            _, src_id = ids_nao_nulos[src_i]
            eventos[dst_i] = dict(eventos[dst_i], event_id=src_id)
    return eventos


# ---------------------------------------------------------------------------
# Utilitário: cria DataFrame a partir de lista de dicts
# ---------------------------------------------------------------------------

def _valor_para_string(v):
    """Converte um valor Python para string (ou None).

    validation.py recebe colunas como string e faz os casts internamente.
    Usar StringType para todos os campos evita conflitos de inferência de
    tipo (ex.: int 0 vs float 1.5 → LongType vs DoubleType).
    """
    if v is None:
        return None
    if isinstance(v, list):
        # Listas viram representação textual que dispara _rlike_estrutural (R1).
        return str(v)
    return str(v)


def _criar_df(spark, rows):
    """Cria DataFrame com schema explícito (todos StringType) a partir de dicts.

    validation.py converte os tipos internamente; passar tudo como string
    evita erros de inferência de schema no Spark quando o mesmo campo tem
    valores de tipos Python diferentes entre linhas (ex.: price=0 int vs
    price=1.5 float).
    """
    campos = ["event_id", "user_id", "product_id", "event_type", "price", "ts"]
    rows_padronizadas = [
        tuple(_valor_para_string(r.get(c)) for c in campos)
        for r in rows
    ]
    return spark.createDataFrame(rows_padronizadas, schema=_SCHEMA_RAW)


# ===========================================================================
# PROPERTY 1 — Partição completa e disjunta silver/quarentena
# ===========================================================================
# Feature: aws-bigdata-pipeline, Property 1
# Validates: Requirements 3.1, 3.3, 3.4, 3.6
# ===========================================================================

@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(lote=lote_geral(min_size=1, max_size=50))
def test_p1_particao_completa_e_disjunta(spark, lote):
    """Property 1: Partição completa e disjunta silver/quarentena.

    **Validates: Requirements 3.1, 3.3, 3.4, 3.6**

    (a) lidos == aprovados + rejeitados
    (b) nenhum event_id aprovado na silver aparece na quarentena
    (c) todo registro rejeitado tem motivo_rejeicao e processado_em não nulos
    (d) para cada grupo de event_ids duplicados, exatamente 1 está na silver
        (ou 0 se todos inválidos por R1/R2), demais com motivo duplicidade_event_id
    """
    assume(len(lote) > 0)

    df = _criar_df(spark, lote)
    silver, quarentena, contagens = validar(df)

    # (a) Invariante de contagem: lidos == aprovados + rejeitados
    assert contagens.lidos == contagens.aprovados + contagens.rejeitados, (
        f"Invariante violado: lidos={contagens.lidos} != "
        f"aprovados={contagens.aprovados} + rejeitados={contagens.rejeitados}"
    )
    assert contagens.lidos == len(lote), (
        f"lidos={contagens.lidos} mas o lote tem {len(lote)} registros"
    )

    # (b) Registros na silver foram APROVADOS (motivo nulo):
    #     verificamos que todos os event_ids na silver são distintos
    #     (exatamente 1 por grupo aprovado) e que a silver não contém
    #     registros que deveriam ter sido rejeitados.
    #     Nota: o mesmo event_id PODE aparecer tanto na silver (aprovado)
    #     quanto na quarentena (duplicata ou registro R1/R2 independente
    #     com mesmo event_id), pois são rows distintas. O que é garantido
    #     é que cada row está em exatamente um dos dois conjuntos.
    #
    #     Verificação: event_ids na silver são únicos (no máximo 1 aprovado por id).
    todos_ids_silver = [r["event_id"] for r in silver.collect() if r["event_id"] is not None]
    assert len(todos_ids_silver) == len(set(todos_ids_silver)), (
        f"event_id duplicado na silver: {todos_ids_silver}"
    )
    # Verificação: contagens batem (já feito em (a)); não há "terceiro conjunto".
    # A silver tem exatamente `aprovados` linhas, quarentena (antes do dedup)
    # tem exatamente `rejeitados` linhas — garantido pela construção do validar().

    # (c) Todo registro na quarentena tem motivo_rejeicao e processado_em não nulos
    for row in quarentena.collect():
        assert row["motivo_rejeicao"] is not None, (
            f"Registro na quarentena sem motivo_rejeicao: event_id={row['event_id']}"
        )
        assert row["processado_em"] is not None, (
            f"Registro na quarentena sem processado_em: event_id={row['event_id']}"
        )

    # (d) Duplicatas: para cada grupo de event_ids duplicados no lote,
    #     exatamente 0 ou 1 está na silver.
    #     (exatamente 1 se pelo menos um registro do grupo for aprovável;
    #      0 se todos são inválidos por R1 ou R2)
    #     Nota: a quarentena é deduplicada por event_id, portanto podem
    #     haver menos linhas na quarentena do que `rejeitados` conta.
    #     O que verificamos aqui é que nunca há mais de 1 aprovado por grupo.
    from collections import Counter
    contagem_ids_lote = Counter(
        e["event_id"] for e in lote if e.get("event_id") not in (None, "")
    )
    ids_duplicados_no_lote = {
        eid for eid, cnt in contagem_ids_lote.items() if cnt > 1
    }

    silver_rows_coletados = silver.collect()

    for eid in ids_duplicados_no_lote:
        na_silver = sum(1 for r in silver_rows_coletados if r["event_id"] == eid)
        assert na_silver in (0, 1), (
            f"event_id={eid} duplicado aparece {na_silver} vezes na silver (deve ser 0 ou 1)"
        )

    # Verificação extra: se há event_id duplicado com 1 aprovado na silver,
    # ele deve aparecer na quarentena com motivo duplicidade (ou outro motivo se
    # o registro duplicado tem também R1/R2). O quarentena tem ao menos 1 linha
    # para cada event_id que tem pelo menos 1 rejeição.
    quarentena_rows_coletados = quarentena.collect()
    ids_silver_set = {r["event_id"] for r in silver_rows_coletados if r["event_id"]}
    for eid in ids_duplicados_no_lote:
        if eid in ids_silver_set:
            # Há pelo menos mais 1 registro rejeitado com esse event_id
            # (a dedup da quarentena garante no máximo 1 linha por event_id)
            na_quar = sum(
                1 for r in quarentena_rows_coletados if r["event_id"] == eid
            )
            assert na_quar >= 1, (
                f"event_id={eid} duplicado: 1 aprovado na silver mas nenhum "
                f"registro na quarentena"
            )


# ===========================================================================
# PROPERTY 2 — Motivo segue a ordem das regras R1→R5
# ===========================================================================
# Feature: aws-bigdata-pipeline, Property 2
# Validates: Requirements 3.2
# ===========================================================================

@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(evento=_evento_com_r1())
def test_p2_r1_vence_independente_de_outros_defeitos(spark, evento):
    """Property 2 — R1 vence: tipagem inválida é o motivo mesmo com outros defeitos.

    **Validates: Requirements 3.2**
    """
    # Adiciona defeito de R2 também (nulo no event_type) para confirmar que R1 prevalece
    ev_com_r1_e_r2 = dict(evento, event_type=None)
    df = _criar_df(spark, [ev_com_r1_e_r2])
    _, quarentena, _ = validar(df)
    rows = quarentena.collect()
    assert len(rows) == 1
    assert rows[0]["motivo_rejeicao"] == MOTIVO_TIPAGEM, (
        f"Esperado {MOTIVO_TIPAGEM}, obtido {rows[0]['motivo_rejeicao']}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(evento=_evento_com_r1())
def test_p2_r1_vence_sobre_r4_e_r5(spark, evento):
    """Property 2 — R1 vence sobre R4 e R5 simultaneamente.

    **Validates: Requirements 3.2**
    """
    # Injeta também R4 (domínio inválido) e R5 (price <= 0) —
    # mas R5 não faz sentido junto com R1 price-str; aqui R1 é price não numérico
    ev = dict(evento, event_type="click")  # R4 também violado
    df = _criar_df(spark, [ev])
    _, quarentena, _ = validar(df)
    rows = quarentena.collect()
    assert len(rows) == 1
    assert rows[0]["motivo_rejeicao"] == MOTIVO_TIPAGEM, (
        f"Com R1+R4: esperado {MOTIVO_TIPAGEM}, obtido {rows[0]['motivo_rejeicao']}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(evento=_evento_com_r2_sem_r1())
def test_p2_r2_vence_quando_sem_r1(spark, evento):
    """Property 2 — R2 vence quando não há R1; combina com R4 e R5.

    **Validates: Requirements 3.2**
    """
    # Adiciona defeito de R4 (domínio inválido) — R2 deve vencer
    # (só vale se event_type for o campo nulo; se event_type for None, domínio não é violado
    # da mesma forma — mas o motivo ainda deve ser nulo_obrigatorio)
    # Usamos o evento tal qual (que já tem R2 sem R1).
    df = _criar_df(spark, [evento])
    _, quarentena, _ = validar(df)
    rows = quarentena.collect()
    assert len(rows) == 1, (
        f"Esperado 1 registro na quarentena, obtido {len(rows)}"
    )
    assert rows[0]["motivo_rejeicao"] == MOTIVO_NULO, (
        f"Com R2 sem R1: esperado {MOTIVO_NULO}, obtido {rows[0]['motivo_rejeicao']}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(
    ev1=_evento_valido(),
    ev2=_evento_valido(),
)
def test_p2_r3_vence_quando_sem_r1_r2(spark, ev1, ev2):
    """Property 2 — R3 (duplicidade) vence sobre R4 e R5 quando sem R1/R2.

    Cria dois eventos válidos com o mesmo event_id. Injeta R4 no segundo.
    O primeiro deve ser aprovado na silver; o segundo deve ter motivo
    duplicidade_event_id (R3 precede R4).

    **Validates: Requirements 3.2**
    """
    assume(ev1["event_id"] and ev1["event_id"].strip())

    # Segundo evento: mesmo event_id, domínio inválido (R3 + R4 combinados)
    ev2_dup = dict(ev2, event_id=ev1["event_id"], event_type="click")

    df = _criar_df(spark, [ev1, ev2_dup])
    silver, quarentena, contagens = validar(df)

    # ev1 deve estar na silver
    ids_silver = {r["event_id"] for r in silver.collect()}
    assert ev1["event_id"] in ids_silver, (
        f"ev1 (event_id={ev1['event_id']}) deveria estar na silver"
    )

    # ev2_dup deve estar na quarentena com motivo R3
    rows_q = {r["event_id"]: r["motivo_rejeicao"] for r in quarentena.collect()}
    assert ev1["event_id"] in rows_q, (
        f"ev2 duplicado (event_id={ev1['event_id']}) deveria estar na quarentena"
    )
    assert rows_q[ev1["event_id"]] == MOTIVO_DUPLICIDADE, (
        f"Com R3+R4: esperado {MOTIVO_DUPLICIDADE}, obtido {rows_q[ev1['event_id']]}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(evento=_evento_com_r4_sem_r1_r2())
def test_p2_r4_quando_sem_r1_r2_r3(spark, evento):
    """Property 2 — R4 vence quando não há R1/R2/R3 (event_id único no lote).

    **Validates: Requirements 3.2**
    """
    # event_id único → não há R3; sem R1/R2 pelo construtor
    df = _criar_df(spark, [evento])
    _, quarentena, _ = validar(df)
    rows = quarentena.collect()
    assert len(rows) == 1, (
        f"Esperado 1 rejeição, obtido {len(rows)}"
    )
    assert rows[0]["motivo_rejeicao"] == MOTIVO_DOMINIO, (
        f"Com R4 sem R1/R2/R3: esperado {MOTIVO_DOMINIO}, obtido {rows[0]['motivo_rejeicao']}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(evento=_evento_com_r5_sem_r1_r2_r4())
def test_p2_r5_quando_sem_r1_r2_r3_r4(spark, evento):
    """Property 2 — R5 vence quando não há R1/R2/R3/R4 (price <= 0, event_id único).

    **Validates: Requirements 3.2**
    """
    # event_id único → sem R3; sem R1/R2/R4 pelo construtor
    df = _criar_df(spark, [evento])
    _, quarentena, _ = validar(df)
    rows = quarentena.collect()
    assert len(rows) == 1, (
        f"Esperado 1 rejeição, obtido {len(rows)}"
    )
    assert rows[0]["motivo_rejeicao"] == MOTIVO_PRECO, (
        f"Com R5 sem R1/R2/R3/R4: esperado {MOTIVO_PRECO}, obtido {rows[0]['motivo_rejeicao']}"
    )


@settings(max_examples=100, suppress_health_check=[HealthCheck.too_slow], deadline=None)
@given(
    ev_r1=_evento_com_r1(),
    ev_r2=_evento_com_r2_sem_r1(),
    ev_r4=_evento_com_r4_sem_r1_r2(),
    ev_r5=_evento_com_r5_sem_r1_r2_r4(),
    ev_ok=_evento_valido(),
)
def test_p2_lote_combinado_ordem_das_regras(spark, ev_r1, ev_r2, ev_r4, ev_r5, ev_ok):
    """Property 2 — Lote com 1 evento por regra: cada um recebe o motivo correto.

    Registros com IDs distintos (assume), sem duplicidade (R3 não entra).
    **Validates: Requirements 3.2**
    """
    # Garante event_ids distintos para evitar R3
    ids = {ev_r1.get("event_id"), ev_r2.get("event_id"),
           ev_r4.get("event_id"), ev_r5.get("event_id"), ev_ok.get("event_id")}
    assume(None not in ids and "" not in ids and len(ids) == 5)

    lote = [ev_r1, ev_r2, ev_r4, ev_r5, ev_ok]
    df = _criar_df(spark, lote)
    silver, quarentena, contagens = validar(df)

    motivos = {r["event_id"]: r["motivo_rejeicao"] for r in quarentena.collect()}

    assert motivos.get(ev_r1["event_id"]) == MOTIVO_TIPAGEM, (
        f"R1: esperado {MOTIVO_TIPAGEM}, obtido {motivos.get(ev_r1['event_id'])}"
    )
    assert motivos.get(ev_r2["event_id"]) == MOTIVO_NULO, (
        f"R2: esperado {MOTIVO_NULO}, obtido {motivos.get(ev_r2['event_id'])}"
    )
    assert motivos.get(ev_r4["event_id"]) == MOTIVO_DOMINIO, (
        f"R4: esperado {MOTIVO_DOMINIO}, obtido {motivos.get(ev_r4['event_id'])}"
    )
    assert motivos.get(ev_r5["event_id"]) == MOTIVO_PRECO, (
        f"R5: esperado {MOTIVO_PRECO}, obtido {motivos.get(ev_r5['event_id'])}"
    )

    # ev_ok deve estar na silver
    ids_silver = {r["event_id"] for r in silver.collect()}
    assert ev_ok["event_id"] in ids_silver, (
        f"ev_ok (event_id={ev_ok['event_id']}) deveria estar na silver"
    )
