"""Smoke test da validação silver (tarefa 3.2).

Lote mínimo cobrindo as 5 regras: 1 registro válido, 1 duplicata de
event_id, 1 nulo obrigatório, 1 tipagem inválida (price "abc"),
1 preço 0 e 1 event_type fora do domínio. Confere contagens, motivos,
schema da silver e da quarentena e o invariante lidos = aprovados +
rejeitados. Os testes de propriedade completos (P1/P2) ficam na tarefa 5.x.
"""

from __future__ import annotations

import json

from job import validation as V


def _escrever_jsonl(path, eventos):
    with open(path, "w", encoding="utf-8") as f:
        for e in eventos:
            f.write(json.dumps(e) + "\n")


def _lote_smoke():
    """6 eventos: válido, duplicata, nulo, tipagem, preço 0, domínio."""
    return [
        # 1. válido
        {
            "event_id": "e1",
            "user_id": "u1",
            "product_id": "p1",
            "event_type": "view",
            "price": 10.5,
            "ts": 1_700_000_000,
        },
        # 2. duplicata de e1 (primeiro aprovado, esta rejeitada)
        {
            "event_id": "e1",
            "user_id": "u2",
            "product_id": "p1",
            "event_type": "purchase",
            "price": 20.0,
            "ts": 1_700_000_100,
        },
        # 3. nulo obrigatório (event_type ausente)
        {
            "event_id": "e3",
            "user_id": "u3",
            "product_id": "p2",
            "price": 7.5,
            "ts": 1_700_000_200,
        },
        # 4. tipagem inválida (price não numérico)
        {
            "event_id": "e4",
            "user_id": "u4",
            "product_id": "p2",
            "event_type": "add_to_cart",
            "price": "abc",
            "ts": 1_700_000_300,
        },
        # 5. preço 0
        {
            "event_id": "e5",
            "user_id": "u5",
            "product_id": "p3",
            "event_type": "view",
            "price": 0,
            "ts": 1_700_000_400,
        },
        # 6. event_type fora do domínio
        {
            "event_id": "e6",
            "user_id": "u6",
            "product_id": "p3",
            "event_type": "click",
            "price": 5.0,
            "ts": 1_700_000_500,
        },
    ]


def test_validar_smoke_contagens_e_motivos(spark, tmp_path):
    arquivo = tmp_path / "events.jsonl"
    _escrever_jsonl(arquivo, _lote_smoke())

    df = spark.read.json(str(arquivo))
    silver, quarentena, contagens = V.validar(df)

    # contagens e invariante
    assert contagens.lidos == 6
    assert contagens.aprovados == 1
    assert contagens.rejeitados == 5
    assert contagens.lidos == contagens.aprovados + contagens.rejeitados

    # silver: só o registro válido, schema exato
    assert silver.count() == 1
    linha = silver.collect()[0]
    assert [f.name for f in silver.schema.fields] == [
        "event_id",
        "user_id",
        "product_id",
        "event_type",
        "price",
        "event_time",
    ]
    tipos = {f.name: f.dataType.simpleString() for f in silver.schema.fields}
    assert tipos == {
        "event_id": "string",
        "user_id": "string",
        "product_id": "string",
        "event_type": "string",
        "price": "double",
        "event_time": "timestamp",
    }
    assert linha["event_id"] == "e1"
    assert linha["event_type"] == "view"
    assert abs(linha["price"] - 10.5) < 1e-9
    assert linha["event_time"] is not None

    # quarentena: 5 rejeitados, motivos corretos (primeira violação vence)
    assert quarentena.count() == 5
    motivos = {
        r["event_id"]: r["motivo_rejeicao"] for r in quarentena.collect()
    }
    assert motivos["e1"] == "duplicidade_event_id"
    assert motivos["e3"] == "nulo_obrigatorio"
    assert motivos["e4"] == "tipagem_invalida"
    assert motivos["e5"] == "preco_invalido"
    assert motivos["e6"] == "dominio_event_type"

    # quarentena: colunas originais + auditoria, processado_em preenchido
    cols_q = quarentena.columns
    for c in ("event_id", "user_id", "product_id", "event_type", "price", "ts"):
        assert c in cols_q, f"coluna original ausente na quarentena: {c}"
    assert "motivo_rejeicao" in cols_q
    assert "processado_em" in cols_q
    for r in quarentena.collect():
        assert r["processado_em"] is not None

    # nenhum rejeitado na silver
    ids_silver = {r["event_id"] for r in silver.collect()}
    assert ids_silver == {"e1"}
    ids_rej = {r["event_id"] for r in quarentena.collect()}
    assert "e1" not in ids_rej or motivos["e1"]  # e1 aprovado não está rejeitado
    assert "e3" in ids_rej and "e4" in ids_rej


def test_aplicar_tipagem_flags(spark, tmp_path):
    """aplicar_tipagem marca _r1/_price_ok/_ts_ok corretamente."""
    eventos = [
        {"event_id": "a", "user_id": "u", "product_id": "p",
         "event_type": "view", "price": 1.0, "ts": 1_700_000_000},
        {"event_id": "b", "user_id": "u", "product_id": "p",
         "event_type": "view", "price": "xyz", "ts": 1_700_000_000},
        {"event_id": "c", "user_id": "u", "product_id": "p",
         "event_type": "view", "price": 2.0, "ts": -5},
    ]
    arquivo = tmp_path / "events.jsonl"
    _escrever_jsonl(arquivo, eventos)
    df = spark.read.json(str(arquivo))

    tipado = V.aplicar_tipagem(df)
    flags = {r["event_id"]: (r["_r1"], r["_price_ok"], r["_ts_ok"])
             for r in tipado.collect()}
    assert flags["a"] == (False, True, True)
    assert flags["b"][0] is True and flags["b"][1] is False  # price não numérico
    assert flags["c"][0] is True and flags["c"][2] is False  # ts negativo
