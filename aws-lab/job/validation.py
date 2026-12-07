"""Funções puras de validação da camada silver (REGRAS_SILVER.md).

Módulo 100% `pyspark.sql` (sem I/O, sem AWS, sem Glue) — funciona igual
no Glue e localmente. Implementa:

- `aplicar_tipagem(df)`: casts para o schema silver com flags de erro de
  tipagem (R1) por campo, preservando as colunas originais "como lidas";
- `validar(df)`: aplica as regras R1→R2→R3→R4→R5 (primeira violação
  vence) e devolve `(df_silver, df_quarentena, contagens)`.

Ordem das regras (REGRAS_SILVER.md §2/§3):
  R1 tipagem_invalida      — campo não conversível ao tipo alvo
                             (price/`ts` não numéricos, estruturas
                             onde se espera escalar, `ts` não inteiro
                             positivo);
  R2 nulo_obrigatorio      — event_id/event_type/event_time/price nulos,
                             ausentes ou string vazia/whitespace;
  R3 duplicidade_event_id  — event_id repetido no lote; o primeiro
                             candidato elegível (ordem de leitura) é
                             aprovado, os demais rejeitados;
  R4 dominio_event_type    — event_type fora de
                             {view, add_to_cart, purchase};
  R5 preco_invalido        — price <= 0 (numérico inválido; o caso não
                             numérico já cai em R1 pela ordem).

A quarentena carrega as colunas originais + `motivo_rejeicao` +
`processado_em`, deduplicada por `event_id` (primeira rejeitada por
ordem de leitura). As contagens (lidos/aprovados/rejeitados) contam
linhas rejeitadas ANTES do dedup da quarentena, garantindo o
invariante `lidos == aprovados + rejeitados` (REGRAS_SILVER.md §5).
"""

from __future__ import annotations

from collections import namedtuple
from typing import Optional

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.column import Column

# ---------------------------------------------------------------------------
# Constantes do schema (REGRAS_SILVER.md §1)
# ---------------------------------------------------------------------------

CAMPOS_STRING = ("event_id", "user_id", "product_id", "event_type")
CAMPOS_OBRIGATORIOS = ("event_id", "event_type", "event_time", "price")
DOMINIO_EVENT_TYPE = ("view", "add_to_cart", "purchase")

COLUNAS_SILVER = (
    "event_id",
    "user_id",
    "product_id",
    "event_type",
    "price",
    "event_time",
)

# Colunas internas (prefixo `_`): nunca saem do módulo.
_ORDEM = "_ordem"
_PRICE_STR = "_price_str"
_PRICE_NUM = "_price_num"
_PRICE_OK = "_price_ok"
_TS_STR = "_ts_str"
_TS_NUM = "_ts_num"
_TS_OK = "_ts_ok"
_EVENT_TIME = "_event_time"
_R1 = "_r1"
_R2 = "_r2"
_R3 = "_r3"
_R4 = "_r4"
_R5 = "_r5"
_MOTIVO = "motivo_rejeicao"
_PROCESSADO_EM = "processado_em"

MOTIVO_TIPAGEM = "tipagem_invalida"
MOTIVO_NULO = "nulo_obrigatorio"
MOTIVO_DUPLICIDADE = "duplicidade_event_id"
MOTIVO_DOMINIO = "dominio_event_type"
MOTIVO_PRECO = "preco_invalido"

Contagens = namedtuple("Contagens", ["lidos", "aprovados", "rejeitados"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _rlike_estrutural(col: Column) -> Column:
    """True quando a representação em string começa com `[` ou `{`.

    Detecta valores estruturais (array/objeto JSON) onde a silver espera
    escalar (R1). `cast("string")` de um array/struct no Spark produz
    `"[...]"` / `"{...}"`.
    """
    return col.rlike(r"^\s*[\[{]")


def _nulo_ou_vazio(nome_coluna: str) -> Column:
    """Campo obrigatório nulo, ausente ou string vazia/whitespace (R2)."""
    c = F.trim(F.col(nome_coluna).cast("string"))
    return c.isNull() | (c == "")


def _garante_colunas(df: DataFrame, colunas: tuple) -> DataFrame:
    """Adiciona como null as colunas de entrada ausentes no DataFrame."""
    faltando = [c for c in colunas if c not in df.columns]
    for c in faltando:
        df = df.withColumn(c, F.lit(None))
    return df


# ---------------------------------------------------------------------------
# Tipagem (R1)
# ---------------------------------------------------------------------------


def aplicar_tipagem(df: DataFrame) -> DataFrame:
    """Aplica os casts do schema silver e sinaliza erros de tipagem (R1).

    Recebe o DataFrame **como lido do raw** (colunas `event_id`, `user_id`,
    `product_id`, `event_type`, `price`, `ts` — tipos inferidos quaisquer)
    e devolve um DataFrame com:

    - as colunas originais preservadas sem alteração (para a quarentena);
    - `_ordem`: índice de leitura (`monotonically_increasing_id`),
      base da janela de duplicidade (R3);
    - `_price_str`/`_price_num`/`_price_ok`: price em string, valor
      double (try cast) e flag de tipagem;
    - `_ts_str`/`_ts_num`/`_ts_ok`: idem para `ts` (epoch segundos,
      deve ser inteiro positivo);
    - `_event_time`: timestamp derivado (`cast(ts_num as long as
      timestamp)`, epoch segundos em UTC);
    - `_r1`: flag de tipagem inválida em qualquer campo.

    A coluna `_ordem` é (re)criada apenas se ainda não existir, o que
    permite chamar `validar()` sobre um DataFrame já tipado.
    """
    df = _garante_colunas(df, CAMPOS_STRING + ("price", "ts"))

    if _ORDEM not in df.columns:
        df = df.withColumn(_ORDEM, F.monotonically_increasing_id())

    # --- strings: apenas detecção de estruturas (nulo/vazio é R2) ---------
    estruturais = [
        _rlike_estrutural(F.col(c).cast("string")) for c in CAMPOS_STRING
    ]

    # --- price: string intermediária + try cast a double (flag _price_ok) -
    price_str = F.col("price").cast("string")
    price_num = price_str.cast("double")
    price_estrutural = _rlike_estrutural(price_str)
    # tipagem inválida: price presente e não vazio, mas não conversível a
    # double (estrutura ou texto não numérico). price nulo/vazio fica R2.
    price_tipagem = (
        price_str.isNotNull()
        & (F.trim(price_str) != "")
        & (price_estrutural | price_num.isNull())
    )

    # --- ts: inteiro positivo (base de event_time) -------------------------
    ts_str = F.col("ts").cast("string")
    ts_num = ts_str.cast("double")
    ts_estrutural = _rlike_estrutural(ts_str)
    # ts nulo/vazio deixa event_time nulo → R2; ts presente e não vazio,
    # mas não inteiro positivo, é R1.
    ts_tipagem = (
        ts_str.isNotNull()
        & (F.trim(ts_str) != "")
        & (
            ts_estrutural
            | ts_num.isNull()
            | (ts_num <= 0)
            | (ts_num != F.floor(ts_num))  # não inteiro
        )
    )

    df = (
        df.withColumn(_PRICE_STR, price_str)
        .withColumn(_PRICE_NUM, price_num)
        .withColumn(_TS_STR, ts_str)
        .withColumn(_TS_NUM, ts_num)
        .withColumn(
            _EVENT_TIME,
            F.when(ts_tipagem, F.lit(None))
            .otherwise(ts_num.cast("long").cast("timestamp")),
        )
        .withColumn(
            _PRICE_OK, (~price_tipagem).cast("boolean")
        )
        .withColumn(
            _TS_OK, (~ts_tipagem).cast("boolean")
        )
    )

    r1 = price_tipagem | ts_tipagem
    for e in estruturais:
        r1 = r1 | e
    return df.withColumn(_R1, r1.cast("boolean"))


# ---------------------------------------------------------------------------
# Validação completa (R1..R5)
# ---------------------------------------------------------------------------


def validar(df: DataFrame, agora: Optional[Column] = None) -> tuple:
    """Função pura: raw (como lido) → (silver, quarentena, contagens).

    Parâmetros
    ----------
    df : DataFrame com as colunas de origem (`event_id`, `user_id`,
        `product_id`, `event_type`, `price`, `ts`), tipos quaisquer.
    agora : coluna/expressão de timestamp para `processado_em`
        (default `F.current_timestamp()`); injetável para testes de
        idempotência.

    Retorna
    -------
    (df_silver, df_quarentena, contagens)
    - df_silver: exatamente as 6 colunas da silver, na ordem e nos tipos
      do REGRAS_SILVER.md §1, sem colunas auxiliares;
    - df_quarentena: colunas originais (como lidas) + `motivo_rejeicao`
      + `processado_em`, deduplicada por `event_id` (primeira rejeitada
      na ordem de leitura);
    - contagens: namedtuple Contagens(lidos, aprovados, rejeitados) com
      o invariante `lidos == aprovados + rejeitados` (rejeitados conta
      as linhas rejeitadas; o dedup da quarentena pode reduzir o número
      de linhas gravadas em relação a `rejeitados` quando um mesmo
      event_id é rejeitado mais de uma vez no lote).
    """
    colunas_originais = [c for c in df.columns if not c.startswith("_")]
    df = aplicar_tipagem(df)

    if agora is None:
        agora = F.current_timestamp()

    # ---- R1: tipagem -----------------------------------------------------
    r1 = F.col(_R1)

    # ---- R2: nulos obrigatórios -------------------------------------------
    r2 = (
        _nulo_ou_vazio("event_id")
        | _nulo_ou_vazio("event_type")
        | F.col(_EVENT_TIME).isNull()
        | F.col(_PRICE_STR).isNull()
        | (F.trim(F.col(_PRICE_STR)) == "")
    )

    elegivel = ~(r1 | r2)  # segue no lote para R3/R4/R5

    df = df.withColumn("_elegivel", elegivel.cast("boolean"))

    # ---- R3/R4/R5: regras de linha + duplicidade ----------------------------
    # R4/R5 como regras de LINHA (sem depender de R3): alimentam a noção de
    # "aprovável" (registro que passaria todas as regras individuais).
    r4_row = F.col("_elegivel") & ~F.col("event_type").cast("string").isin(
        list(DOMINIO_EVENT_TYPE)
    )
    r5_row = F.col("_elegivel") & (F.col(_PRICE_NUM) <= 0)

    # Aprovável: elegível, no domínio e com preço > 0.
    aprovavel = F.col("_elegivel") & ~r4_row & ~r5_row
    df = df.withColumn("_aprovavel", aprovavel.cast("boolean"))

    # R3 — duplicidade de event_id no lote. O "primeiro aprovado" é o
    # primeiro APROVÁVEL do grupo na ordem de leitura (row_number/ordem);
    # os demais registros elegíveis do grupo são rejeitados por
    # duplicidade (R3 precede R4/R5 na ordem, logo o motivo da
    # duplicata com outro defeito de linha é duplicidade_event_id).
    # A regra só existe quando o grupo tem ao menos um aprovável.
    w_grupo = Window.partitionBy("event_id").orderBy(_ORDEM)
    w_grupo_todo = Window.partitionBy("event_id")
    aprovavel_antes = F.coalesce(
        F.sum(F.col("_aprovavel").cast("int")).over(
            w_grupo.rowsBetween(Window.unboundedPreceding, -1)
        ),
        F.lit(0),
    )
    aprovavel_no_grupo = F.sum(F.col("_aprovavel").cast("int")).over(
        w_grupo_todo
    )
    primeiro_aprovavel = F.col("_aprovavel") & (aprovavel_antes == 0)
    r3 = (
        F.col("_elegivel")
        & ~primeiro_aprovavel
        & (aprovavel_no_grupo >= 1)
    )

    # Nas cadeias de motivo, R4/R5 disparam apenas para registros sem
    # duplicidade (event_id único no lote ou grupo sem aprovável).
    r4 = r4_row & ~r3
    r5 = r5_row & ~r3 & ~r4

    # ---- motivo_rejeicao: primeira violação vence ---------------------------
    motivo = (
        F.when(r1, F.lit(MOTIVO_TIPAGEM))
        .when(r2, F.lit(MOTIVO_NULO))
        .when(r3, F.lit(MOTIVO_DUPLICIDADE))
        .when(r4, F.lit(MOTIVO_DOMINIO))
        .when(r5, F.lit(MOTIVO_PRECO))
    )

    df = (
        df.withColumn(_MOTIVO, motivo)
        .withColumn(_PROCESSADO_EM, F.when(F.col(_MOTIVO).isNotNull(), agora))
    )

    # ---- silver ------------------------------------------------------------
    df_silver = (
        df.where(F.col(_MOTIVO).isNull())
        .select(
            F.col("event_id").cast("string").alias("event_id"),
            F.col("user_id").cast("string").alias("user_id"),
            F.col("product_id").cast("string").alias("product_id"),
            F.col("event_type").cast("string").alias("event_type"),
            F.col(_PRICE_NUM).cast("double").alias("price"),
            F.col(_EVENT_TIME).cast("timestamp").alias("event_time"),
        )
    )
    # ordem exata das colunas (select acima já garante; reordena por clareza)
    df_silver = df_silver.select(list(COLUNAS_SILVER))

    # ---- quarentena (colunas originais + auditoria, dedup por event_id) ----
    df_rejeitados = df.where(F.col(_MOTIVO).isNotNull())

    # Chave de dedup null-safe: event_id nulo não colapsa com outros nulos.
    _qkey = F.when(
        F.trim(F.col("event_id").cast("string")).isNull()
        | (F.trim(F.col("event_id").cast("string")) == ""),
        F.concat(F.lit("__null_"), F.col(_ORDEM).cast("string")),
    ).otherwise(F.col("event_id").cast("string"))

    w_q = Window.partitionBy(F.col("_qkey")).orderBy(_ORDEM)
    df_quarentena = (
        df_rejeitados.withColumn("_qkey", _qkey)
        .withColumn("_rn_q", F.row_number().over(w_q))
        .where(F.col("_rn_q") == 1)
        .select(*colunas_originais, _MOTIVO, _PROCESSADO_EM)
    )

    # ---- contagens ----------------------------------------------------------
    lidos = df.count()
    aprovados = df_silver.count()
    rejeitados = df_rejeitados.count()
    contagens = Contagens(lidos=lidos, aprovados=aprovados, rejeitados=rejeitados)

    if contagens.lidos != contagens.aprovados + contagens.rejeitados:
        raise AssertionError(
            f"Invariante violado: lidos={contagens.lidos} != "
            f"aprovados={contagens.aprovados} + rejeitados={contagens.rejeitados}"
        )

    return df_silver, df_quarentena, contagens
