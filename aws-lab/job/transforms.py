"""Transformações silver → gold (funções puras, sem I/O S3).

- `receita_por_categoria(silver, products)`: join por product_id,
  GROUP BY category, soma de price dos `purchase`, round 2.
- `metricas_por_event_type(silver)`: GROUP BY event_type com
  total_eventos, receita e preco_medio.
- `consolidar_csv(df, caminho_csv)`: grava CSV único (header
  `category,revenue`, 2 casas) para uso no modo local — a escrita em
  S3/Parquet é responsabilidade do job.py.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType


def _normalizar_product_id(df: DataFrame) -> DataFrame:
    """Garante product_id como string para o join com products."""
    return df.withColumn("product_id", F.col("product_id").cast("string"))


def receita_por_categoria(silver: DataFrame, products: DataFrame) -> DataFrame:
    """Tabela gold `receita_por_categoria`.

    - filtra `event_type = 'purchase'`;
    - join com products por `product_id` (string) para obter `category`;
    - GROUP BY category, revenue = ROUND(SUM(price), 2) (double);
    - exatamente 1 linha por categoria com >= 1 purchase;
    - schema final exato: (category: string, revenue: double);
    - ordenado por category asc.
    """
    silver_str = _normalizar_product_id(silver)
    products_str = products.withColumn(
        "product_id", F.col("product_id").cast("string")
    )

    purchases = silver_str.filter(F.col("event_type") == "purchase")

    joined = purchases.join(
        products_str.select("product_id", "category"),
        on="product_id",
        how="inner",
    )

    result = (
        joined.groupBy("category")
        .agg(F.round(F.sum("price"), 2).cast(DoubleType()).alias("revenue"))
        .select(
            F.col("category").cast(StringType()).alias("category"),
            F.col("revenue").cast(DoubleType()).alias("revenue"),
        )
        .orderBy(F.col("category").asc())
    )
    return result


def metricas_por_event_type(silver: DataFrame) -> DataFrame:
    """Tabela gold `metricas_por_event_type`.

    - GROUP BY event_type;
    - total_eventos (long), receita (double, 2 casas — soma de price dos
      purchase daquele tipo; view/add_to_cart têm receita 0.0),
      preco_medio (double, 2 casas — média de price por tipo);
    - ordenado por event_type asc;
    - schema: (event_type: string, total_eventos: long, receita: double,
      preco_medio: double).
    """
    resultado = silver.groupBy("event_type").agg(
        F.count(F.lit(1)).cast(LongType()).alias("total_eventos"),
        F.round(
            F.sum(
                F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(
                    F.lit(0.0)
                )
            ),
            2,
        )
        .cast(DoubleType())
        .alias("receita"),
        F.round(F.avg("price"), 2).cast(DoubleType()).alias("preco_medio"),
    )

    return resultado.select(
        F.col("event_type").cast(StringType()).alias("event_type"),
        F.col("total_eventos").cast(LongType()).alias("total_eventos"),
        F.col("receita").cast(DoubleType()).alias("receita"),
        F.col("preco_medio").cast(DoubleType()).alias("preco_medio"),
    ).orderBy(F.col("event_type").asc())


def consolidar_csv(df: DataFrame, caminho_csv: str) -> str:
    """Grava a tabela `receita_por_categoria` como CSV único.

    - arquivo único (não `part-*`): coalesce(1) + rename;
    - header `category,revenue`, UTF-8, `\n`;
    - revenue formatada com 2 casas decimais (`f"{x:.2f}"`);
    - linhas ordenadas por category asc.

    Uso apenas no modo local (disco); sem I/O S3.
    """
    rows = df.select("category", "revenue").orderBy(F.col("category").asc()).collect()

    linhas = ["category,revenue"]
    for r in rows:
        linhas.append(f"{r['category']},{float(r['revenue']):.2f}")

    conteudo = "\n".join(linhas) + "\n"

    with open(caminho_csv, "w", encoding="utf-8", newline="\n") as f:
        f.write(conteudo)
    return caminho_csv
