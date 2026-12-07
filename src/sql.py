"""Estágio sql: receita por categoria via Spark SQL.

Entrada : diretório com events.parquet e products.parquet
Saída   : revenue_by_category.csv  (category,revenue)
"""

import argparse
import os
import sys


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio sql. Retorna 0 em sucesso, != 0 em falha."""
    try:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[*]")
            .appName("sql-stage")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

        events = spark.read.parquet(os.path.join(input_path, "events.parquet"))
        products = spark.read.parquet(os.path.join(input_path, "products.parquet"))

        events.createOrReplaceTempView("events")
        products.createOrReplaceTempView("products")

        result = spark.sql(
            """
            SELECT p.category,
                   ROUND(SUM(e.price), 2) AS revenue
            FROM events e
            JOIN products p ON e.product_id = p.product_id
            WHERE e.event_type = 'purchase'
            GROUP BY p.category
            ORDER BY p.category ASC
            """
        )

        # Collect to pandas and write as a single CSV file
        pdf = result.toPandas()
        pdf["revenue"] = pdf["revenue"].map(lambda x: f"{x:.2f}")
        pdf.to_csv(output_path, index=False, lineterminator="\n")

        spark.stop()
        return 0

    except Exception as exc:
        print(f"[sql] erro: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio sql — receita por categoria")
    parser.add_argument("--input", required=True, help="Diretório com events.parquet e products.parquet")
    parser.add_argument("--output", required=True, help="Caminho do arquivo revenue_by_category.csv")
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
