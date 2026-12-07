"""Estágio rdd: operações RDD (Spark Core).

Calcula a receita total por usuário a partir dos eventos de compra,
usando exclusivamente a API de baixo nível do Spark (RDD) com as
transformações map, filter e reduceByKey explícitas.

Saída: revenue_by_user.csv com cabeçalho user_id,revenue, ordenado por
user_id crescente (numérico), somente usuários com ao menos uma compra,
revenue com 2 casas decimais.
"""

import argparse
import csv
import json
import sys

from pyspark import SparkContext, SparkConf


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio rdd. Retorna 0 em sucesso, != 0 em falha."""
    conf = SparkConf().setAppName("rdd_revenue_by_user").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        lines_rdd = sc.textFile(input_path)

        events_rdd = lines_rdd.map(json.loads)

        purchases_rdd = events_rdd.filter(lambda e: e["event_type"] == "purchase")

        pairs_rdd = purchases_rdd.map(lambda e: (e["user_id"], float(e["price"])))

        revenue_rdd = pairs_rdd.reduceByKey(lambda a, b: a + b)

        results = revenue_rdd.collect()

        results.sort(key=lambda x: x[0])

        with open(output_path, "w", newline="\n", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(["user_id", "revenue"])
            for user_id, total in results:
                writer.writerow([user_id, f"{total:.2f}"])

        return 0
    finally:
        sc.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Estágio rdd: receita por usuário via Spark RDD"
    )
    parser.add_argument("--input", required=True, help="Caminho para events.jsonl")
    parser.add_argument(
        "--output", required=True, help="Caminho do arquivo revenue_by_user.csv"
    )
    args = parser.parse_args()

    rc = main(args.input, args.output)
    sys.exit(rc)
