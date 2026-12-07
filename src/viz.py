"""Estágio viz: visualização de dados — dashboard com pct_share.

Entrada : top_categories.csv       (category,revenue,rank)
Saída   : dashboard_dataset.csv    (category,revenue,rank,pct_share)
"""

import argparse
import csv
import sys


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio viz. Retorna 0 em sucesso, != 0 em falha."""
    try:
        rows = []
        with open(input_path, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                rows.append({
                    "category": row["category"],
                    "revenue": float(row["revenue"]),
                    "rank": int(row["rank"]),
                })

        total = sum(r["revenue"] for r in rows)

        # Ordenar por rank crescente
        rows.sort(key=lambda r: r["rank"])

        with open(output_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(["category", "revenue", "rank", "pct_share"])
            for row in rows:
                pct_share = round(row["revenue"] / total * 100, 2) if total else 0.0
                writer.writerow([
                    row["category"],
                    f"{row['revenue']:.2f}",
                    row["rank"],
                    f"{pct_share:.2f}",
                ])

        return 0

    except Exception as exc:
        print(f"[viz] erro: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio viz — dashboard com pct_share")
    parser.add_argument("--input", required=True, help="Caminho do arquivo top_categories.csv")
    parser.add_argument("--output", required=True, help="Caminho do arquivo dashboard_dataset.csv")
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
