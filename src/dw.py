"""Estágio dw: data warehouse — top categorias por receita.

Entrada : revenue_by_category.csv  (category,revenue)
Saída   : top_categories.csv       (category,revenue,rank)
"""

import argparse
import csv
import sys


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio dw. Retorna 0 em sucesso, != 0 em falha."""
    try:
        rows = []
        with open(input_path, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                rows.append({"category": row["category"], "revenue": float(row["revenue"])})

        # Ordenar por revenue desc, category asc em empate
        rows.sort(key=lambda r: (-r["revenue"], r["category"]))

        # Top 5 (ou todas se houver menos)
        top = rows[:5]

        # Atribuir rank sequencial (row_number)
        for i, row in enumerate(top, start=1):
            row["rank"] = i

        with open(output_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(["category", "revenue", "rank"])
            for row in top:
                writer.writerow([row["category"], f"{row['revenue']:.2f}", row["rank"]])

        return 0

    except Exception as exc:
        print(f"[dw] erro: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio dw — top categorias por receita")
    parser.add_argument("--input", required=True, help="Caminho do arquivo revenue_by_category.csv")
    parser.add_argument("--output", required=True, help="Caminho do arquivo top_categories.csv")
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
