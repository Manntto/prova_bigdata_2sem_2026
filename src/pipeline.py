"""Estágio pipeline: pipeline completo local.

Entrada : diretório com events.jsonl, events.parquet, products.json,
          products.parquet, reviews.jsonl, features.parquet
Saída   : pipeline_summary.json com as chaves:
          event_counts, products_por_categoria, usuarios_com_receita,
          categorias_ranqueadas, top_category, ml_accuracy, sentiment_counts
"""

import argparse
import csv
import json
import os
import sys
import tempfile


def main(input_dir: str, output_path: str) -> int:
    """Executa o pipeline completo. Retorna 0 em sucesso, != 0 em falha."""
    # Importar módulos locais — suporta execução via "python3 src/pipeline.py"
    # (sys.path inclui o diretório src) e via "python3 -m src.pipeline"
    # (pacote src disponível no PYTHONPATH).
    try:
        from src import stream, nosql, rdd, sql, dw, viz, ml, nlp
    except ModuleNotFoundError:
        import stream, nosql, rdd, sql, dw, viz, ml, nlp  # type: ignore[no-redef]

    with tempfile.TemporaryDirectory() as tmp:
        # ------------------------------------------------------------------
        # 1. stream: event_counts
        # ------------------------------------------------------------------
        stream_out = os.path.join(tmp, "event_counts.csv")
        rc = stream.main(os.path.join(input_dir, "events.jsonl"), stream_out)
        if rc != 0:
            print("[pipeline] falha no estágio stream", file=sys.stderr)
            return 1

        event_counts = {}
        with open(stream_out, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                event_counts[row["event_type"]] = int(row["count"])

        # ------------------------------------------------------------------
        # 2. nosql: products_por_categoria
        # ------------------------------------------------------------------
        nosql_out = os.path.join(tmp, "catalog_query.json")
        rc = nosql.main(os.path.join(input_dir, "products.json"), nosql_out)
        if rc != 0:
            print("[pipeline] falha no estágio nosql", file=sys.stderr)
            return 1

        with open(nosql_out, encoding="utf-8") as fh:
            products_por_categoria = json.load(fh)

        # ------------------------------------------------------------------
        # 3. rdd: usuarios_com_receita
        # ------------------------------------------------------------------
        rdd_out = os.path.join(tmp, "revenue_by_user.csv")
        rc = rdd.main(os.path.join(input_dir, "events.jsonl"), rdd_out)
        if rc != 0:
            print("[pipeline] falha no estágio rdd", file=sys.stderr)
            return 1

        with open(rdd_out, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            usuarios_com_receita = sum(1 for _ in reader)

        # ------------------------------------------------------------------
        # 4. sql: revenue_by_category (necessário para dw)
        # ------------------------------------------------------------------
        sql_out = os.path.join(tmp, "revenue_by_category.csv")
        rc = sql.main(input_dir, sql_out)
        if rc != 0:
            print("[pipeline] falha no estágio sql", file=sys.stderr)
            return 1

        # ------------------------------------------------------------------
        # 5. dw: top_categories (depende de sql)
        # ------------------------------------------------------------------
        dw_out = os.path.join(tmp, "top_categories.csv")
        rc = dw.main(sql_out, dw_out)
        if rc != 0:
            print("[pipeline] falha no estágio dw", file=sys.stderr)
            return 1

        categorias_ranqueadas = []
        with open(dw_out, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            rows = sorted(reader, key=lambda r: int(r["rank"]))
            categorias_ranqueadas = [r["category"] for r in rows]

        top_category = categorias_ranqueadas[0] if categorias_ranqueadas else ""

        # ------------------------------------------------------------------
        # 6. viz: dashboard_dataset (depende de dw) — executa mas não é
        #    necessário para o summary; mantido para garantir a cadeia
        # ------------------------------------------------------------------
        viz_out = os.path.join(tmp, "dashboard_dataset.csv")
        rc = viz.main(dw_out, viz_out)
        if rc != 0:
            print("[pipeline] falha no estágio viz", file=sys.stderr)
            return 1

        # ------------------------------------------------------------------
        # 7. ml: ml_accuracy
        # ------------------------------------------------------------------
        ml_out = os.path.join(tmp, "ml_metrics.json")
        rc = ml.main(os.path.join(input_dir, "features.parquet"), ml_out)
        if rc != 0:
            print("[pipeline] falha no estágio ml", file=sys.stderr)
            return 1

        with open(ml_out, encoding="utf-8") as fh:
            ml_metrics = json.load(fh)
        ml_accuracy = float(ml_metrics["accuracy"])

        # ------------------------------------------------------------------
        # 8. nlp: sentiment_counts
        # ------------------------------------------------------------------
        nlp_out = os.path.join(tmp, "sentiment.csv")
        rc = nlp.main(os.path.join(input_dir, "reviews.jsonl"), nlp_out)
        if rc != 0:
            print("[pipeline] falha no estágio nlp", file=sys.stderr)
            return 1

        sentiment_counts = {"neg": 0, "neu": 0, "pos": 0}
        with open(nlp_out, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                label = row["sentiment"]
                if label in sentiment_counts:
                    sentiment_counts[label] += 1

        # ------------------------------------------------------------------
        # Montar o summary final
        # ------------------------------------------------------------------
        summary = {
            "event_counts": event_counts,
            "products_por_categoria": products_por_categoria,
            "usuarios_com_receita": usuarios_com_receita,
            "categorias_ranqueadas": categorias_ranqueadas,
            "top_category": top_category,
            "ml_accuracy": ml_accuracy,
            "sentiment_counts": sentiment_counts,
        }

        with open(output_path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(summary, sort_keys=True, ensure_ascii=False))

    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Pipeline completo Big Data MercadoFacil"
    )
    parser.add_argument(
        "--input", required=True,
        help="Diretório com events.jsonl, products.json, reviews.jsonl, features.parquet, etc."
    )
    parser.add_argument(
        "--output", required=True,
        help="Caminho do arquivo pipeline_summary.json"
    )
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
