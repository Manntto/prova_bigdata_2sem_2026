"""Estágio nlp: análise de sentimento por léxico sobre reviews.

Entrada : reviews.jsonl  (1 review por linha: review_id, product_id, rating, text)
Saída   : sentiment.csv  (cabeçalho review_id,tokens,sentiment)

Regras:
  - tokens = len(text.split())
  - sentimento: comparação case-insensitive por token exato
      positivos : excelente adorei recomendo otima rapida satisfeito perfeito
                  funcionou bem gostei muito bastante super qualidade
      negativos : pessimo quebrou nao ruim defeito horrivel decepcionado
                  fraco perda
  - mais positivos → pos | mais negativos → neg | empate (incl. 0×0) → neu
  - ordenar por review_id crescente
  - CSV UTF-8, separador vírgula, cabeçalho, quebra \n, sem índice
"""

import argparse
import csv
import json
import sys

POSITIVOS = frozenset({
    "excelente", "adorei", "recomendo", "otima", "rapida",
    "satisfeito", "perfeito", "funcionou", "bem", "gostei",
    "muito", "bastante", "super", "qualidade",
})

NEGATIVOS = frozenset({
    "pessimo", "quebrou", "nao", "ruim", "defeito",
    "horrivel", "decepcionado", "fraco", "perda",
})


def _sentimento(text: str) -> tuple[int, str]:
    """Retorna (n_tokens, label) para o texto de um review."""
    tokens = text.split()
    lower_tokens = [t.lower() for t in tokens]
    pos = sum(1 for t in lower_tokens if t in POSITIVOS)
    neg = sum(1 for t in lower_tokens if t in NEGATIVOS)
    if pos > neg:
        label = "pos"
    elif neg > pos:
        label = "neg"
    else:
        label = "neu"
    return len(tokens), label


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio nlp. Retorna 0 em sucesso, != 0 em falha."""
    rows = []
    try:
        with open(input_path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                review = json.loads(line)
                n_tokens, label = _sentimento(review["text"])
                rows.append({
                    "review_id": review["review_id"],
                    "tokens": n_tokens,
                    "sentiment": label,
                })
    except FileNotFoundError:
        print(f"[nlp] arquivo não encontrado: {input_path}", file=sys.stderr)
        return 1
    except (json.JSONDecodeError, KeyError) as exc:
        print(f"[nlp] erro ao processar entrada: {exc}", file=sys.stderr)
        return 1

    rows.sort(key=lambda r: r["review_id"])

    try:
        with open(output_path, "w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(["review_id", "tokens", "sentiment"])
            for r in rows:
                writer.writerow([r["review_id"], r["tokens"], r["sentiment"]])
    except OSError as exc:
        print(f"[nlp] erro ao gravar saída: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio nlp — análise de sentimento")
    parser.add_argument("--input", required=True, help="caminho para reviews.jsonl")
    parser.add_argument("--output", required=True, help="caminho para sentiment.csv")
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
