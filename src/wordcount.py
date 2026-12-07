"""Estágio wordcount: contador de palavras no paradigma MapReduce.

Fases explícitas:
  MAP     — para cada linha, str.split() emite pares (word, 1)
  SHUFFLE — agrupamento dos pares por chave (word)
  REDUCE  — soma dos valores por chave
"""

import csv
import sys
from collections import defaultdict


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio wordcount.

    Parâmetros
    ----------
    input_path  : caminho para titles.txt (1 título por linha)
    output_path : caminho do arquivo CSV de saída (wordcount.csv)

    Retorna 0 em sucesso, 1 em falha.
    """
    # --- Leitura -----------------------------------------------------------
    try:
        with open(input_path, encoding="utf-8") as fh:
            lines = fh.readlines()
    except FileNotFoundError:
        print(f"[wordcount] arquivo não encontrado: {input_path}", file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"[wordcount] erro ao ler {input_path}: {exc}", file=sys.stderr)
        return 1

    # --- Fase MAP ----------------------------------------------------------
    # Cada linha produz uma lista de pares (word, 1).
    mapped = []
    for line in lines:
        for word in line.split():          # split() separa por qualquer espaço em branco
            mapped.append((word, 1))

    # --- Fase SHUFFLE / GROUP ----------------------------------------------
    # Agrupa os pares por chave (word) sem alterar maiúsculas/minúsculas.
    shuffled: dict[str, list[int]] = defaultdict(list)
    for word, count in mapped:
        shuffled[word].append(count)

    # --- Fase REDUCE -------------------------------------------------------
    # Soma os valores de cada grupo.
    reduced = {word: sum(counts) for word, counts in shuffled.items()}

    # --- Ordenação ---------------------------------------------------------
    # Primário: count decrescente; secundário: word crescente (empate).
    sorted_pairs = sorted(reduced.items(), key=lambda x: (-x[1], x[0]))

    # --- Gravação do CSV ---------------------------------------------------
    # csv.writer exige newline="" no open(); para garantir \n (não \r\n)
    # escrevemos manualmente com linesep explícito.
    try:
        with open(output_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(["word", "count"])
            writer.writerows(sorted_pairs)
    except OSError as exc:
        print(f"[wordcount] erro ao gravar {output_path}: {exc}", file=sys.stderr)
        return 1

    return 0


# ---------------------------------------------------------------------------
# Entrypoint CLI: python3 src/wordcount.py --input <f> --output <f>
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="wordcount MapReduce")
    parser.add_argument("--input", required=True, help="caminho para titles.txt")
    parser.add_argument("--output", required=True, help="caminho para wordcount.csv")
    args = parser.parse_args()

    sys.exit(main(args.input, args.output))
