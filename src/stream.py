"""Estágio stream: Spark Structured Streaming (contagem de eventos por tipo).

Lê events.jsonl como fluxo (readStream sobre um diretório de arquivos
pequenos, um arquivo por micro-lote), agrega a contagem por event_type e
grava event_counts.csv.

Saída: event_counts.csv com cabeçalho event_type,count, ordenado por event_type.
"""

import argparse
import csv
import os
import shutil
import sys
import tempfile

# Número-alvo de micro-lotes (arquivos) e piso de linhas por arquivo.
# O tamanho do pedaço é escolhido pela entrada, para limitar o número de
# arquivos: com 10 linhas fixas a escala (5.000.000 linhas) geraria 500.000
# arquivos/micro-lotes e estourava o heap da JVM.
TARGET_MICROBATCHES = 20
MIN_LINES_PER_FILE = 10


def compute_lines_per_file(total_lines: int) -> int:
    """Calcula linhas por arquivo: max(MIN_LINES_PER_FILE, ceil(total/N))."""
    if total_lines <= 0:
        return MIN_LINES_PER_FILE
    alvo = -(-total_lines // TARGET_MICROBATCHES)  # divisão com teto
    return max(MIN_LINES_PER_FILE, alvo)


def _count_lines(input_path: str) -> int:
    """Conta linhas não vazias em uma passada, sem carregar o arquivo todo."""
    total = 0
    with open(input_path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                total += 1
    return total


def _split_into_chunks(input_path: str, target_dir: str, lines_per_file: int) -> int:
    """Fatia a entrada em arquivos de lines_per_file linhas, em streaming.

    Escreve linha a linha no arquivo corrente; só um arquivo fica aberto.
    """
    n_files = 0
    in_chunk = 0
    out = None
    try:
        with open(input_path, encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                if out is None:
                    path = os.path.join(target_dir, f"part-{n_files:06d}.json")
                    out = open(path, "w", encoding="utf-8", newline="\n")
                    n_files += 1
                    in_chunk = 0
                out.write(line if line.endswith("\n") else line + "\n")
                in_chunk += 1
                if in_chunk >= lines_per_file:
                    out.close()
                    out = None
    finally:
        if out is not None:
            out.close()
    return n_files


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio stream. Retorna 0 em sucesso, != 0 em falha."""
    if not os.path.isfile(input_path):
        print(f"[stream] arquivo não encontrado: {input_path}", file=sys.stderr)
        return 1

    tmp_dir = tempfile.mkdtemp(prefix="stream_")
    src_dir = os.path.join(tmp_dir, "in")
    os.makedirs(src_dir)
    spark = None
    query = None
    try:
        try:
            total = _count_lines(input_path)
            n_files = _split_into_chunks(
                input_path, src_dir, compute_lines_per_file(total)
            )
        except (OSError, UnicodeDecodeError) as exc:
            print(f"[stream] erro ao ler entrada: {exc}", file=sys.stderr)
            return 1
        if n_files == 0:
            print("[stream] entrada vazia", file=sys.stderr)
            return 1

        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[*]")
            .appName("stream")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

        schema = spark.read.json(src_dir).schema
        if "event_type" not in schema.fieldNames():
            print("[stream] campo event_type ausente na entrada", file=sys.stderr)
            return 1

        stream_df = (
            spark.readStream.format("json")
            .schema(schema)
            .option("maxFilesPerTrigger", 1)
            .load(src_dir)
        )
        counts_df = stream_df.groupBy("event_type").count()

        query_name = "event_counts"
        query = (
            counts_df.writeStream.outputMode("complete")
            .format("memory")
            .queryName(query_name)
            .start()
        )
        query.processAllAvailable()
        rows = spark.sql(f"SELECT event_type, count FROM {query_name}").collect()
        query.stop()
        query = None

        result = sorted(
            ((r["event_type"], int(r["count"])) for r in rows if r["event_type"] is not None),
            key=lambda t: t[0],
        )

        with open(output_path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(["event_type", "count"])
            for et, c in result:
                writer.writerow([et, c])
        return 0
    except OSError as exc:
        print(f"[stream] erro de E/S: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # falhas do Spark/streaming
        print(f"[stream] erro ao processar entrada: {exc}", file=sys.stderr)
        return 1
    finally:
        if query is not None:
            try:
                query.stop()
            except Exception:
                pass
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio stream — contagem de eventos por tipo")
    parser.add_argument("--input", required=True, help="Caminho para events.jsonl")
    parser.add_argument("--output", required=True, help="Caminho do arquivo event_counts.csv")
    args = parser.parse_args()
    sys.exit(main(args.input, args.output))
