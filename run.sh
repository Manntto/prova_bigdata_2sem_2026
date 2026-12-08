#!/usr/bin/env bash
# run.sh — Interface_Execucao da prova Big Data (Parte A + B)
# Uso:
#   ./run.sh <estagio> --input <caminho> --output <caminho>
#   ./run.sh api [--port <porta>] [--input <caminho>]
#   ./run.sh --help
set -euo pipefail

# ---------------------------------------------------------------------------
# Resolução do diretório raiz do repositório (funciona a partir de qualquer
# diretório de invocação) e trap de erro com exit != 0.
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export REPO_ROOT="$SCRIPT_DIR"

ESTAGIO=""
INPUT=""
OUTPUT=""
PORT="8000"

err() {
    # Mensagem de erro no formato "[estagio] causa" no stderr; exit != 0.
    printf '[%s] %s\n' "${ESTAGIO:-run.sh}" "$*" >&2
    exit 1
}

trap 'rc=$?; if [ $rc -ne 0 ]; then printf "[%s] falha com exit code %d\n" "${ESTAGIO:-run.sh}" "$rc" >&2; fi' EXIT

usage() {
    cat <<EOF
run.sh — executor dos estágios do pipeline Big Data (MercadoFacil)

Uso:
  ./run.sh <estagio> --input <caminho> --output <caminho>
  ./run.sh api --input <caminho> [--port <porta>]

Estágios válidos (11):
  wordcount   contador de palavras (MapReduce)
  stream      processamento em streaming
  nosql       catálogo em modelo de documento (NoSQL)
  rdd         operações RDD (Spark)
  sql         consultas SQL (Spark SQL)
  ml          machine learning (scikit-learn)
  nlp         processamento de linguagem natural
  dw          top 5 categorias por receita (DW)
  viz         dataset do dashboard (pct_share)
  pipeline    pipeline completo local (raw -> silver -> gold)
  api         API REST (sem --output; aceita --port, default 8000)

Opções:
  --input   <caminho>   diretório/arquivo de entrada (obrigatório)
  --output  <caminho>   diretório de saída (obrigatório, exceto api)
  --port    <porta>     porta da API (default 8000; só estágio api)
  --help                mostra esta ajuda
EOF
}

# ---------------------------------------------------------------------------
# Parsing de argumentos
# ---------------------------------------------------------------------------
if [ "${1:-}" = "--help" ] || [ "${1:-}" = "-h" ]; then
    usage
    exit 0
fi

if [ $# -lt 1 ]; then
    err "uso: ./run.sh <estagio> --input <caminho> --output <caminho> (veja --help)"
fi

ESTAGIO="$1"
shift

while [ $# -gt 0 ]; do
    case "$1" in
        --input)
            [ $# -ge 2 ] || err "argumento --input requer valor"
            INPUT="$2"
            shift 2
            ;;
        --output)
            [ $# -ge 2 ] || err "argumento --output requer valor"
            OUTPUT="$2"
            shift 2
            ;;
        --port)
            [ $# -ge 2 ] || err "argumento --port requer valor"
            PORT="$2"
            shift 2
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        *)
            err "argumento desconhecido: $1 (veja --help)"
            ;;
    esac
done

# ---------------------------------------------------------------------------
# Validações
# ---------------------------------------------------------------------------
STAGES="wordcount stream nosql rdd sql ml nlp dw viz pipeline api"

if ! printf '%s\n' $STAGES | grep -qx "$ESTAGIO"; then
    err "estágio desconhecido: ${ESTAGIO} (válidos: $STAGES)"
fi

if [ -z "$INPUT" ]; then
    err "argumento --input obrigatório"
fi

if [ ! -e "$INPUT" ]; then
    err "entrada inexistente: ${INPUT}"
fi

if [ "$ESTAGIO" != "api" ] && [ -z "$OUTPUT" ]; then
    err "argumento --output obrigatório para o estágio ${ESTAGIO}"
fi

# ---------------------------------------------------------------------------
# Despacho dos estágios: cada estágio é um script em src/ que recebe
# --input/--output (api recebe --input/--port) e retorna 0 em sucesso.
# ---------------------------------------------------------------------------
case "$ESTAGIO" in
    wordcount)
        python3 "${REPO_ROOT}/src/wordcount.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    stream)
        python3 "${REPO_ROOT}/src/stream.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    nosql)
        python3 "$REPO_ROOT/src/nosql.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    rdd)
        python3 "${REPO_ROOT}/src/rdd.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    sql)
        python3 "${REPO_ROOT}/src/sql.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    ml)
        python3 "${REPO_ROOT}/src/ml.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    nlp)
        python3 "${REPO_ROOT}/src/nlp.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    dw)
        python3 "${REPO_ROOT}/src/dw.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    viz)
        python3 "${REPO_ROOT}/src/viz.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    pipeline)
        python3 "${REPO_ROOT}/src/pipeline.py" --input "$INPUT" --output "$OUTPUT"
        ;;
    api)
        python3 "${REPO_ROOT}/src/api.py" --input "$INPUT" --port "$PORT"
        ;;
    *)
        err "estágio desconhecido: ${ESTAGIO}"
        ;;
esac
