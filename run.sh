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
  nosql       carga em NoSQL (DynamoDB/MongoDB)
  rdd         operações RDD (Spark)
  sql         consultas SQL (Spark SQL)
  ml          machine learning (Spark MLlib)
  nlp         processamento de linguagem natural
  dw          data warehouse (camadas raw/silver/gold)
  viz         visualização de dados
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
# Despacho dos estágios (esqueleto — cada estágio será implementado em
# tarefas subsequentes; por ora imprime "não implementado" e retorna 1)
# ---------------------------------------------------------------------------
case "$ESTAGIO" in
    wordcount)
        printf '[wordcount] não implementado\n' >&2
        exit 1
        ;;
    stream)
        printf '[stream] não implementado\n' >&2
        exit 1
        ;;
    nosql)
        printf '[nosql] não implementado\n' >&2
        exit 1
        ;;
    rdd)
        printf '[rdd] não implementado\n' >&2
        exit 1
        ;;
    sql)
        printf '[sql] não implementado\n' >&2
        exit 1
        ;;
    ml)
        printf '[ml] não implementado\n' >&2
        exit 1
        ;;
    nlp)
        printf '[nlp] não implementado\n' >&2
        exit 1
        ;;
    dw)
        printf '[dw] não implementado\n' >&2
        exit 1
        ;;
    viz)
        printf '[viz] não implementado\n' >&2
        exit 1
        ;;
    pipeline)
        printf '[pipeline] não implementado\n' >&2
        exit 1
        ;;
    api)
        printf '[api] não implementado\n' >&2
        exit 1
        ;;
    *)
        err "estágio desconhecido: ${ESTAGIO}"
        ;;
esac
