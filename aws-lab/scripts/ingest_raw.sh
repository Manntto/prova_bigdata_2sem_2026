#!/usr/bin/env bash
# ingest_raw.sh — Copia os 4 arquivos do Dataset_Escala para s3://<bucket>/raw/
#
# Uso:
#   ./ingest_raw.sh <BUCKET> <DIR_ESCALA>
#
# Argumentos:
#   BUCKET      nome do bucket S3 de destino
#   DIR_ESCALA  diretório local com os 4 arquivos do dataset em escala:
#                 events.jsonl, products.json, reviews.jsonl, features.parquet
#
# Em caso de falha em qualquer arquivo:
#   - imprime o nome do arquivo e a causa
#   - tenta remover os objetos já copiados (rollback best-effort)
#   - encerra com exit 1
#
# Ao final: lista o prefixo raw/ e confirma 4 objetos.
#
# [SOMENTE NO LAB] — validação local via `bash -n ingest_raw.sh` (sintaxe)
set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Argumentos
# ---------------------------------------------------------------------------
if [[ $# -lt 2 ]]; then
    echo "[ingest_raw] ERRO: uso: $0 <BUCKET> <DIR_ESCALA>" >&2
    exit 1
fi

BUCKET="$1"
DIR_ESCALA="$2"

# Arquivos esperados
ARQUIVOS=("events.jsonl" "products.json" "reviews.jsonl" "features.parquet")

# ---------------------------------------------------------------------------
# 1. Verificação de existência local dos 4 arquivos
# ---------------------------------------------------------------------------
echo "[ingest_raw] verificando arquivos em ${DIR_ESCALA} ..." >&2

for ARQUIVO in "${ARQUIVOS[@]}"; do
    CAMINHO_LOCAL="${DIR_ESCALA}/${ARQUIVO}"
    if [[ ! -f "${CAMINHO_LOCAL}" ]]; then
        echo "[ingest_raw] ERRO: arquivo não encontrado: ${CAMINHO_LOCAL}" >&2
        exit 1
    fi
    echo "[ingest_raw]   ${ARQUIVO} $(wc -c < "${CAMINHO_LOCAL}") bytes" >&2
done

# Contagem de eventos (antes de enviar)
EVENTOS_LOCAL=$(wc -l < "${DIR_ESCALA}/events.jsonl")
echo "[ingest_raw] eventos locais (wc -l): ${EVENTOS_LOCAL}" >&2

# ---------------------------------------------------------------------------
# 2. Cópia para s3://<bucket>/raw/ com rollback em falha
# ---------------------------------------------------------------------------
COPIADOS=()

copiar_arquivo() {
    local ARQUIVO="$1"
    local CAMINHO_LOCAL="${DIR_ESCALA}/${ARQUIVO}"
    local DESTINO="s3://${BUCKET}/raw/${ARQUIVO}"

    echo "[ingest_raw] copiando ${ARQUIVO} → ${DESTINO} ..." >&2
    if ! aws s3 cp "${CAMINHO_LOCAL}" "${DESTINO}"; then
        echo "[ingest_raw] ERRO: falha ao copiar ${ARQUIVO} para ${DESTINO}" >&2
        return 1
    fi
    echo "[ingest_raw]   ${ARQUIVO} copiado ✓" >&2
    return 0
}

rollback() {
    echo "[ingest_raw] iniciando rollback: removendo objetos parcialmente copiados ..." >&2
    for OBJ in "${COPIADOS[@]}"; do
        echo "[ingest_raw]   removendo s3://${BUCKET}/raw/${OBJ} ..." >&2
        aws s3 rm "s3://${BUCKET}/raw/${OBJ}" 2>/dev/null || true
    done
    echo "[ingest_raw] rollback concluído." >&2
}

for ARQUIVO in "${ARQUIVOS[@]}"; do
    if copiar_arquivo "${ARQUIVO}"; then
        COPIADOS+=("${ARQUIVO}")
    else
        rollback
        exit 1
    fi
done

# ---------------------------------------------------------------------------
# 3. Verificação final: 4 objetos no prefixo raw/
# ---------------------------------------------------------------------------
echo "[ingest_raw] verificando objetos em s3://${BUCKET}/raw/ ..." >&2

aws s3 ls "s3://${BUCKET}/raw/" --recursive --summarize

TOTAL_OBJETOS=$(aws s3 ls "s3://${BUCKET}/raw/" --recursive \
    | grep -v "^$" | grep -v "^Total" | wc -l)

if [[ "${TOTAL_OBJETOS}" -ne 4 ]]; then
    echo "[ingest_raw] ERRO: esperados 4 objetos em raw/, encontrados ${TOTAL_OBJETOS}" >&2
    exit 1
fi

echo "[ingest_raw] ingestão concluída ✓ — 4 objetos em s3://${BUCKET}/raw/" >&2
echo "[ingest_raw] eventos ingeridos (linhas do events.jsonl local): ${EVENTOS_LOCAL}" >&2
