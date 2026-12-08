#!/usr/bin/env bash
# crawl_and_query.sh — Executa o Glue Crawler e consultas Athena nas tabelas gold.
#
# Uso:
#   ./crawl_and_query.sh <CRAWLER_NAME> <BUCKET> [<DATABASE>] [<OUTPUT_S3>]
#
# Argumentos:
#   CRAWLER_NAME  nome do crawler Glue (ex.: mercado-crawler)
#   BUCKET        nome do bucket (usado para output padrão do Athena)
#   DATABASE      database do Glue Catalog (default: bigdata_db)
#   OUTPUT_S3     prefixo S3 para resultados do Athena
#                 (default: s3://<BUCKET>/athena-results/)
#
# Consultas executadas:
#   Q1: SELECT category, CAST(revenue AS DECIMAL(18,2)) AS revenue FROM receita_por_categoria ORDER BY category ASC
#   Q3: SELECT SUM(revenue) AS receita_total FROM receita_por_categoria
#
# Imprime DataScannedInBytes de cada query (apenas Q1 e Q3 na gold; a comparação de organizações físicas está em compare_physical.sh e nuvem.md §3).
#
# [SOMENTE NO LAB] — validação local via `bash -n crawl_and_query.sh` (sintaxe)
set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Argumentos
# ---------------------------------------------------------------------------
if [[ $# -lt 2 ]]; then
    echo "[crawl] ERRO: uso: $0 <CRAWLER_NAME> <BUCKET> [<DATABASE>] [<OUTPUT_S3>]" >&2
    exit 1
fi

CRAWLER_NAME="$1"
BUCKET="$2"
DATABASE="${3:-bigdata_db}"
OUTPUT_S3="${4:-s3://${BUCKET}/athena-results/}"

POLL_INTERVAL=15        # segundos entre polls do crawler
MAX_ITERACOES_CRAWL=40  # 40 × 15s = 10 min

POLL_ATHENA=5           # segundos entre polls de query Athena
MAX_ITERACOES_ATHENA=60 # 60 × 5s = 5 min

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

athena_query_wait() {
    # $1 = SQL, $2 = rótulo (para logs)
    local SQL="$1"
    local LABEL="$2"

    echo "[crawl] executando query Athena: ${LABEL}" >&2
    echo "[crawl]   SQL: ${SQL}" >&2

    local QID
    QID=$(aws athena start-query-execution \
        --query-string "${SQL}" \
        --query-execution-context "Database=${DATABASE}" \
        --result-configuration "OutputLocation=${OUTPUT_S3}" \
        --query QueryExecutionId \
        --output text)

    echo "[crawl]   QueryExecutionId: ${QID}" >&2

    local ITER=0
    while true; do
        ITER=$(( ITER + 1 ))
        if [[ ${ITER} -gt ${MAX_ITERACOES_ATHENA} ]]; then
            echo "[crawl] ERRO: query ${LABEL} não concluiu em tempo." >&2
            return 1
        fi

        sleep "${POLL_ATHENA}"

        local EXEC_JSON
        EXEC_JSON=$(aws athena get-query-execution --query-execution-id "${QID}" --output json)

        local STATE
        STATE=$(echo "${EXEC_JSON}" | python3 -c \
            "import json,sys; d=json.load(sys.stdin); print(d['QueryExecution']['Status']['State'])" \
            2>/dev/null || echo "UNKNOWN")

        if [[ "${STATE}" == "SUCCEEDED" ]]; then
            break
        elif [[ "${STATE}" == "FAILED" || "${STATE}" == "CANCELLED" ]]; then
            local REASON
            REASON=$(echo "${EXEC_JSON}" | python3 -c \
                "import json,sys; d=json.load(sys.stdin); print(d['QueryExecution']['Status'].get('StateChangeReason',''))" \
                2>/dev/null || echo "")
            echo "[crawl] ERRO: query ${LABEL} falhou (${STATE}): ${REASON}" >&2
            return 1
        fi

        echo "[crawl]   ${LABEL} state=${STATE} [${ITER}/${MAX_ITERACOES_ATHENA}]" >&2
    done

    # Imprimir DataScannedInBytes
    local SCANNED
    SCANNED=$(echo "${EXEC_JSON}" | python3 -c \
        "import json,sys; d=json.load(sys.stdin); print(d['QueryExecution']['Statistics'].get('DataScannedInBytes',0))" \
        2>/dev/null || echo "N/A")

    echo "[crawl]   ${LABEL} SUCCEEDED ✓ — DataScannedInBytes: ${SCANNED}" >&2

    # Buscar e imprimir resultados
    echo "[crawl]   resultados de ${LABEL}:" >&2
    aws athena get-query-results \
        --query-execution-id "${QID}" \
        --output table 2>/dev/null \
        || aws athena get-query-results --query-execution-id "${QID}" --output json

    # Retornar QID para uso externo
    echo "${QID}"
}

# ---------------------------------------------------------------------------
# 1. Iniciar o crawler e aguardar READY
# ---------------------------------------------------------------------------
echo "[crawl] iniciando crawler '${CRAWLER_NAME}' ..." >&2

aws glue start-crawler --name "${CRAWLER_NAME}"
echo "[crawl] crawler iniciado ..." >&2

ITER_CRAWL=0
while true; do
    ITER_CRAWL=$(( ITER_CRAWL + 1 ))
    if [[ ${ITER_CRAWL} -gt ${MAX_ITERACOES_CRAWL} ]]; then
        echo "[crawl] ERRO: crawler não concluiu em $((MAX_ITERACOES_CRAWL * POLL_INTERVAL))s." >&2
        exit 1
    fi

    sleep "${POLL_INTERVAL}"

    CRAWL_STATE=$(aws glue get-crawler \
        --name "${CRAWLER_NAME}" \
        --query "Crawler.State" \
        --output text 2>/dev/null || echo "UNKNOWN")

    echo "[crawl] crawler state=${CRAWL_STATE} [${ITER_CRAWL}/${MAX_ITERACOES_CRAWL}]" >&2

    if [[ "${CRAWL_STATE}" == "READY" ]]; then
        echo "[crawl] crawler concluído (READY) ✓" >&2
        break
    elif [[ "${CRAWL_STATE}" == "FAILED" ]]; then
        echo "[crawl] ERRO: crawler FAILED." >&2
        exit 1
    fi
done

# ---------------------------------------------------------------------------
# 2. Verificar que as tabelas foram registradas no Catalog
# ---------------------------------------------------------------------------
echo "[crawl] verificando tabelas no database '${DATABASE}' ..." >&2

for TABELA in "receita_por_categoria" "metricas_por_event_type"; do
    COUNT=$(aws glue get-tables \
        --database-name "${DATABASE}" \
        --query "TableList[?Name=='${TABELA}'] | length(@)" \
        --output text 2>/dev/null || echo "0")

    if [[ "${COUNT}" -eq 0 ]]; then
        echo "[crawl] ERRO: tabela '${TABELA}' não encontrada no Catalog (confira os dois s3_target do crawler)." >&2
        exit 1
    else
        echo "[crawl]   tabela '${TABELA}' registrada ✓" >&2
    fi
done

# ---------------------------------------------------------------------------
# 3. Consultas Athena
# ---------------------------------------------------------------------------

# Q1: receita por categoria — resultado principal (evidência 5)
Q1_SQL="SELECT category, CAST(revenue AS DECIMAL(18,2)) AS revenue FROM receita_por_categoria ORDER BY category ASC"
QID1=$(athena_query_wait "${Q1_SQL}" "Q1_receita_por_categoria")

# Q3: verificação de consistência (soma total)
Q3_SQL="SELECT SUM(revenue) AS receita_total FROM receita_por_categoria"
QID3=$(athena_query_wait "${Q3_SQL}" "Q3_receita_total")

echo "" >&2
echo "[crawl] resumo de DataScannedInBytes disponível acima (Q1 e Q3 na gold)." >&2
echo "[crawl] consultas concluídas ✓ — IDs: Q1=${QID1}  Q3=${QID3}" >&2
