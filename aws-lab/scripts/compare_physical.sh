#!/usr/bin/env bash
# compare_physical.sh — Compara organizações físicas da MESMA tabela de eventos
# (a silver, 5M linhas, em s3://<BUCKET>/silver/) no Athena.
#
# Uso:
#   ./compare_physical.sh <BUCKET> [<DATABASE>] [<OUTPUT_S3>]
#
# Argumentos:
#   BUCKET     bucket do pipeline (a silver precisa existir em silver/)
#   DATABASE   database do Glue Catalog (default: bigdata_db)
#   OUTPUT_S3  resultados do Athena (default: s3://<BUCKET>/athena-results/)
#
# O que faz:
#   1. Cria a tabela externa cmp_silver sobre s3://<BUCKET>/silver/ (Parquet
#      gravado pelo job, sem partição).
#   2. Cria por CTAS, a partir dela, três tabelas com os mesmos dados:
#        A) cmp_eventos_parquet   Parquet sem partição
#        B) cmp_eventos_part      Parquet particionado por event_type
#        C) cmp_eventos_json      JSON em linhas
#      gravadas em s3://<BUCKET>/experiencias/<tabela>/ (o script esvazia
#      esses prefixos antes, porque o CTAS exige destino vazio).
#   3. Executa SELECT SUM(price) ... WHERE event_type = 'purchase' em cada uma
#      e imprime DataScannedInBytes e tempo (get-query-execution).
#
# Os valores impressos são o resultado do experimento (nuvem.md §3.2); este
# script NUNCA foi executado: depende de uma sessão do Learner Lab.
#
# [SOMENTE NO LAB] — validação local via `bash -n compare_physical.sh` (sintaxe)
set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "[compare] ERRO: uso: $0 <BUCKET> [<DATABASE>] [<OUTPUT_S3>]" >&2
    exit 1
fi

BUCKET="$1"
DATABASE="${2:-bigdata_db}"
OUTPUT_S3="${3:-s3://${BUCKET}/athena-results/}"
POLL_ATHENA=5            # segundos entre polls
MAX_ITERACOES=360        # 360 x 5s = 30 min (CTAS sobre 5M linhas)

# Executa SQL no Athena, espera terminar e imprime o QueryExecutionId (stdout).
athena_run() {
    local SQL="$1"
    local LABEL="$2"
    echo "[compare] ${LABEL} ..." >&2
    local QID
    QID=$(aws athena start-query-execution \
        --query-string "${SQL}" \
        --query-execution-context "Database=${DATABASE}" \
        --result-configuration "OutputLocation=${OUTPUT_S3}" \
        --query QueryExecutionId --output text)
    local ITER=0 STATE
    while true; do
        ITER=$(( ITER + 1 ))
        if [[ ${ITER} -gt ${MAX_ITERACOES} ]]; then
            echo "[compare] ERRO: ${LABEL} não concluiu em tempo (QID ${QID})." >&2
            return 1
        fi
        sleep "${POLL_ATHENA}"
        STATE=$(aws athena get-query-execution --query-execution-id "${QID}" \
            --query "QueryExecution.Status.State" --output text)
        case "${STATE}" in
            SUCCEEDED) break ;;
            FAILED|CANCELLED)
                local REASON
                REASON=$(aws athena get-query-execution --query-execution-id "${QID}" \
                    --query "QueryExecution.Status.StateChangeReason" --output text)
                echo "[compare] ERRO: ${LABEL} ${STATE}: ${REASON}" >&2
                return 1 ;;
        esac
    done
    echo "${QID}"
}

# Imprime DataScannedInBytes e tempos de uma execução.
estatisticas() {
    local QID="$1" ROTULO="$2"
    local SCANNED ENGINE_MS TOTAL_MS
    SCANNED=$(aws athena get-query-execution --query-execution-id "${QID}" \
        --query "QueryExecution.Statistics.DataScannedInBytes" --output text)
    ENGINE_MS=$(aws athena get-query-execution --query-execution-id "${QID}" \
        --query "QueryExecution.Statistics.EngineExecutionTimeInMillis" --output text)
    TOTAL_MS=$(aws athena get-query-execution --query-execution-id "${QID}" \
        --query "QueryExecution.Statistics.TotalExecutionTimeInMillis" --output text)
    printf '%-28s DataScannedInBytes=%-14s EngineExecutionTimeInMillis=%-8s TotalExecutionTimeInMillis=%s\n' \
        "${ROTULO}" "${SCANNED}" "${ENGINE_MS}" "${TOTAL_MS}"
}

# ---------------------------------------------------------------------------
# 1. Limpeza (destinos do CTAS precisam estar vazios) e tabela externa
# ---------------------------------------------------------------------------
for T in cmp_eventos_parquet cmp_eventos_part cmp_eventos_json; do
    athena_run "DROP TABLE IF EXISTS ${T}" "drop ${T}" > /dev/null
    aws s3 rm "s3://${BUCKET}/experiencias/${T}/" --recursive > /dev/null
done
athena_run "DROP TABLE IF EXISTS cmp_silver" "drop cmp_silver" > /dev/null

athena_run "CREATE EXTERNAL TABLE cmp_silver (
  event_id string, user_id string, product_id string,
  event_type string, price double, event_time timestamp)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/silver/'" "ddl cmp_silver" > /dev/null

# A quarentena fica em silver/quarentena/ (outro schema): excluída pelo $path.
FONTE="FROM cmp_silver WHERE \"\$path\" NOT LIKE '%/quarentena/%'"

# ---------------------------------------------------------------------------
# 2. CTAS: mesma tabela, três organizações físicas
# ---------------------------------------------------------------------------
athena_run "CREATE TABLE cmp_eventos_parquet
WITH (format = 'PARQUET', write_compression = 'SNAPPY',
      external_location = 's3://${BUCKET}/experiencias/cmp_eventos_parquet/')
AS SELECT event_id, user_id, product_id, event_type, price, event_time ${FONTE}" \
    "ctas A (parquet sem partição)" > /dev/null

# A coluna de partição precisa ser a última do SELECT.
athena_run "CREATE TABLE cmp_eventos_part
WITH (format = 'PARQUET', write_compression = 'SNAPPY',
      partitioned_by = ARRAY['event_type'],
      external_location = 's3://${BUCKET}/experiencias/cmp_eventos_part/')
AS SELECT event_id, user_id, product_id, price, event_time, event_type ${FONTE}" \
    "ctas B (parquet particionado por event_type)" > /dev/null

athena_run "CREATE TABLE cmp_eventos_json
WITH (format = 'JSON',
      external_location = 's3://${BUCKET}/experiencias/cmp_eventos_json/')
AS SELECT event_id, user_id, product_id, event_type, price, event_time ${FONTE}" \
    "ctas C (json em linhas)" > /dev/null

# ---------------------------------------------------------------------------
# 3. Tamanho em disco de cada organização
# ---------------------------------------------------------------------------
echo "" >&2
echo "[compare] tamanho em S3 (Total Size, em bytes):" >&2
for T in cmp_eventos_parquet cmp_eventos_part cmp_eventos_json; do
    echo "[compare]   ${T}" >&2
    aws s3 ls "s3://${BUCKET}/experiencias/${T}/" --recursive --summarize \
        | grep "Total Size" >&2
done

# ---------------------------------------------------------------------------
# 4. Consulta de teste nas três tabelas
# ---------------------------------------------------------------------------
echo "" >&2
echo "[compare] consulta: SELECT SUM(price) FROM <tabela> WHERE event_type = 'purchase'" >&2
for T in cmp_eventos_parquet cmp_eventos_part cmp_eventos_json; do
    QID=$(athena_run "SELECT SUM(price) AS receita FROM ${T} WHERE event_type = 'purchase'" "query ${T}")
    estatisticas "${QID}" "${T}"
done
