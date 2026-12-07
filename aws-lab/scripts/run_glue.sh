#!/usr/bin/env bash
# run_glue.sh — Dispara o job Glue e aguarda conclusão com polling.
#
# Uso:
#   ./run_glue.sh <JOB_NAME> [<BUCKET>]
#
# Argumentos:
#   JOB_NAME  nome do job Glue (ex.: mercado-etl)
#   BUCKET    nome do bucket (opcional — usado para verificar prefixos gold)
#
# Comportamento:
#   - Inicia o job e captura o JobRunId
#   - Poll a cada 30s com timeout de 60 iterações (30 min)
#   - SUCCEEDED: imprime resumo e verifica os 2 prefixos gold
#   - FAILED/STOPPED/TIMEOUT/ERROR: imprime state + erro + instrução de
#     captura antes do destroy; exit 1
#
# [SOMENTE NO LAB] — validação local via `bash -n run_glue.sh` (sintaxe)
set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Argumentos
# ---------------------------------------------------------------------------
if [[ $# -lt 1 ]]; then
    echo "[run_glue] ERRO: uso: $0 <JOB_NAME> [<BUCKET>]" >&2
    exit 1
fi

JOB_NAME="$1"
BUCKET="${2:-}"

POLL_INTERVAL=30        # segundos entre polls
MAX_ITERACOES=60        # 60 × 30s = 30 min

ESTADOS_TERMINAIS=("SUCCEEDED" "FAILED" "STOPPED" "TIMEOUT" "ERROR")

# ---------------------------------------------------------------------------
# 1. Disparar o job
# ---------------------------------------------------------------------------
echo "[run_glue] iniciando job '${JOB_NAME}' ..." >&2

RUN_ID=$(aws glue start-job-run \
    --job-name "${JOB_NAME}" \
    --query JobRunId \
    --output text)

if [[ -z "${RUN_ID}" ]]; then
    echo "[run_glue] ERRO: start-job-run não retornou um JobRunId." >&2
    exit 1
fi

echo "[run_glue] JobRunId: ${RUN_ID}" >&2

# ---------------------------------------------------------------------------
# 2. Polling
# ---------------------------------------------------------------------------
ITERACAO=0

while true; do
    ITERACAO=$(( ITERACAO + 1 ))

    if [[ ${ITERACAO} -gt ${MAX_ITERACOES} ]]; then
        echo "[run_glue] TIMEOUT: job não concluiu após $((MAX_ITERACOES * POLL_INTERVAL))s." >&2
        exit 1
    fi

    sleep "${POLL_INTERVAL}"

    JOB_RUN_JSON=$(aws glue get-job-run \
        --job-name "${JOB_NAME}" \
        --run-id "${RUN_ID}" \
        --output json)

    STATE=$(echo "${JOB_RUN_JSON}" | python3 -c \
        "import json,sys; d=json.load(sys.stdin); print(d['JobRun']['JobRunState'])" 2>/dev/null \
        || echo "DESCONHECIDO")

    echo "[run_glue] [iter ${ITERACAO}/${MAX_ITERACOES}] state=${STATE}" >&2

    # Verificar se atingiu estado terminal
    TERMINAL=0
    for EST in "${ESTADOS_TERMINAIS[@]}"; do
        if [[ "${STATE}" == "${EST}" ]]; then
            TERMINAL=1
            break
        fi
    done

    if [[ ${TERMINAL} -eq 1 ]]; then
        break
    fi
done

# ---------------------------------------------------------------------------
# 3. Tratar o estado terminal
# ---------------------------------------------------------------------------
if [[ "${STATE}" == "SUCCEEDED" ]]; then
    echo "[run_glue] SUCCEEDED ✓" >&2

    # Verificar os 2 prefixos gold antes de liberar para o crawler
    if [[ -n "${BUCKET}" ]]; then
        echo "[run_glue] verificando prefixos gold ..." >&2

        MISSING=0
        for TABELA in "receita_por_categoria" "metricas_por_event_type"; do
            PREFIXO="s3://${BUCKET}/gold/${TABELA}/"
            COUNT=$(aws s3 ls "${PREFIXO}" 2>/dev/null | wc -l)
            if [[ ${COUNT} -eq 0 ]]; then
                echo "[run_glue] AVISO: prefixo ${PREFIXO} está vazio ou ausente." >&2
                MISSING=1
            else
                echo "[run_glue]   ${PREFIXO} ✓ (${COUNT} objeto(s))" >&2
            fi
        done

        if [[ ${MISSING} -eq 1 ]]; then
            echo "[run_glue] ERRO: Camada gold incompleta — crawler não deve ser iniciado." >&2
            exit 1
        fi

        echo "[run_glue] ambos os prefixos gold presentes ✓" >&2
    fi

    exit 0

else
    # Estado de falha
    echo "[run_glue] FALHOU — estado final: ${STATE}" >&2
    echo "" >&2
    echo "[run_glue] --- detalhes do erro ---" >&2

    # Tentar capturar a mensagem de erro do próprio run
    ERROR_MSG=$(echo "${JOB_RUN_JSON}" | python3 -c \
        "import json,sys; d=json.load(sys.stdin); print(d['JobRun'].get('ErrorMessage','(sem mensagem)'))" \
        2>/dev/null || echo "(não disponível)")

    echo "[run_glue] ErrorMessage: ${ERROR_MSG}" >&2
    echo "" >&2

    # Tentar recuperar log do CloudWatch (URI, se disponível)
    LOG_URI=$(echo "${JOB_RUN_JSON}" | python3 -c \
        "import json,sys; d=json.load(sys.stdin); print(d['JobRun'].get('LogGroupName',''))" \
        2>/dev/null || true)

    if [[ -n "${LOG_URI}" ]]; then
        echo "[run_glue] LogGroupName: ${LOG_URI}" >&2
        echo "[run_glue] Consulte os logs no CloudWatch para detalhes completos." >&2
    fi

    echo "" >&2
    echo "[run_glue] FALHOU — capture o erro acima para evidencia/erro-glue-run.png antes do destroy" >&2
    exit 1
fi
