#!/usr/bin/env bash
# run_local.sh — Executa o job PySpark localmente sobre amostra ou fatia.
#
# Uso:
#   ./run_local.sh [<DIR_ENTRADA>] [<DIR_SAIDA>]
#
# Argumentos:
#   DIR_ENTRADA  diretório com events.jsonl e products.json
#                (default: data/amostra, relativo à raiz do repositório)
#   DIR_SAIDA    diretório base para silver/, gold/ etc.
#                (default: /tmp/job_local_out)
#
# Comportamento:
#   - localiza job.py via BASH_SOURCE → raiz do repositório
#   - valida existência do DIR_ENTRADA antes de executar
#   - propaga o exit code do job
#   - ao final imprime estrutura de saída (find + ls)
set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Localizar raiz do repositório
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# scripts/ está em aws-lab/scripts/, repo root é dois níveis acima
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

JOB_PY="${REPO_ROOT}/aws-lab/job/job.py"

if [[ ! -f "${JOB_PY}" ]]; then
    echo "[run_local] ERRO: job.py não encontrado em ${JOB_PY}" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 1. Argumentos com defaults relativos à raiz do repositório
# ---------------------------------------------------------------------------
DIR_ENTRADA="${1:-${REPO_ROOT}/data/amostra}"
DIR_SAIDA="${2:-/tmp/job_local_out}"

# ---------------------------------------------------------------------------
# 2. Validação da entrada
# ---------------------------------------------------------------------------
if [[ ! -d "${DIR_ENTRADA}" ]]; then
    echo "[run_local] ERRO: diretório de entrada não encontrado: ${DIR_ENTRADA}" >&2
    exit 1
fi

for ARQUIVO_OBRIGATORIO in "events.jsonl" "products.json"; do
    if [[ ! -f "${DIR_ENTRADA}/${ARQUIVO_OBRIGATORIO}" ]]; then
        echo "[run_local] ERRO: arquivo obrigatório ausente: ${DIR_ENTRADA}/${ARQUIVO_OBRIGATORIO}" >&2
        exit 1
    fi
done

echo "[run_local] entrada: ${DIR_ENTRADA}" >&2
echo "[run_local] saída:   ${DIR_SAIDA}" >&2
echo "" >&2

# ---------------------------------------------------------------------------
# 3. Executar o job
# ---------------------------------------------------------------------------
python3 "${JOB_PY}" --input "${DIR_ENTRADA}" --output "${DIR_SAIDA}"
JOB_STATUS=$?

if [[ ${JOB_STATUS} -ne 0 ]]; then
    echo "" >&2
    echo "[run_local] ERRO: job.py encerrou com código ${JOB_STATUS}" >&2
    exit ${JOB_STATUS}
fi

# ---------------------------------------------------------------------------
# 4. Imprimir estrutura de saída
# ---------------------------------------------------------------------------
echo "" >&2
echo "[run_local] --- estrutura de saída ---" >&2

echo "[run_local] arquivos Parquet gerados:" >&2
find "${DIR_SAIDA}" -name "*.parquet" | head -20 || true

echo "" >&2
echo "[run_local] conteúdo de gold/:" >&2
ls -lh "${DIR_SAIDA}/gold/" 2>/dev/null || echo "  (diretório gold/ não encontrado)" >&2

if [[ -f "${DIR_SAIDA}/receita_por_categoria.csv" ]]; then
    echo "" >&2
    echo "[run_local] receita_por_categoria.csv (primeiras linhas):" >&2
    head -10 "${DIR_SAIDA}/receita_por_categoria.csv"
fi

echo "" >&2
echo "[run_local] concluído ✓" >&2

exit 0
