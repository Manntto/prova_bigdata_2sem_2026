#!/usr/bin/env bash
# destroy.sh — Esvazia o bucket S3 e destrói toda a infraestrutura Terraform.
#
# Uso:
#   ./destroy.sh <BUCKET>
#   BUCKET_NAME=meu-bucket ./destroy.sh
#
# Requer:
#   - aws CLI configurado com credenciais ativas do Learner Lab
#   - terraform instalado e estado local presente em aws-lab/infra/
#   - terraform.tfvars preenchido em aws-lab/infra/
#
# [SOMENTE NO LAB] — validação local via `bash -n destroy.sh` (sintaxe)
set -euo pipefail

# ---------------------------------------------------------------------------
# 0. Argumento e variável de ambiente
# ---------------------------------------------------------------------------
BUCKET="${1:-${BUCKET_NAME:-}}"

if [[ -z "${BUCKET}" ]]; then
    echo "[destroy] ERRO: informe o nome do bucket como \$1 ou BUCKET_NAME." >&2
    echo "  Uso: $0 <BUCKET>" >&2
    exit 1
fi

# Diretório do script → raiz do infra/
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INFRA_DIR="${SCRIPT_DIR}/../infra"

if [[ ! -d "${INFRA_DIR}" ]]; then
    echo "[destroy] ERRO: diretório de infra não encontrado: ${INFRA_DIR}" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# 1. Esvaziar o bucket
# ---------------------------------------------------------------------------
echo "[destroy] esvaziando bucket s3://${BUCKET} ..." >&2

if ! aws s3 rm "s3://${BUCKET}" --recursive; then
    echo "[destroy] AVISO: 's3 rm' retornou erro — talvez o bucket já esteja vazio." >&2
fi

echo "[destroy] bucket esvaziado ✓" >&2

# ---------------------------------------------------------------------------
# 2. Terraform destroy
# ---------------------------------------------------------------------------
echo "[destroy] terraform destroy ..." >&2

TFVARS_FILE="${INFRA_DIR}/terraform.tfvars"
if [[ ! -f "${TFVARS_FILE}" ]]; then
    echo "[destroy] ERRO: arquivo ${TFVARS_FILE} não encontrado." >&2
    echo "  Copie terraform.tfvars.example e preencha com os valores do Lab." >&2
    exit 1
fi

terraform -chdir="${INFRA_DIR}" destroy \
    -var-file=terraform.tfvars \
    -auto-approve

echo "[destroy] terraform destroy concluído ✓" >&2

# ---------------------------------------------------------------------------
# 3. Verificação final: head-bucket deve falhar (bucket removido)
# ---------------------------------------------------------------------------
echo "[destroy] verificando se o bucket foi removido ..." >&2

set +e
HEAD_OUTPUT=$(aws s3api head-bucket --bucket "${BUCKET}" 2>&1)
HEAD_STATUS=$?
set -e

if [[ ${HEAD_STATUS} -eq 0 ]]; then
    echo "[destroy] AVISO: head-bucket ainda respondeu — verifique manualmente." >&2
    echo "  Saída: ${HEAD_OUTPUT}" >&2
else
    echo "[destroy] bucket removido ✓ (head-bucket retornou ${HEAD_STATUS})" >&2
fi
