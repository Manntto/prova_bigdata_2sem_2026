#!/usr/bin/env bash
# package_job.sh — Empacota os módulos do job em um zip para --extra-py-files.
#
# Uso:
#   ./package_job.sh [ZIP_DESTINO] [BUCKET]
#   (padrão: /tmp/job_modules.zip; BUCKET também via BUCKET_NAME)
#
# Gera o zip com context.py, io_paths.py, transforms.py e validation.py na
# RAIZ e imprime os comandos de upload. NÃO executa o upload.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JOB_DIR="${SCRIPT_DIR}/../job"
ZIP="${1:-/tmp/job_modules.zip}"
BUCKET="${2:-${BUCKET_NAME:-<bucket>}}"
MODULOS=(context.py io_paths.py transforms.py validation.py)

for m in "${MODULOS[@]}"; do
    if [[ ! -f "${JOB_DIR}/${m}" ]]; then
        echo "[package_job] ERRO: ${JOB_DIR}/${m} não encontrado." >&2
        exit 1
    fi
done

rm -f "${ZIP}"
python3 - "${ZIP}" "${JOB_DIR}" "${MODULOS[@]}" <<'PY'
import sys, zipfile
destino, job_dir, *modulos = sys.argv[1:]
with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as z:
    for m in modulos:
        z.write(f"{job_dir}/{m}", arcname=m)
PY

echo "[package_job] zip gerado: ${ZIP}" >&2
echo "Para subir (execute manualmente):"
echo "  aws s3 cp \"${JOB_DIR}/job.py\" s3://${BUCKET}/scripts/job.py"
echo "  aws s3 cp \"${ZIP}\" s3://${BUCKET}/scripts/job_modules.zip"
