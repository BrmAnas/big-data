#!/usr/bin/env bash
# Lance tout le pipeline depuis un service Onyxia (vscode-pyspark ou jupyter-pyspark).
# Chaque étape écrit son journal horodaté dans logs/ ; les journaux sont copiés sur S3 (reports/logs/).
# Reprise : relancer le script, ou une seule étape (ex : ./src/run_pipeline.sh 03). Chaque étape
# écrase sa sortie (mode overwrite) : une relance est donc sans effet de bord.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
ONLY="${1:-}"

banner() {  # identifiant + date visibles dans chaque trace (exigence des preuves)
  echo "=== $1 | namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace 2>/dev/null || echo local)" \
       "| bucket=${BUCKET:-auto} | $(date '+%Y-%m-%d %H:%M:%S %Z') ==="
}

run() {
  local step="$1"; shift
  [[ -n "$ONLY" && "$ONLY" != "$step" ]] && return 0
  local log="logs/${step}_$(date +%Y%m%d_%H%M%S).log"
  { banner "étape $step"; python "$@"; banner "fin étape $step"; } 2>&1 | tee "$log"
}

run 01 src/01_ingest.py
run 02 src/02_clean_spark.py
run 03 src/03_run_analysis.py
run 04 src/04_verify.py
[[ "$ONLY" == "05" ]] && run 05 src/05_benchmark.py

# copie des journaux sur S3 (mc est installé dans les services Onyxia)
if [[ -z "${LOCAL_BASE:-}" ]] && command -v mc >/dev/null; then
  mc cp --recursive logs/ "s3/${BUCKET:-$(python3 -c 'import sys; sys.path.insert(0,"src"); import config; print(config.BUCKET)')}/bigdata_project/reports/logs/"
fi
