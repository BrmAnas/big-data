#!/usr/bin/env bash
# Lance tout le pipeline depuis un service Onyxia (vscode-pyspark ou jupyter-pyspark).
# Chaque étape écrit son journal horodaté dans logs/ ; les journaux sont copiés sur S3 (reports/logs/).
# Reprise : relancer le script, ou une seule étape (ex : ./src/run_pipeline.sh 03). Chaque étape
# écrase sa sortie (mode overwrite) : une relance est donc sans effet de bord.
set -euo pipefail
export TZ="${TZ:-Europe/Paris}"   # heure de Paris dans les traces (comme l'horloge des captures)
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
# benchmark en deux processus : pandas/DuckDB puis Spark, pour ne jamais avoir la JVM et
# les DataFrames pandas en mémoire en même temps (le service a été tué deux fois : OOMKilled)
if [[ "$ONLY" == "05" ]]; then
  run 05 src/05_benchmark.py --engines pandas duckdb
  ONLY=05b; run 05b src/05_benchmark.py --engines spark
fi

# copie des journaux sur S3 (via s3fs : le client mc n'est pas installé sur l'Onyxia Adaltas)
if [[ -z "${LOCAL_BASE:-}" ]]; then
  python3 - <<'PY'
import glob, sys
sys.path.insert(0, "src")
import config
fs = config.filesystem()
dest = config.strip_scheme(config.path("reports", "logs"))
for f in glob.glob("logs/*.log"):
    fs.put(f, f"{dest}/{f.split('/')[-1]}")
print(f"[logs] copiés vers s3://{dest}/")
PY
fi
