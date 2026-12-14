#!/usr/bin/env bash
# Lance une étape du pipeline comme Job Kubernetes dans le namespace Onyxia.
# Prérequis : service Onyxia lancé avec le rôle Kubernetes « admin » (onglet Kubernetes
# de la configuration du service), sinon kubectl n'a pas le droit de créer des Jobs.
# Usage : ./k8s/deploy.sh 01_ingest   |   ./k8s/deploy.sh 04_verify
set -euo pipefail
cd "$(dirname "$0")/.."
STEP="${1:?étape attendue : 01_ingest ou 04_verify}"
STEP_NAME="$(echo "$STEP" | tr '_' '-')"
BUCKET="${BUCKET:-$(python3 -c 'import sys; sys.path.insert(0,"src"); import config; print(config.BUCKET)')}"
export STEP STEP_NAME BUCKET

NS="$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)"
echo "=== namespace=$NS | bucket=$BUCKET | $(TZ=Europe/Paris date '+%F %T %Z') ==="

# 1. code source -> ConfigMap
kubectl create configmap bdp-src --from-file=src/ --dry-run=client -o yaml | kubectl apply -f -

# 2. identifiants S3 temporaires du service -> Secret (jamais écrits dans le dépôt)
kubectl create secret generic bdp-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --dry-run=client -o yaml | kubectl apply -f -

# 3. Job (on supprime l'ancien s'il existe : un Job n'est pas modifiable)
kubectl delete job "bdp-$STEP_NAME" --ignore-not-found
sed -e "s/\${STEP_NAME}/$STEP_NAME/g" -e "s/\${STEP}/$STEP/g" -e "s/\${BUCKET}/$BUCKET/g" \
  k8s/job-pipeline.yaml | kubectl apply -f -

# 4. suivi
kubectl wait --for=condition=complete "job/bdp-$STEP_NAME" --timeout=600s || true
kubectl get jobs,pods -l app=bigdata-project -o wide
kubectl logs "job/bdp-$STEP_NAME"
