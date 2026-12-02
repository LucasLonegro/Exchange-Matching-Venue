#!/usr/bin/env bash
# Lean platform bootstrap for LMB society on Scaleway Kapsule (no Argo CD).
# Installs:
#   1. cert-manager
#   2. CloudNativePG + 2-instance HA Postgres Cluster with Barman S3 backup/PITR
#   3. kube-prometheus-stack + LMB recording rules, society alerts, and Grafana dashboard
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
BUCKET_PREFIX="${BUCKET_PREFIX:-lmb-society}"
REGION="${REGION:-fr-par}"
S3_ENDPOINT="https://s3.${REGION}.scw.cloud"
PG_BACKUP_BUCKET="${BUCKET_PREFIX}-pg-backups"

helm repo add jetstack https://charts.jetstack.io --force-update
helm repo add cnpg https://cloudnative-pg.github.io/charts --force-update
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
helm repo update

# 1. cert-manager (memory-capped)
helm upgrade --install cert-manager jetstack/cert-manager \
  --namespace cert-manager --create-namespace \
  --version v1.16.3 \
  --set crds.enabled=true \
  --set resources.requests.cpu=25m --set resources.requests.memory=64Mi \
  --set resources.limits.cpu=200m --set resources.limits.memory=128Mi \
  --set webhook.resources.requests.cpu=25m --set webhook.resources.requests.memory=64Mi \
  --set webhook.resources.limits.cpu=200m --set webhook.resources.limits.memory=128Mi \
  --set cainjector.resources.requests.cpu=25m --set cainjector.resources.requests.memory=64Mi \
  --set cainjector.resources.limits.cpu=200m --set cainjector.resources.limits.memory=128Mi \
  --wait

# 2. CloudNativePG operator + 2-instance HA Postgres Cluster (memory capped ~1.5 GiB/pod)
helm upgrade --install cnpg cnpg/cloudnative-pg \
  --namespace cnpg-system --create-namespace \
  --version 0.23.0 \
  -f "$HERE/values-cnpg.yaml" \
  --wait

kubectl create namespace lmb --dry-run=client -o yaml | kubectl apply -f -

cat <<EOF | kubectl apply -f -
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: lmb-pg
  namespace: lmb
spec:
  instances: 2
  primaryUpdateStrategy: unsupervised
  storage:
    storageClass: sbs-default
    size: 20Gi
  resources:
    requests:
      cpu: 250m
      memory: 1Gi
    limits:
      cpu: "1"
      memory: 1536Mi
  postgresql:
    parameters:
      shared_buffers: 256MB
      max_connections: "100"
  backup:
    barmanObjectStore:
      destinationPath: "s3://${PG_BACKUP_BUCKET}/"
      endpointURL: "${S3_ENDPOINT}"
      s3Credentials:
        accessKeyId:
          name: cnpg-s3-creds
          key: ACCESS_KEY_ID
        secretAccessKey:
          name: cnpg-s3-creds
          key: SECRET_ACCESS_KEY
      wal:
        compression: gzip
        maxParallel: 2
      data:
        compression: gzip
    retentionPolicy: "30d"
---
apiVersion: postgresql.cnpg.io/v1
kind: ScheduledBackup
metadata:
  name: lmb-pg-nightly
  namespace: lmb
spec:
  schedule: "0 30 20 * * 1-5"
  backupOwnerReference: self
  cluster:
    name: lmb-pg
EOF

# 3. kube-prometheus-stack + LMB rules & dashboard
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  --namespace monitoring --create-namespace \
  --version 67.4.0 \
  -f "$HERE/values-prometheus.yaml" \
  --wait

python3 - "$ROOT" <<'PY' | kubectl apply -f -
import json, os, sys, yaml

root = sys.argv[1]
gen = os.path.join(root, "deploy", "monitoring", "generated")
with open(os.path.join(gen, "recording-rules.yml")) as f:
    rec = yaml.safe_load(f)
with open(os.path.join(gen, "alerts-society.yml")) as f:
    alerts = yaml.safe_load(f)

rule = {
    "apiVersion": "monitoring.coreos.com/v1",
    "kind": "PrometheusRule",
    "metadata": {
        "name": "lmb-society-rules",
        "namespace": "monitoring",
        "labels": {"release": "kube-prometheus-stack"},
    },
    "spec": {"groups": rec["groups"] + alerts["groups"]},
}
print(yaml.safe_dump(rule, sort_keys=False))
PY

kubectl -n monitoring create configmap lmb-grafana-dashboard \
  --from-file=lmb-venue.json="$ROOT/deploy/monitoring/generated/grafana-dashboard.json" \
  --dry-run=client -o yaml | \
  kubectl label --local -f - grafana_dashboard="1" -o yaml | \
  kubectl apply -f -

echo "Platform bootstrap complete."
