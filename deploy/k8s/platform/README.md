# Lean Platform Bootstrap (Society Profile)

Installs the cluster-level platform components outside Terraform and without Argo CD:

1. **cert-manager** (`cert-manager` namespace) — issues `lmb-gateway-tls` (ECDSA P-256 PKCS#8).
2. **CloudNativePG** (`cnpg-system` namespace) + 2-instance HA PostgreSQL `Cluster` (`lmb-pg` in namespace `lmb`) with Barman S3 WAL archiving and PITR to `<bucket_prefix>-pg-backups` (memory capped at `1536Mi`/pod).
3. **kube-prometheus-stack** (`monitoring` namespace) — Prometheus, Alertmanager, and Grafana with memory caps and `recording-rules.yml`, `alerts-society.yml`, and `grafana-dashboard.json` loaded from `deploy/monitoring/generated/`.

## Memory Budget

`values-society.json` reserves `6.0 GiB` across the 3 `PRO2-XS` nodes (`nodeBudget.reservedGiB: 6.0`).
All platform limits below fit within that `6.0 GiB` ceiling:

| Component | Memory Limit |
|---|---|
| `cert-manager` (controller, webhook, cainjector) | ~384 MiB |
| `cloudnative-pg` operator | 256 MiB |
| `lmb-pg` (2 HA PostgreSQL instances x 1.5 GiB) | 3072 MiB |
| `kube-prometheus-stack` (Prometheus 1.5 GiB + Grafana 256 MiB + Alertmanager 128 MiB + Operator 192 MiB + exporters 320 MiB) | ~2432 MiB |
| **Total** | **~6.1 GiB limits (~3.6 GiB requests)** |

## Usage

```bash
# 1. Create the CNPG S3 credentials secret in namespace lmb using Terraform outputs:
kubectl create namespace lmb --dry-run=client -o yaml | kubectl apply -f -
kubectl -n lmb create secret generic cnpg-s3-creds \
  --from-literal=ACCESS_KEY_ID="$(terraform -chdir=deploy/terraform/society output -raw cnpg_s3_access_key)" \
  --from-literal=SECRET_ACCESS_KEY="$(terraform -chdir=deploy/terraform/society output -raw cnpg_s3_secret_key)"

# 2. Run the bootstrap script:
BUCKET_PREFIX=lmb-society REGION=fr-par ./deploy/k8s/platform/install.sh

# 3. Apply LMB secrets (lmb-secrets, lmb-operators, lmb-calendar-token) and the society overlay:
kubectl apply -k deploy/k8s/overlays/society
```
