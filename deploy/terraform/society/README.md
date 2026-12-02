# LMB Society Infrastructure (Scaleway Kapsule)

Provisions the Scaleway infrastructure for the `society` profile:

- Dedicated VPC and single Private Network (no sponsor VM subnet/attachment)
- Scaleway Kapsule cluster (`fr-par`, Cilium CNI) with a single-AZ (`fr-par-1`) `3 x PRO2-XS` node pool (`autohealing = true`, `autoscaling = false` by default)
- Three Scaleway Object Storage buckets:
  - `<bucket_prefix>-worm` (versioning + Object Lock `GOVERNANCE`, 30-day default retention)
  - `<bucket_prefix>-exports` (versioning)
  - `<bucket_prefix>-pg-backups` (versioning)
- Three least-privilege IAM applications, API keys, and bucket policies (`archiver`, `posttrade`, `cnpg`). No GOVERNANCE-bypass admin key is created for cluster workloads.

No `helm_release` or Kubernetes workload manifests live in Terraform state.

## Usage

```bash
export SCW_ACCESS_KEY=...
export SCW_SECRET_KEY=...
export TF_VAR_project_id=<your-scaleway-project-id>
export TF_VAR_bucket_prefix=<globally-unique-prefix>

terraform -chdir=deploy/terraform/society init
terraform -chdir=deploy/terraform/society plan
terraform -chdir=deploy/terraform/society apply

terraform -chdir=deploy/terraform/society output -raw kubeconfig > ~/.kube/lmb-society.yaml
chmod 600 ~/.kube/lmb-society.yaml
export KUBECONFIG=~/.kube/lmb-society.yaml
```

Next, bootstrap platform operators (`cert-manager`, CloudNativePG, `kube-prometheus-stack`) via [deploy/k8s/platform/install.sh](../../k8s/platform/install.sh) and apply [deploy/k8s/overlays/society](../../k8s/overlays/society/kustomization.yaml).
