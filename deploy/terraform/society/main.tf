locals {
  bucket_tags = {
    app = "lmb"
    env = "society"
  }

  # Least-privilege S3 identities for cluster workloads.
  # No GOVERNANCE-bypass or admin S3 key is created here.
  s3_services = {
    archiver = {
      description     = "LMB S3 archiver sidecar (append-only WORM uploads)"
      permission_sets = ["ObjectStorageObjectsRead", "ObjectStorageObjectsWrite", "ObjectStorageBucketsRead"]
      actions         = ["s3:ListBucket", "s3:GetObject", "s3:PutObject"]
    }
    posttrade = {
      description     = "LMB post-trade daily trade and tape exporter"
      permission_sets = ["ObjectStorageObjectsRead", "ObjectStorageObjectsWrite", "ObjectStorageBucketsRead"]
      actions         = ["s3:ListBucket", "s3:GetObject", "s3:PutObject"]
    }
    cnpg = {
      description     = "CloudNativePG Barman WAL archiving and base backups"
      permission_sets = ["ObjectStorageObjectsRead", "ObjectStorageObjectsWrite", "ObjectStorageObjectsDelete", "ObjectStorageBucketsRead"]
      actions         = ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    }
  }
}

# ---------------------------------------------------------------------------------------------------
# Networking: dedicated VPC + single Private Network for Kapsule (no sponsor VM attachment)
# ---------------------------------------------------------------------------------------------------
resource "scaleway_vpc" "main" {
  name       = "${var.cluster_name}-vpc"
  region     = var.region
  project_id = var.project_id
  tags       = var.tags
}

resource "scaleway_vpc_private_network" "kapsule" {
  name       = "${var.cluster_name}-pn"
  vpc_id     = scaleway_vpc.main.id
  region     = var.region
  project_id = var.project_id
  tags       = var.tags
}

# ---------------------------------------------------------------------------------------------------
# Kapsule cluster + single-AZ PRO2-XS node pool (3 nodes, autohealing on, autoscaling off by default)
# ---------------------------------------------------------------------------------------------------
resource "scaleway_k8s_cluster" "society" {
  name                        = var.cluster_name
  version                     = var.k8s_version
  cni                         = "cilium"
  region                      = var.region
  project_id                  = var.project_id
  private_network_id          = scaleway_vpc_private_network.kapsule.id
  delete_additional_resources = true
  tags                        = var.tags
}

resource "scaleway_k8s_pool" "workers" {
  cluster_id  = scaleway_k8s_cluster.society.id
  name        = "workers"
  region      = var.region
  zone        = var.zone
  node_type   = var.node_type
  size        = var.node_count
  min_size    = var.node_count
  max_size    = var.enable_autoscaling ? var.max_node_count : var.node_count
  autoscaling = var.enable_autoscaling
  autohealing = true
  tags        = var.tags
}

# ---------------------------------------------------------------------------------------------------
# Object Storage: WORM archive (Object Lock GOVERNANCE 30d), trade exports, CNPG Barman backups
# ---------------------------------------------------------------------------------------------------
resource "scaleway_object_bucket" "worm" {
  name                = "${var.bucket_prefix}-worm"
  region              = var.region
  project_id          = var.project_id
  object_lock_enabled = true
  force_destroy       = false
  tags                = local.bucket_tags

  versioning {
    enabled = true
  }
}

resource "scaleway_object_bucket_lock_configuration" "worm" {
  bucket     = scaleway_object_bucket.worm.name
  region     = var.region
  project_id = var.project_id

  rule {
    default_retention {
      mode = "GOVERNANCE"
      days = var.worm_retention_days
    }
  }
}

resource "scaleway_object_bucket" "exports" {
  name          = "${var.bucket_prefix}-exports"
  region        = var.region
  project_id    = var.project_id
  force_destroy = false
  tags          = local.bucket_tags

  versioning {
    enabled = true
  }
}

resource "scaleway_object_bucket" "pg_backups" {
  name          = "${var.bucket_prefix}-pg-backups"
  region        = var.region
  project_id    = var.project_id
  force_destroy = false
  tags          = local.bucket_tags

  versioning {
    enabled = true
  }
}

# ---------------------------------------------------------------------------------------------------
# Least-privilege IAM applications, API keys, IAM policies, and per-bucket policies
# ---------------------------------------------------------------------------------------------------
resource "scaleway_iam_application" "s3" {
  for_each    = local.s3_services
  name        = "${var.cluster_name}-${each.key}"
  description = each.value.description
}

resource "scaleway_iam_api_key" "s3" {
  for_each           = local.s3_services
  application_id     = scaleway_iam_application.s3[each.key].id
  description        = "${var.cluster_name} ${each.key} S3 key"
  default_project_id = var.project_id
}

resource "scaleway_iam_policy" "s3" {
  for_each       = local.s3_services
  name           = "${var.cluster_name}-${each.key}-s3"
  description    = each.value.description
  application_id = scaleway_iam_application.s3[each.key].id

  rule {
    project_ids          = [var.project_id]
    permission_set_names = each.value.permission_sets
  }
}

locals {
  bucket_by_service = {
    archiver  = scaleway_object_bucket.worm.name
    posttrade = scaleway_object_bucket.exports.name
    cnpg      = scaleway_object_bucket.pg_backups.name
  }
  bucket_id_by_service = {
    archiver  = scaleway_object_bucket.worm.id
    posttrade = scaleway_object_bucket.exports.id
    cnpg      = scaleway_object_bucket.pg_backups.id
  }
}

resource "scaleway_object_bucket_policy" "service" {
  for_each   = local.s3_services
  bucket     = local.bucket_id_by_service[each.key]
  region     = var.region
  project_id = var.project_id

  policy = jsonencode({
    Version = "2023-04-17"
    Id      = "${each.key}-least-privilege"
    Statement = [
      {
        Sid       = "Allow${title(each.key)}BucketAndObjects"
        Effect    = "Allow"
        Principal = { SCW = "application_id:${scaleway_iam_application.s3[each.key].id}" }
        Action    = each.value.actions
        Resource = [
          local.bucket_by_service[each.key],
          "${local.bucket_by_service[each.key]}/*"
        ]
      }
    ]
  })
}
