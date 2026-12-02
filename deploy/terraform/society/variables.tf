variable "project_id" {
  description = "Scaleway Project ID hosting the society environment."
  type        = string
}

variable "region" {
  description = "Scaleway region."
  type        = string
  default     = "fr-par"
}

variable "zone" {
  description = "Scaleway availability zone for the single-AZ node pool."
  type        = string
  default     = "fr-par-1"
}

variable "cluster_name" {
  description = "Kapsule cluster and VPC name prefix."
  type        = string
  default     = "lmb-society"
}

variable "k8s_version" {
  description = "Scaleway Kapsule Kubernetes version."
  type        = string
  default     = "1.32.3"
}

variable "node_type" {
  description = "Scaleway node instance type for the Kapsule pool."
  type        = string
  default     = "PRO2-XS"
}

variable "node_count" {
  description = "Fixed number of nodes in the single-AZ pool."
  type        = number
  default     = 3
}

variable "enable_autoscaling" {
  description = "Disabled by default for predictable sizing; toggle true to enable node pool autoscaling."
  type        = bool
  default     = false
}

variable "max_node_count" {
  description = "Upper bound when enable_autoscaling is true."
  type        = number
  default     = 5
}

variable "bucket_prefix" {
  description = "Globally unique prefix for the 3 Object Storage buckets (<prefix>-{worm,exports,pg-backups})."
  type        = string
  default     = "lmb-society"
}

variable "worm_retention_days" {
  description = "Default Object Lock GOVERNANCE retention in days on the WORM archive bucket."
  type        = number
  default     = 30
}

variable "tags" {
  description = "Resource tags applied across Scaleway infrastructure."
  type        = list(string)
  default     = ["lmb", "society"]
}
