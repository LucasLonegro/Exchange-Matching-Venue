output "cluster_id" {
  description = "Kapsule cluster ID."
  value       = scaleway_k8s_cluster.society.id
}

output "apiserver_url" {
  description = "Kubernetes API server URL."
  value       = scaleway_k8s_cluster.society.apiserver_url
}

output "kubeconfig" {
  description = "Kubeconfig for the Kapsule cluster."
  value       = scaleway_k8s_cluster.society.kubeconfig[0].config_file
  sensitive   = true
}

output "private_network_id" {
  description = "Dedicated Private Network ID for Kapsule nodes."
  value       = scaleway_vpc_private_network.kapsule.id
}

output "s3_endpoint" {
  description = "Scaleway Object Storage endpoint URL."
  value       = "https://s3.${var.region}.scw.cloud"
}

output "worm_bucket" {
  value = scaleway_object_bucket.worm.name
}

output "exports_bucket" {
  value = scaleway_object_bucket.exports.name
}

output "pg_backups_bucket" {
  value = scaleway_object_bucket.pg_backups.name
}

output "archiver_s3_access_key" {
  value = scaleway_iam_api_key.s3["archiver"].access_key
}

output "archiver_s3_secret_key" {
  value     = scaleway_iam_api_key.s3["archiver"].secret_key
  sensitive = true
}

output "posttrade_s3_access_key" {
  value = scaleway_iam_api_key.s3["posttrade"].access_key
}

output "posttrade_s3_secret_key" {
  value     = scaleway_iam_api_key.s3["posttrade"].secret_key
  sensitive = true
}

output "cnpg_s3_access_key" {
  value = scaleway_iam_api_key.s3["cnpg"].access_key
}

output "cnpg_s3_secret_key" {
  value     = scaleway_iam_api_key.s3["cnpg"].secret_key
  sensitive = true
}
