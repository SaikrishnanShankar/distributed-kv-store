variable "kubeconfig_path" {
  description = "Path to the kubeconfig file. Defaults to minikube's location."
  type        = string
  default     = "~/.kube/config"
}

variable "namespace" {
  description = "Kubernetes namespace to deploy into."
  type        = string
  default     = "kvstore"
}

variable "replica_count" {
  description = "Number of KV store nodes."
  type        = number
  default     = 3
}

variable "image_tag" {
  description = "Docker image tag to deploy."
  type        = string
  default     = "latest"
}
