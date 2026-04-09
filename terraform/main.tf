# Terraform provisions the KV store on Kubernetes using our Helm chart.
#
# Why Terraform for K8s instead of just `helm install`?
# - Declarative: the desired state is in code, tracked in git.
# - Drift detection: `terraform plan` shows what will change before applying.
# - Composable: same pattern works for cloud resources (RDS, S3, VPC) alongside
#   K8s resources in one workflow.
#
# Usage (minikube):
#   minikube start
#   eval $(minikube docker-env)      # point Docker to minikube's daemon
#   docker build -t kvstore:latest . # build image inside minikube
#   terraform init
#   terraform apply

provider "kubernetes" {
  config_path = var.kubeconfig_path
}

provider "helm" {
  kubernetes {
    config_path = var.kubeconfig_path
  }
}

# Create a dedicated namespace so all kvstore resources are grouped.
resource "kubernetes_namespace" "kvstore" {
  metadata {
    name = var.namespace
    labels = {
      "app.kubernetes.io/managed-by" = "terraform"
    }
  }
}

# Deploy the KV store via our Helm chart.
resource "helm_release" "kvstore" {
  name       = "kvstore"
  chart      = "${path.module}/../helm/kvstore"
  namespace  = kubernetes_namespace.kvstore.metadata[0].name

  set {
    name  = "replicaCount"
    value = var.replica_count
  }

  set {
    name  = "image.tag"
    value = var.image_tag
  }

  # Wait for all pods to be ready before marking the release as complete.
  wait    = true
  timeout = 300
}

# ── Outputs ───────────────────────────────────────────────────────────────────

output "gateway_nodeport" {
  description = "Port to reach the REST gateway on the minikube node."
  value       = "http://$(minikube ip):30080"
}

output "namespace" {
  value = kubernetes_namespace.kvstore.metadata[0].name
}
