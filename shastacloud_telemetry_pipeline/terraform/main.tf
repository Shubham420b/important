terraform {
  required_version = "1.9.8"
  required_providers {
    duplocloud = {
      source  = "duplocloud/duplocloud"
      version = "0.10.47"
    }
  }
}

provider "duplocloud" {}

variable "service_name" {}
variable "tenant_id" { default = "" }
variable "image" { default = "" }

locals {
  decoded_yaml = yamldecode(file("config/${terraform.workspace}.yaml"))

  replicas = lookup(local.decoded_yaml, "replicas", 1)
  other_docker_config = { for k, v in local.decoded_yaml : k => v if k != "replicas" }
}

data "duplocloud_duplo_service" "existing" {
  tenant_id = var.tenant_id
  name      = var.service_name
}

resource "duplocloud_duplo_service" "default" {
  lifecycle {
    ignore_changes = [ 
      tenant_id, 
      name, 
      agent_platform,
      cloud_creds_from_k8s_service_account,
      lb_synced_deployment, 
      is_daemonset,
      cloud,
      force_recreate_on_volumes_change,
      volumes
    ]
  }
  tenant_id = var.tenant_id

  name           = var.service_name
  docker_image   = data.duplocloud_duplo_service.existing.docker_image
  replicas       = local.replicas

  other_docker_config = jsonencode(local.other_docker_config)
}
