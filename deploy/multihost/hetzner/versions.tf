# Hetzner Cloud machines for the demo on several machines.
#
# demo: copied from the aging-study code (see NOTICE); only this
# demo: header changed.
#
# The API token is never in a file: the provider reads HCLOUD_TOKEN from the environment
# (Set-HcloudToken.ps1 copies it from the active hcloud CLI context into the current shell only).
#
#   terraform init
#   terraform plan                      # free, reads the API only
#   terraform apply                     # CREATES BILLED SERVERS
#   terraform destroy                   # after every session; a powered-off server is still billed
terraform {
  required_version = ">= 1.6"
  required_providers {
    hcloud = {
      source  = "hetznercloud/hcloud"
      version = "~> 1.49"
    }
  }
}

provider "hcloud" {}
