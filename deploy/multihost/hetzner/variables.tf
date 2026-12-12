# demo: copied from the aging-study code (see NOTICE). The demo
# demo: needs one service machine and one to three workers, no load-driver machine and no separate Kafka
# demo: machine; the machine types are smaller shared-CPU types, since the demo measures nothing.

variable "location" {
  type    = string
  default = "hel1"
}

variable "network_zone" {
  description = "Network zone of the location (hel1, fsn1, nbg1 are all eu-central)."
  type        = string
  default     = "eu-central"
}

variable "image" {
  type    = string
  default = "ubuntu-24.04"
}

# demo: the job runs with parallelism 8 (JobRunner), so the workers share 8 slots between them.
variable "worker_count" {
  description = "TaskManager machines, 1 to 3. Each runs one TaskManager; the 8 slots of the job are split between them."
  type        = number
  default     = 2
  validation {
    condition     = var.worker_count >= 1 && var.worker_count <= 3
    error_message = "worker_count must be 1, 2 or 3 (the private IP plan has three worker addresses)."
  }
}

# demo: 4 shared vCPU, 8 GB: one TaskManager of 3 GB process size, as in deploy/docker-compose.yml.
variable "worker_type" {
  type    = string
  default = "cx33"
}

# demo: 8 shared vCPU, 16 GB: Kafka, ZooKeeper, OpenSearch, Toxiproxy, the Flink JobManager, Prometheus,
# demo: the generator and the web app, plus the Maven and .NET builds.
variable "service_type" {
  type    = string
  default = "cx43"
}

# demo: no default, so no personal key name is kept in the repository.
variable "ssh_key_name" {
  description = "Name of an SSH key already in the Hetzner project. Referenced, never created."
  type        = string
}

variable "admin_cidrs" {
  description = "Public addresses allowed to reach port 22 (your own IP as x.x.x.x/32). Everything else on the public interfaces is closed."
  type        = list(string)
  validation {
    condition     = length(var.admin_cidrs) > 0
    error_message = "Give at least one admin CIDR, e.g. [\"203.0.113.7/32\"], or nobody can log in."
  }
}
