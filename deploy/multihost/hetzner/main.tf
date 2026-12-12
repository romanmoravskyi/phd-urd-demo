# Machines, private network, firewall and placement group for the demo on several machines.
#
# demo: copied from the aging-study code (see NOTICE) and cut down to
# demo: the two roles of the demo: no load-driver machine, no separate Kafka machine, no rig SSH key (the
# demo: machines never log in to each other) and no hypercare queue (the demo has no run queue).
#
# Private addresses are fixed so the compose files can name them before the machines exist:
#   10.0.0.2         service (Kafka + ZooKeeper, OpenSearch, Toxiproxy, Flink JobManager, Prometheus,
#                    the generator and the web app)
#   10.0.0.3, .4, .5 workers 1..3 (one Flink TaskManager each)
# Traffic on the private network is not filtered by Hetzner firewalls; the firewall below closes the
# PUBLIC interfaces to everything but SSH from var.admin_cidrs. The service machine publishes its ports for
# the workers on 10.0.0.2 only, and the web app answers on 127.0.0.1 only: reach it through an SSH tunnel.

locals {
  labels = { project = "phd-demo", rig = "demomh" }

  subnet = "10.0.0.0/24"
  ip = {
    service = "10.0.0.2"
    workers = ["10.0.0.3", "10.0.0.4", "10.0.0.5"]
  }

  # demo: the job runs with parallelism 8 (JobRunner); the workers' slots add up to at least 8.
  tm_slots = ceil(8 / var.worker_count)
}

data "hcloud_ssh_key" "admin" {
  name = var.ssh_key_name
}

resource "hcloud_network" "rig" {
  name     = "demomh-net"
  ip_range = "10.0.0.0/16"
  labels   = local.labels
}

resource "hcloud_network_subnet" "rig" {
  network_id   = hcloud_network.rig.id
  type         = "cloud"
  network_zone = var.network_zone
  ip_range     = local.subnet
}

resource "hcloud_placement_group" "rig" {
  name   = "demomh-spread"
  type   = "spread"
  labels = local.labels
}

resource "hcloud_firewall" "rig" {
  name   = "demomh-public"
  labels = local.labels

  rule {
    direction  = "in"
    protocol   = "tcp"
    port       = "22"
    source_ips = var.admin_cidrs
  }

  rule {
    direction  = "in"
    protocol   = "icmp"
    source_ips = ["0.0.0.0/0", "::/0"]
  }
}

locals {
  # demo: the worker compose file goes into the user data, gzip+base64, so a worker starts its TaskManager
  # demo: by itself once Docker is installed; nothing logs in to it.
  worker_compose = base64gzip(replace(file("${path.module}/../compose.worker.yml"), "\r", ""))

  servers = merge(
    {
      service = {
        type = var.service_type, ip = local.ip.service, role = "service"
        cloud_init = templatefile("${path.module}/cloud-init.yaml.tftpl", {
          role = "service", private_ip = local.ip.service, service_ip = local.ip.service,
          tm_slots = local.tm_slots, worker_compose = ""
        })
      }
    },
    { for i in range(var.worker_count) : "worker-${i + 1}" => {
      type = var.worker_type, ip = local.ip.workers[i], role = "worker"
      cloud_init = templatefile("${path.module}/cloud-init.yaml.tftpl", {
        role = "worker", private_ip = local.ip.workers[i], service_ip = local.ip.service,
        tm_slots = local.tm_slots, worker_compose = local.worker_compose
      })
    } }
  )
}

resource "hcloud_server" "node" {
  for_each = local.servers

  name               = "demomh-${each.key}"
  server_type        = each.value.type
  image              = var.image
  location           = var.location
  ssh_keys           = [data.hcloud_ssh_key.admin.id]
  placement_group_id = hcloud_placement_group.rig.id
  firewall_ids       = [hcloud_firewall.rig.id]
  user_data          = each.value.cloud_init
  labels             = merge(local.labels, { role = each.value.role })

  public_net {
    ipv4_enabled = true # image pulls and package installs; closed by the firewall
    ipv6_enabled = true
  }

  network {
    network_id = hcloud_network.rig.id
    ip         = each.value.ip
  }

  depends_on = [hcloud_network_subnet.rig]
}
