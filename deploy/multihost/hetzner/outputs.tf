# demo: copied from the aging-study code (see NOTICE), with the
# demo: outputs of the demo: the service address for Deploy-Demo.ps1 and the tunnel to the web app.

output "public_ipv4" {
  description = "Public addresses (SSH from admin_cidrs only)."
  value       = { for k, s in hcloud_server.node : k => s.ipv4_address }
}

output "private_ip" {
  value = { for k, s in local.servers : k => s.ip }
}

output "server_types" {
  value = { for k, s in hcloud_server.node : k => s.server_type }
}

output "next_steps" {
  value = <<-EOT
    1. Deploy and start (on this machine, from the repository root):
         ./deploy/multihost/Deploy-Demo.ps1 -ServiceAddr ${hcloud_server.node["service"].ipv4_address} -Workers ${var.worker_count}
       It waits for /var/lib/demo-ready (cloud-init, a few minutes), copies the code, builds it on the service
       machine, starts the stack and the web app, and checks that ${var.worker_count} TaskManager(s) joined.
    2. Web app through an SSH tunnel (it answers on 127.0.0.1 only):
         ssh -N -L 8090:127.0.0.1:8090 root@${hcloud_server.node["service"].ipv4_address}
       then open http://127.0.0.1:8090, and http://127.0.0.1:8090/control for the stand.
    3. terraform destroy when the session ends: servers are billed while they exist, even powered off.
  EOT
}
