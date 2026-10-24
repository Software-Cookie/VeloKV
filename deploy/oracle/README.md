# Deploying VeloKV for free on Oracle Cloud

This guide runs the full stack (3 VeloKV nodes x 4 shards, dashboard, Prometheus, Grafana) on one Oracle Cloud **Always Free** Arm VM, serves the dashboard over HTTPS on a free **DuckDNS** domain through **Caddy**, and redeploys automatically from **GitHub Actions** when you push a tag. Everything used here is free.

> The three nodes run on one VM, so this is a demo of the software, not real fault tolerance against machine loss. To survive a VM failure, run each node on its own VM (Always Free allows several small A1 instances) and point `VELOKV_PEERS` at their private IPs.

## What you need

- An Oracle Cloud account (Always Free tier; a card is required for identity verification, nothing is charged for Always Free resources).
- A GitHub account with this repository pushed to it.
- A DuckDNS account (sign in with GitHub or Google at https://www.duckdns.org).

## 1. Create the VM and open ports 80 and 443

1. In the Oracle Cloud console: **Compute → Instances → Create instance**.
2. **Image:** Canonical Ubuntu 24.04 (or 22.04). **Shape:** `VM.Standard.A1.Flex` (Ampere, Arm). Pick OCPUs and memory within the Always Free limits the console shows (at the time of writing, up to 4 OCPUs and 24 GB in total across A1 instances; 2 OCPUs and 12 GB is plenty for this stack).
3. **Networking:** keep the default VCN and public subnet, and make sure "Assign a public IPv4 address" is on.
4. **SSH keys:** upload your public key or let the console generate one and download it.
5. Create the instance and note its **public IP**.
6. Open the ports in the cloud firewall: **Networking → Virtual cloud networks → (your VCN) → Security lists → Default security list → Add ingress rules**:
   - Source `0.0.0.0/0`, TCP, destination port `80`
   - Source `0.0.0.0/0`, TCP, destination port `443`
7. Open the same ports in the VM's own firewall (Oracle's Ubuntu images ship with restrictive iptables rules). SSH in (`ssh ubuntu@<public-ip>`), then:

```bash
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
sudo netfilter-persistent save
```

Windows users can SSH from PowerShell the same way (`ssh -i C:\path\to\key ubuntu@<public-ip>`); OpenSSH is built into Windows 10 and 11.

## 2. Install Docker and start the stack

On the VM:

```bash
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker "$USER"
newgrp docker                       # or log out and back in
docker compose version              # the compose plugin is included

git clone https://github.com/<your-github-user>/velokv.git ~/velokv
cd ~/velokv
cp deploy/oracle/.env.example .env
nano .env                           # set VELOKV_REGISTRY, VELOKV_DOMAIN, GRAFANA_ADMIN_PASSWORD
```

Until the first release images exist (step 4) you can build on the VM itself (Arm-native, takes a few minutes):

```bash
docker compose -f docker-compose.yml -f deploy/oracle/docker-compose.prod.yml up -d --build
docker compose ps                   # all services should be "running" / "healthy"
docker compose run --rm cli put hello world
docker compose run --rm cli get hello
docker compose run --rm cli cluster status
```

## 3. Free domain and HTTPS

1. At https://www.duckdns.org create a subdomain, e.g. `velokv-demo`, and set its IP to the VM's public IP. Copy your **token**.
2. Keep the IP up to date (only needed if it ever changes; harmless otherwise):

```bash
mkdir -p ~/duckdns
echo 'echo url="https://www.duckdns.org/update?domains=velokv-demo&token=YOUR_TOKEN&ip=" | curl -s -k -o ~/duckdns/duck.log -K -' > ~/duckdns/duck.sh
chmod +x ~/duckdns/duck.sh
(crontab -l 2>/dev/null; echo "*/5 * * * * ~/duckdns/duck.sh >/dev/null 2>&1") | crontab -
```

3. Set `VELOKV_DOMAIN=velokv-demo.duckdns.org` in `.env` and restart: `docker compose -f docker-compose.yml -f deploy/oracle/docker-compose.prod.yml up -d`.
4. Caddy requests a Let's Encrypt certificate automatically on the first request. Open:
   - `https://velokv-demo.duckdns.org/` - the VeloKV dashboard
   - `https://velokv-demo.duckdns.org/grafana/` - Grafana (anonymous read-only; admin password from `.env`)

gRPC (port 9091) is **not** exposed to the internet; it stays inside the Docker network. Use `docker compose run --rm cli ...` on the VM, or an SSH tunnel from your laptop.

## 4. Release images with GitHub Actions

`.github/workflows/release.yml` runs on every tag `v*`: it builds and tests, builds `velokv-server` and `velokv-dashboard` for `linux/amd64` and `linux/arm64`, and pushes them to `ghcr.io/<your-github-user>/`. GHCR is free for public images; no extra secret is needed for pushing (the workflow uses the built-in `GITHUB_TOKEN`).

```bash
git tag v1.0.0
git push origin v1.0.0
```

After the first run, open **GitHub → your profile → Packages**, open each package, and set **Package settings → Change visibility → Public** so the VM can pull without credentials. (Alternatively keep them private and run `docker login ghcr.io` on the VM with a personal access token that has only `read:packages`.)

## 5. Automatic deploy over SSH

1. Create a dedicated deploy key on your laptop (bash, or PowerShell on Windows - same command):

```bash
ssh-keygen -t ed25519 -f velokv-deploy -C "github-actions-deploy" -N ""
```

2. Authorize it on the VM: append the contents of `velokv-deploy.pub` to `~/.ssh/authorized_keys` of the `ubuntu` user.
3. In GitHub: **Settings → Secrets and variables → Actions**
   - Secret `DEPLOY_HOST` = the VM's public IP
   - Secret `DEPLOY_USER` = `ubuntu`
   - Secret `DEPLOY_SSH_KEY` = the full contents of the private key file `velokv-deploy`
   - Variable (Variables tab) `DEPLOY_ENABLED` = `true`
4. Delete the private key from your laptop once it is stored in GitHub.

From now on every pushed tag ends with the `deploy` job: it checks out the tag on the VM, pulls the new images and runs `docker compose up -d --no-build`.

## 6. Keep-alive

Oracle may reclaim Always Free instances that stay idle for 7 days. For Arm (A1) instances "idle" means that, over the week, the 95th percentile of CPU usage, network usage and memory usage are all below 20%. `deploy/oracle/keepalive.sh` runs 5 minutes of put/get traffic through the cluster every hour:

```bash
chmod +x ~/velokv/deploy/oracle/*.sh
(crontab -l 2>/dev/null; echo "0 * * * * $HOME/velokv/deploy/oracle/keepalive.sh >> $HOME/velokv-keepalive.log 2>&1") | crontab -
```

Increase `WORKERS` or `DURATION_SECONDS` in the cron line if the console's metrics still look idle. Upgrading the account to Pay As You Go also exempts instances from idle reclamation while Always Free resources stay free of charge; only do this if you understand the billing settings.

## 7. Nightly backups to a block volume

1. Console: **Block Storage → Block volumes → Create block volume** (50 GB is enough; Always Free includes 200 GB of block and boot volume storage in total). Attach it to the instance (**Attached block volumes → Attach**, type *Paravirtualized* is simplest).
2. On the VM, find, format and mount it (check the device name with `lsblk`; here `/dev/sdb`):

```bash
sudo mkfs.ext4 /dev/sdb
sudo mkdir -p /mnt/velokv-backup
echo '/dev/sdb /mnt/velokv-backup ext4 defaults,_netdev,nofail 0 2' | sudo tee -a /etc/fstab
sudo mount -a
sudo chown ubuntu:ubuntu /mnt/velokv-backup
```

3. Schedule the backup (keeps 7 days of `velokv-<node>-<date>.tar.gz` archives):

```bash
(crontab -l 2>/dev/null; echo "15 3 * * * $HOME/velokv/deploy/oracle/backup.sh >> $HOME/velokv-backup.log 2>&1") | crontab -
```

To restore one node: stop it (`docker compose stop velokv-1`), clear its volume, untar the archive into it, start it again. It recovers from its snapshot and log, and the other two replicas send it anything newer.

## Troubleshooting

| Symptom | Check |
|---|---|
| Browser cannot reach the domain | Both firewalls (security list **and** iptables) allow 80/443; DuckDNS points at the current public IP (`dig +short <domain>`). |
| Caddy logs certificate errors | Port 80 must be reachable from the internet for the Let's Encrypt HTTP challenge. |
| `docker compose pull` says "denied" | The GHCR packages are private: make them public or `docker login ghcr.io`. |
| A node keeps restarting | `docker compose logs velokv-1`; usually memory: set `JAVA_OPTS=-Xmx512m` for the nodes on small VMs. |
| Dashboard shows "shards with a leader: 0" | At least 2 of the 3 nodes must be up; `docker compose run --rm cli cluster status`. |
