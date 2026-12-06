#!/usr/bin/env bash
# One-time server setup. Runs ON the VPS as root (deploy.sh pipes it over ssh).
# Creates the sweep user, firewall, and detects the IPv6 /64 for source-IP rotation.
set -euo pipefail

id sweep >/dev/null 2>&1 || useradd --system --home /opt/sweep --shell /usr/sbin/nologin sweep
mkdir -p /opt/sweep/data
chown -R sweep:sweep /opt/sweep

export DEBIAN_FRONTEND=noninteractive
command -v ufw >/dev/null || (apt-get update -qq && apt-get install -y -qq ufw >/dev/null)
ufw allow OpenSSH >/dev/null
ufw --force enable >/dev/null

# Allow binding to addresses not configured on an interface (needed for rotation).
echo 'net.ipv6.ip_nonlocal_bind = 1' > /etc/sysctl.d/99-sweep.conf
sysctl -q -p /etc/sysctl.d/99-sweep.conf

# Detect the server's global IPv6 /64 (Hetzner etc. route a whole /64 to each server).
# Google Cloud gives each VM a /96 (address shows up as /128); Hetzner & co. route a /64.
addr=$(ip -6 addr show scope global | awk '/inet6/{print $2; exit}')
plen=64
if curl -s -m 2 -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/ >/dev/null 2>&1; then
  plen=96
fi
prefix=""
if [ -n "$addr" ]; then
  prefix=$(python3 -c "import ipaddress,sys; i=ipaddress.ip_interface(sys.argv[1]); p=int(sys.argv[2]); print(i.network if i.network.prefixlen<=p else ipaddress.ip_network(f'{i.ip}/{p}',strict=False))" "$addr" "$plen")
fi
# Let processes send from any address in the block now (the services also do this on
# every start, since the route doesn't survive a reboot).
[ -n "$prefix" ] && ip -6 route replace local "$prefix" dev lo
echo "SETUP_IPV6_PREFIX=${prefix}"
