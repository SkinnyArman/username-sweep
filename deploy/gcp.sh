#!/usr/bin/env bash
# Provision sweep on Google Cloud and deploy every role:
#   deploy/gcp.sh            # shows the plan + cost, asks before creating anything
#   deploy/gcp.sh -y         # no prompt
#   DEPLOY_ROLES="scout checker" deploy/gcp.sh -y   # deploy only some roles
#
# t.me throttles per IPv6 range (~120 checks/min each), so every VM gets its own subnet
# (= its own /64) and the checkers sit in other regions (other address blocks too):
#
#   VM               role      region        subnet           type      watches
#   sweep-hunter     hunter    europe-west4  sweep-sub        e2-small  hot names; owns the Telegram accounts
#   sweep-scout      scout     europe-west4  sweep-sub-scout  e2-small  classifies + ranks, publishes the watchlist
#   sweep-checker-1  checker   europe-west3  sweep-sub-fra    e2-micro  warm + cold, shard 1/2
#   sweep-checker-2  checker   europe-west1  sweep-sub-bel    e2-micro  warm + cold, shard 2/2
#
# Creates what's missing (VPC, subnets, SSH firewall, bucket, VMs), then runs deploy.sh
# for each. Re-running only deploys: existing VMs are not moved or resized.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
BUCKET=${BUCKET:-sweep-${PROJECT}}
SSH_USER=sweepadmin
KEY_FILE=$(ls ~/.ssh/id_ed25519.pub ~/.ssh/id_rsa.pub 2>/dev/null | head -1 || true)
#      name            role     zone            subnet          ipv4 range    type      shard
LAYOUT="sweep-hunter    hunter   europe-west4-a  sweep-sub       10.42.0.0/24  e2-small  -
sweep-scout     scout    europe-west4-a  sweep-sub-scout 10.42.1.0/24  e2-small  -
sweep-checker-1 checker  europe-west3-a  sweep-sub-fra   10.43.0.0/24  e2-micro  1/2
sweep-checker-2 checker  europe-west1-b  sweep-sub-bel   10.44.0.0/24  e2-micro  2/2"

[ -n "$PROJECT" ] || { echo "no project: run gcloud config set project YOUR_PROJECT_ID"; exit 1; }
[ -n "$KEY_FILE" ] || { echo "no SSH public key: run ssh-keygen -t ed25519"; exit 1; }

echo "Plan (project $PROJECT, bucket gs://$BUCKET):"
echo "$LAYOUT" | sed 's/^/  /'
echo 'Estimated cost: e2-small ~$20/month, e2-micro ~$12/month (machine + 20 GB disk + IPv4)'
echo '=> ~$65/month for all four.'
if [ "${1:-}" != "-y" ]; then
  read -r -p "Create/update these resources? [y/N] " ok
  [ "$ok" = y ] || { echo "aborted"; exit 1; }
fi

g() { gcloud --project "$PROJECT" --quiet "$@"; }

echo "==> APIs"
g services enable compute.googleapis.com storage.googleapis.com

echo "==> network"
g compute networks describe sweep-net >/dev/null 2>&1 ||
  g compute networks create sweep-net --subnet-mode=custom
while read -r vm role zone subnet range type shard; do
  region=${zone%-*}
  g compute networks subnets describe "$subnet" --region "$region" >/dev/null 2>&1 ||
    g compute networks subnets create "$subnet" --network sweep-net --region "$region" \
      --range "$range" --stack-type IPV4_IPV6 --ipv6-access-type EXTERNAL
done <<<"$LAYOUT"
for rule in "sweep-ssh 0.0.0.0/0" "sweep-ssh6 ::/0"; do
  set -- $rule
  g compute firewall-rules describe "$1" >/dev/null 2>&1 ||
    g compute firewall-rules create "$1" --network sweep-net --allow tcp:22 --source-ranges "$2" >/dev/null 2>&1 ||
    echo "    warning: couldn't check or create firewall rule $1 (fine if SSH to the VMs works)"
done

echo "==> bucket"
gcloud storage buckets describe "gs://$BUCKET" --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$BUCKET" --project "$PROJECT" --location "$REGION" --uniform-bucket-level-access

echo "==> VMs"
while read -r vm role zone subnet range type shard; do
  g compute instances describe "$vm" --zone "$zone" >/dev/null 2>&1 ||
    g compute instances create "$vm" --zone "$zone" --machine-type "$type" \
      --subnet "$subnet" --stack-type IPV4_IPV6 --ipv6-network-tier PREMIUM \
      --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud \
      --boot-disk-size 20GB --boot-disk-type pd-balanced \
      --scopes https://www.googleapis.com/auth/devstorage.read_write,https://www.googleapis.com/auth/logging.write \
      --metadata "ssh-keys=$SSH_USER:$(cat "$KEY_FILE")"
done <<<"$LAYOUT"

ip_of() { g compute instances describe "$1" --zone "$2" --format='get(networkInterfaces[0].accessConfigs[0].natIP)'; }
echo "==> deploy (${DEPLOY_ROLES:-scout checker hunter})"
for want in ${DEPLOY_ROLES:-scout checker hunter}; do
  while read -r vm role zone subnet range type shard; do
    [ "$role" = "$want" ] || continue
    ip=$(ip_of "$vm" "$zone")
    echo -n "    waiting for SSH on $vm ($ip)"
    for _ in $(seq 1 30); do
      ssh -n -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 "$SSH_USER@$ip" true 2>/dev/null && break
      echo -n "."; sleep 5
    done
    echo
    [ "$shard" = - ] && shard=1/1
    SWEEP_BUCKET=$BUCKET deploy/deploy.sh "$SSH_USER@$ip" "$role" "$shard" </dev/null
  done <<<"$LAYOUT"
done
echo "done. stop a VM (keeps its disk): gcloud compute instances stop VM --zone ZONE"
