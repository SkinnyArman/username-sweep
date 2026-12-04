#!/usr/bin/env bash
# Provision sweep on Google Cloud and deploy both roles:
#   deploy/gcp.sh            # shows the plan + cost, asks before creating anything
#   deploy/gcp.sh -y         # no prompt
#   DEPLOY_ROLES=scout deploy/gcp.sh -y   # deploy only some roles
#
# Creates (if missing): a dual-stack VPC + subnet (IPv6), SSH firewall rule, a Cloud
# Storage bucket, and two VMs (sweep-hunter, sweep-scout) with an external IPv6 /96 each.
# Then runs deploy.sh for each role. Re-running only deploys (nothing is recreated).
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=${PROJECT:-$(gcloud config get-value project 2>/dev/null)}
REGION=${REGION:-europe-west4}       # Netherlands: next to Telegram's Amsterdam DC
ZONE=${ZONE:-europe-west4-a}
TYPE=${TYPE:-e2-medium}
BUCKET=${BUCKET:-sweep-${PROJECT}}
VMS=(sweep-hunter sweep-scout)
SSH_USER=sweepadmin
KEY_FILE=$(ls ~/.ssh/id_ed25519.pub ~/.ssh/id_rsa.pub 2>/dev/null | head -1 || true)

[ -n "$PROJECT" ] || { echo "no project: run gcloud config set project YOUR_PROJECT_ID"; exit 1; }
[ -n "$KEY_FILE" ] || { echo "no SSH public key: run ssh-keygen -t ed25519"; exit 1; }

cat <<EOF
Plan (project $PROJECT, $ZONE):
  network  sweep-net / sweep-sub (IPv4 + external IPv6), firewall: SSH only
  bucket   gs://$BUCKET
  VMs      ${VMS[*]}  ($TYPE, Ubuntu 24.04, 20 GB disk, IPv6 /96 each)
Estimated cost: ~\$33/month per VM (machine + disk + IPv4) => ~\$66/month, ~\$200 per 90 days.
EOF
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
g compute networks subnets describe sweep-sub --region "$REGION" >/dev/null 2>&1 ||
  g compute networks subnets create sweep-sub --network sweep-net --region "$REGION" \
    --range 10.42.0.0/24 --stack-type IPV4_IPV6 --ipv6-access-type EXTERNAL
g compute firewall-rules describe sweep-ssh >/dev/null 2>&1 ||
  g compute firewall-rules create sweep-ssh --network sweep-net --allow tcp:22 --source-ranges 0.0.0.0/0
g compute firewall-rules describe sweep-ssh6 >/dev/null 2>&1 ||
  g compute firewall-rules create sweep-ssh6 --network sweep-net --allow tcp:22 --source-ranges ::/0

echo "==> bucket"
gcloud storage buckets describe "gs://$BUCKET" --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$BUCKET" --project "$PROJECT" --location "$REGION" --uniform-bucket-level-access

echo "==> VMs"
for vm in "${VMS[@]}"; do
  g compute instances describe "$vm" --zone "$ZONE" >/dev/null 2>&1 ||
    g compute instances create "$vm" --zone "$ZONE" --machine-type "$TYPE" \
      --subnet sweep-sub --stack-type IPV4_IPV6 --ipv6-network-tier PREMIUM \
      --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud \
      --boot-disk-size 20GB --boot-disk-type pd-balanced \
      --scopes https://www.googleapis.com/auth/devstorage.read_write,https://www.googleapis.com/auth/logging.write \
      --metadata "ssh-keys=$SSH_USER:$(cat "$KEY_FILE")"
done

ip_of() { g compute instances describe "$1" --zone "$ZONE" --format='get(networkInterfaces[0].accessConfigs[0].natIP)'; }
for vm in "${VMS[@]}"; do
  ip=$(ip_of "$vm")
  echo -n "    waiting for SSH on $vm ($ip)"
  for _ in $(seq 1 30); do
    ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 "$SSH_USER@$ip" true 2>/dev/null && break
    echo -n "."; sleep 5
  done
  echo
done

echo "==> deploy (${DEPLOY_ROLES:-scout hunter})"
for role in ${DEPLOY_ROLES:-scout hunter}; do
  SWEEP_BUCKET=$BUCKET deploy/deploy.sh "$SSH_USER@$(ip_of sweep-$role)" "$role"
done

cat <<EOF

done. hunter: $SSH_USER@$(ip_of sweep-hunter)   scout: $SSH_USER@$(ip_of sweep-scout)   bucket: gs://$BUCKET
stop everything (keeps disks):  gcloud compute instances stop ${VMS[*]} --zone $ZONE
EOF
