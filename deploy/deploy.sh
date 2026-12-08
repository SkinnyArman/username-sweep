#!/usr/bin/env bash
# Deploy sweep to a VM:   deploy/deploy.sh USER@SERVER_IP [hunter|scout|checker] [SHARD]
#   hunter (default): watches hot names, owns the Telegram sessions, verifies + claims
#   scout:            nonstop classify/rank, publishes to the bucket (no Telegram session)
#   checker:          watches its SHARD (e.g. 1/2) of the warm + cold names on its own IP
#                     range and hands drops to the hunter via the bucket (no secrets at all)
# Set SWEEP_BUCKET (env or .env) to sync hunter <-> scout through Cloud Storage.
#
# Safe to re-run: rebuilds and replaces the binary, .env and service. Data files are
# only uploaded if the server doesn't have them yet, so the server's newer state
# (claims, holders, watch progress, classification log) is never overwritten.
#
# IMPORTANT: once the hunter runs on the server, don't run `./sweep watch/verify/claim`
# on your Mac with the same data/tg*.session — two clients on one session can get it revoked.
# Adding an account: put TG2_API_ID/TG2_API_HASH/TG2_PHONE in .env, `./sweep login -account 2`
# on your Mac (creates data/tg2.session), then re-run this script. Never use it locally again.
set -euo pipefail
cd "$(dirname "$0")/.."
export COPYFILE_DISABLE=1   # no macOS ._ files in the tarballs

HOST=${1:?usage: deploy/deploy.sh USER@SERVER_IP [hunter|scout|checker] [SHARD]}
ROLE=${2:-hunter}
SHARD=${3:-1/1}
case $ROLE in hunter | checker) UNIT=sweep ;; scout) UNIT=sweep-scout ;; *) echo "role must be hunter, scout or checker"; exit 1 ;; esac
SSH="ssh -o StrictHostKeyChecking=accept-new $HOST"
S=""; [ "${HOST%%@*}" = root ] || S="sudo"   # non-root logins (Google Cloud) need sudo
BUCKET=${SWEEP_BUCKET:-$(sed -n 's/^SWEEP_BUCKET=//p' .env 2>/dev/null || true)}

echo "==> [$ROLE] server setup"
SETUP_OUT=$($SSH "$S bash -s" < deploy/setup.sh)
PREFIX=$(sed -n 's/^SETUP_IPV6_PREFIX=//p' <<<"$SETUP_OUT")
echo "    IPv6 block: ${PREFIX:-none found (rotation off)}"

echo "==> build"
case $($SSH uname -m) in
  x86_64) ARCH=amd64 ;;
  aarch64 | arm64) ARCH=arm64 ;;
  *) echo "unsupported arch"; exit 1 ;;
esac
mkdir -p build
GOOS=linux GOARCH=$ARCH CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o build/sweep-linux .

echo "==> stage"
STAGE=$(mktemp -d); DATA=$(mktemp -d)
trap 'rm -rf "$STAGE" "$DATA"' EXIT
cp build/sweep-linux "$STAGE/sweep"
cp "deploy/$UNIT.service" "$STAGE/$UNIT.service"

# .env: secrets the role needs + server-specific settings.
if [ "$ROLE" = scout ]; then
  grep -E '^(TG_BOT_TOKEN|TG_CHAT_ID)=' .env > "$STAGE/.env" || true   # alerts only, no Telegram login
elif [ "$ROLE" = checker ]; then
  : > "$STAGE/.env"   # no secrets: the hunter reports on checkers
else
  grep -vE '^(SWEEP_IPV6_PREFIX|SWEEP_BUCKET)=' .env > "$STAGE/.env" || true
fi
[ -n "$PREFIX" ] && echo "SWEEP_IPV6_PREFIX=$PREFIX" >> "$STAGE/.env"
[ -n "$BUCKET" ] && echo "SWEEP_BUCKET=$BUCKET" >> "$STAGE/.env"
# t.me answers one IPv6 range honestly up to ~120 checks/min (measured with `sweep ratetest`),
# so every role stays at or below 100/min. The hunter watches only hot names and verifies
# what the checkers hand over; the checkers split warm + cold between them.
if [ "$ROLE" = checker ]; then
  echo "SWEEP_WATCH_ARGS=-handoff -tiers warm,cold -shard $SHARD -every warm=2h,cold=20h -per-min 60 -max-per-min 100 -c 16" >> "$STAGE/.env"
fi
if [ "$ROLE" = hunter ] && ! grep -q '^SWEEP_WATCH_ARGS=' "$STAGE/.env"; then
  if [ -n "$PREFIX" ]; then
    echo 'SWEEP_WATCH_ARGS=-take-handoffs -every hot=6m,warm=off,cold=off -per-min 60 -max-per-min 100 -c 16 -max-tg-per-hour 20 -tg-per-day 120 -recheck-every 30m' >> "$STAGE/.env"
  else
    echo 'SWEEP_WATCH_ARGS=-per-min 20 -max-per-min 40 -c 4 -max-tg-per-hour 30' >> "$STAGE/.env"
  fi
fi
if [ "$ROLE" = scout ] && ! grep -q '^SWEEP_SCOUT_ARGS=' "$STAGE/.env"; then
  if [ -n "$PREFIX" ]; then
    echo 'SWEEP_SCOUT_ARGS=-per-min 60 -max-per-min 100 -c 16' >> "$STAGE/.env"
  else
    echo 'SWEEP_SCOUT_ARGS=-per-min 20 -max-per-min 40 -c 4' >> "$STAGE/.env"
  fi
fi

# Data (uploaded only if missing on the server).
mkdir -p "$DATA/data/pool" "$DATA/data/scout"
cp targets.txt "$DATA/" 2>/dev/null || true
cp data/pool/targets.txt data/pool/meta.tsv "$DATA/data/pool/" 2>/dev/null || true
cp data/freq.tsv "$DATA/data/" 2>/dev/null || true
if [ "$ROLE" = hunter ]; then
  for f in huntable.txt unhuntable.txt watchlist.txt ranked.tsv verified.tsv state.json claimed.txt profiles.json recheck.json; do
    [ -f "data/$f" ] && cp "data/$f" "$DATA/data/"
  done
  # Every Telegram account: tg.session (TG_*), tg2.session (TG2_*), ... and their holders.
  for f in data/tg*.session data/holders*.json; do
    [ -f "$f" ] && cp "$f" "$DATA/data/"
  done
  cp data/pool/huntable.txt data/pool/unhuntable.txt "$DATA/data/pool/" 2>/dev/null || true
elif [ "$ROLE" = scout ]; then
  # Candidate pools are generated (scripts/build_*pool.py), not server state: always replace.
  mkdir -p "$STAGE/data/scout"
  cp data/scout/pool-*.txt data/scout/pool-meta*.tsv "$STAGE/data/scout/"
  cp data/profiles.json "$DATA/data/" 2>/dev/null || true   # warm rank cache
fi

echo "==> upload"
$SSH "$S systemctl stop $UNIT 2>/dev/null || true"
tar --no-xattrs -C "$STAGE" -czf - . | $SSH "$S mkdir -p /opt/sweep && $S tar -C /opt/sweep -xzf - && $S mv /opt/sweep/$UNIT.service /etc/systemd/system/$UNIT.service && $S chown root:root /etc/systemd/system/$UNIT.service"
tar --no-xattrs -C "$DATA" -czf - . | $SSH "$S tar -C /opt/sweep --skip-old-files -xzf -"
$SSH "$S chown -R sweep:sweep /opt/sweep && $S chmod 600 /opt/sweep/.env; $S sh -c 'chmod 600 /opt/sweep/data/tg*.session' 2>/dev/null; $S chmod 755 /opt/sweep/sweep"

echo "==> start"
$SSH "$S systemctl daemon-reload && $S systemctl enable --now $UNIT && sleep 4 && $S systemctl --no-pager --lines=8 status $UNIT"

cat <<EOF

[$ROLE] deployed. useful commands:
  live log:    ssh $HOST $S journalctl -u $UNIT -f
  rotation:    ssh $HOST "cd /opt/sweep && sudo -u sweep ./sweep iptest"
  restart:     ssh $HOST $S systemctl restart $UNIT
EOF
[ "$ROLE" = hunter ] && echo "  live stats:  ssh $HOST $S cat /opt/sweep/data/stats.txt"
true
