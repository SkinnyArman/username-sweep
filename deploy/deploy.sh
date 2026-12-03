#!/usr/bin/env bash
# Deploy sweep to a VPS:   deploy/deploy.sh root@SERVER_IP
# Safe to re-run: rebuilds, uploads the binary + state, restarts the service.
#
# IMPORTANT: after deploying, don't run `./sweep watch/verify/claim` on your Mac with the
# same data/tg.session — two clients on one Telegram session can get it revoked.
set -euo pipefail
cd "$(dirname "$0")/.."

HOST=${1:?usage: deploy/deploy.sh root@SERVER_IP}
SSH="ssh -o StrictHostKeyChecking=accept-new $HOST"
# Non-root logins (e.g. Google Cloud) need sudo on the server.
S=""; [ "${HOST%%@*}" = root ] || S="sudo"

echo "==> server setup"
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

echo "==> upload"
STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/data"
cp build/sweep-linux "$STAGE/sweep"
cp targets.txt "$STAGE/"
# .env: local secrets + the server's IPv6 block for rotation.
grep -v '^SWEEP_IPV6_PREFIX=' .env > "$STAGE/.env" || true
[ -n "$PREFIX" ] && echo "SWEEP_IPV6_PREFIX=$PREFIX" >> "$STAGE/.env"
# Server speed profile (override by putting SWEEP_WATCH_ARGS in your local .env).
if ! grep -q '^SWEEP_WATCH_ARGS=' "$STAGE/.env"; then
  if [ -n "$PREFIX" ]; then   # IPv6 rotation: start at 120/min, let it climb to 1200/min
    echo 'SWEEP_WATCH_ARGS=-per-min 120 -max-per-min 1200 -c 32 -every hot=30s,warm=10m,cold=2h -max-tg-per-hour 30 -recheck-every 10s' >> "$STAGE/.env"
  else                        # single IP: stay polite
    echo 'SWEEP_WATCH_ARGS=-per-min 20 -max-per-min 40 -c 4 -max-tg-per-hour 30' >> "$STAGE/.env"
  fi
fi
for f in huntable.txt unhuntable.txt watchlist.txt ranked.tsv verified.tsv state.json holders.json claimed.txt profiles.json freq.tsv recheck.json tg.session; do
  [ -f "data/$f" ] && cp "data/$f" "$STAGE/data/"
done
[ -d data/pool ] && mkdir -p "$STAGE/data/pool" && cp data/pool/*.txt data/pool/*.tsv "$STAGE/data/pool/" 2>/dev/null || true

$SSH "$S systemctl stop sweep 2>/dev/null || true"
tar -C "$STAGE" -czf - . | $SSH "$S tar -C /opt/sweep -xzf - && $S chown -R sweep:sweep /opt/sweep && $S chmod 600 /opt/sweep/.env /opt/sweep/data/tg.session; $S chmod 755 /opt/sweep/sweep"
scp -q deploy/sweep.service "$HOST:/tmp/sweep.service"
$SSH "$S mv /tmp/sweep.service /etc/systemd/system/sweep.service && $S chown root:root /etc/systemd/system/sweep.service"

echo "==> start"
$SSH "$S systemctl daemon-reload && $S systemctl enable --now sweep && sleep 4 && $S systemctl --no-pager --lines=8 status sweep"

cat <<EOF

deployed. useful commands:
  live log:    ssh $HOST $S journalctl -u sweep -f
  live stats:  ssh $HOST $S cat /opt/sweep/data/stats.txt
  restart:     ssh $HOST $S systemctl restart sweep
EOF
