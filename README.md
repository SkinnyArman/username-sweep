# username-sweep

A small distributed system that watches ~190,000 Telegram usernames that someone already
holds, notices the moment one is released, verifies it with Telegram, and claims it
onto a channel the operator owns, all within the platform's rate limits.

It's written in Go with no frameworks. It runs on a handful of small Google Cloud VMs
that coordinate through a Cloud Storage bucket, and reports to its operator through a
Telegram bot.

```
                       ┌──────────────┐  watchlist.txt   ┌──────────────────────┐
  word lists ─────────▶│    scout     │ ───────────────▶ │  Cloud Storage bucket│
  (dictionaries,       │ classify +   │                  │  watchlist, handoff/,│
   curated names)      │ rank         │                  │  checker heartbeats  │
                       └──────────────┘                  └──────────────────────┘
                                                            ▲   │        ▲   │
                                    handoff/<name> + heartbeat   │        │   │ watchlist
                       ┌──────────────┐ ─────────────────────┘   │        │   ▼
                       │  checker 1   │  warm + cold names,       │   ┌──────────────┐
                       │  (shard 1/2) │  own IPv6 range           │   │    hunter    │──▶ Telegram API
                       └──────────────┘                           │   │ hot names,   │    (verify + claim,
                       ┌──────────────┐                           │   │ verifies     │     3 accounts)
                       │  checker 2   │ ──────────────────────────┘   │ handoffs     │──▶ bot alerts
                       │  (shard 2/2) │                               └──────────────┘
                       └──────────────┘
```

## How it works

1. **Find candidates.** The scout runs dictionaries, common words in several languages
   and hand-curated lists through a funnel. Fragment shows which names are collectibles
   (never claimable), and `t.me/<name>` shows whether a name is held. That leaves
   ~190k names that are held by someone and could be released one day.
2. **Rank them.** `internal/rank` scores each held name by *value* (length, word
   frequency, curated demand) × *drop likelihood*, a heuristic from public pages: channels
   with no posts in a year or two, small audiences, bare profiles with no photo or bio. The top 500 become `hot`, the next 5,000 `warm`, the rest `cold`.
3. **Watch.** The hunter re-checks hot names every few minutes; checker VMs split warm
   (every 2h) and cold (every ~20h) between them. A per-tier priority queue makes sure a
   due hot name never waits behind a cold backlog.
4. **Confirm, then verify.** A held name whose page turns empty is looked at twice more
   (new connection, new source address), then checked with Telegram's own
   `account.checkUsername`. Most "empty" pages are held by accounts with hidden profiles,
   so this order spares the scarce Telegram API budget.
5. **Claim.** A verified-free name is parked on a pre-made public channel with
   `channels.updateUsername`. Slots are managed across accounts: some are kept free for
   hot/warm names, and a cold claim is released when a hot one needs its slot.
6. **Report.** The bot sends only things the operator can act on: claims, verified free
   names, real health problems (at most every 12h), and one end-of-day summary.

## Problems worth reading about

**t.me throttles silently.** Above a certain rate, `t.me` doesn't return 429. It serves
the generic "nobody here" page instead of the profile. To a naive checker, every held
name suddenly looks free. At one point that produced 177k false "empty" results and
burned the Telegram budget on them. The fix (`internal/check`): whenever a page looks
empty, fetch a few canary channels that certainly exist. If those look empty too, the
result is a rate limit, not a drop, and the adaptive limiter backs off.

**Measuring the real limit.** `sweep ratetest` steps through request rates from a VM and
counts honest vs fake pages at each step. A fresh IPv6 /64 stays honest up to ~120
checks/min and is 39% fake at 300/min. A /96 inside an already-penalized /64 is
penalized too. So t.me judges whole ranges, and capacity comes from more *ranges*, not
more addresses. Each VM therefore gets its own subnet (its own /64), every role stays at
≤100 checks/min, and work is sharded across VMs instead of rate pushed up on one.

**Telegram's API budget is tiny.** `checkUsername` allows a few hundred calls per
account per day; going past that earns ~20h `FLOOD_WAIT`s. `accounts.go` spreads calls
across accounts with rolling 24h budgets, per-purpose priorities (fresh drop >
hidden-holder re-ask > background recheck), a minimum gap between calls, and flood-wait
tracking that survives restarts.

**One process per session.** Telegram sessions must never be used by two processes, so
only the hunter holds them. Checkers have no secrets at all: they write
`handoff/<name>` to the bucket, and the hunter verifies those every 30s. Checkers also
write heartbeats, and the hunter alerts if one goes quiet.

## Layout

| Path | What |
|---|---|
| `main.go`, `watchcmd.go`, `scout.go`, `rankcmd.go`, `verify.go` | CLI subcommands |
| `accounts.go` | Telegram account pool: budgets, priorities, flood waits, slot management |
| `handoff.go` | checker ↔ hunter handoff through the bucket, heartbeats, sharding |
| `internal/watch` | scheduler (per-tier priority queues), drop confirmation, adaptive rate, ops alerts, daily report |
| `internal/check` | t.me / Fragment checks, IPv6 source rotation, throttling canaries |
| `internal/tgx` | Telegram MTProto session (via [gotd/td](https://github.com/gotd/td)), holder channels, claiming |
| `internal/rank` | value × drop-likelihood scoring |
| `internal/gcs` | ~100-line Cloud Storage client using the VM's metadata-server token (no SDK) |
| `internal/notify` | bot alerts |
| `ratetest.go`, `iptest.go` | measurement tools run on the VMs |
| `deploy/` | `gcp.sh` provisions the whole layout; `deploy.sh` builds, uploads and starts one role under systemd |
| `scripts/` | candidate pool generators |

## Running it

Requires Go 1.27+ and a Telegram API ID/hash from my.telegram.org.

```sh
cp .env.example .env                       # API credentials + bot token
cp examples/targets.txt targets.txt        # your own target names
go build -o sweep . && go test ./...

./sweep classify                           # which targets are held / free / collectibles
./sweep login                              # interactive, in your own terminal
./sweep watch -every hot=10m,warm=2h       # watch + verify + auto-claim
```

On Google Cloud, `deploy/gcp.sh` shows the plan and cost, creates the network, bucket
and VMs, and deploys every role (~$65/month for all four VMs).

## Rules it keeps

- Stays under measured rate limits on both t.me and the Telegram API instead of probing
  past them; backs off on the first sign of throttling.
- Never targets real people's or companies' names. Telegram reclaims impersonation
  squats, and they aren't fair game anyway.
- Target lists and collected data stay private (`.gitignore`); the repo ships examples.
