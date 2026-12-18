# Redis High Availability Template for Railway

Self-healing Redis HA cluster with colocated Sentinel and automatic failover. Designed for Railway's single-click HA template.

## Features

- **3-node Redis cluster** with streaming replication
- **Automatic failover** in ~5–30 seconds via Sentinel majority vote
- **Colocated Sentinel** — no separate coordinator nodes
- **HAProxy entry point** with separate write and read endpoints
- **Hostname-based peer tracking** — survives Railway IP changes on redeploy
- **Split-brain write bound** — isolated master stops accepting writes when it loses quorum
- **AOF persistence** — prevents data wipe on master auto-restart

## Architecture

```
Application
    ↓
Redis HA (HAProxy)
    └─ :6379          → Current master only
    ↓
Redis Cluster
    ├─ Redis-1 (master)  ← Writes + Reads
    ├─ Redis-2 (replica) ← Reads + Failover ready
    └─ Redis-3 (replica) ← Reads + Failover ready
```

Each Redis node runs a colocated Sentinel on port 26379. HAProxy probes each node's `/role` health endpoint and routes writes only to the node reporting `role:master`.

## Services

| Service | Image | Role |
|---|---|---|
| Redis-1 | `redis-sentinel` | Root — initial master |
| Redis-2 | `redis-sentinel` | Replica |
| Redis-3 | `redis-sentinel` | Replica |
| Redis HA | `haproxy` | Edge — client entry point |

**Minimum 3 Redis nodes**: Sentinel requires a majority to authorize failover. A 2-node cluster split-brains on a symmetric partition; 3 nodes (quorum=2) tolerate 1 node loss.

## Connecting

Use `REDIS_URL` (writes) or `REDIS_PUBLIC_URL` (public TCP) from the **Redis HA** (HAProxy) service. Do not connect directly to individual Redis nodes.

### Connection lifetime

The edge holds idle connections open for 1 day by default (`HAPROXY_TIMEOUT_CLIENT` / `HAPROXY_TIMEOUT_SERVER` on the HAProxy service). A connection idle past that — no commands, no pub/sub messages — is closed with a clean FIN; any client with reconnect enabled recovers transparently. TCP keepalives are on (`option tcpka`), so dead peers are reaped well before the idle timeout; raise or lower the knobs if your workload needs it.

Client checklist (same as any Redis on Railway's private network):

- ioredis / node-redis: set `family: 0` (or `?family=0` on the URL) so DNS resolves the private network's IPv6.
- Enable TCP keepalive in the client (e.g. ioredis `keepAlive: 30000`) and a `commandTimeout` so a half-open socket fails fast instead of hanging.
- Expect failovers to drop in-flight connections: writes resume against the new master on reconnect, no client config change needed.

## Scaling

Scale from 2–5 replicas via the cluster overview. Sentinel uses gossip to discover new peers — the initial `SENTINEL_HOSTS` list bootstraps the cluster; scale-up nodes join automatically.

## Images

| Image | GHCR tag | Base |
|---|---|---|
| `redis-sentinel` | `ghcr.io/railwayapp-templates/redis-ha/redis-sentinel:<major.minor>` (every `X.Y` minor Docker Hub publishes a bare `X.Y` tag for, majors 7 and 8) | `redis:<major.minor>` (upstream's current Debian variant for that minor — never a pinned codename) |
| `redis-sentinel` | `ghcr.io/railwayapp-templates/redis-ha/redis-sentinel:7` / `:8` (floating — newest minor of the major) | `redis:<newest minor>` |
| `haproxy` | `ghcr.io/railwayapp-templates/redis-ha/haproxy:3.2-alpine` | `haproxy:3.2-alpine` |

Both images are thin wrappers on official upstream images. The Rust entrypoints handle config rendering, process management, and health serving.

Every `major.minor` tag is a real, continuously rebuilt build line (daily + on
every wrapper change), not a frozen alias: RDB streams are not
backward-readable across minors, so the platform's HA conversion pins a
converted service to its own minor, and that pin must keep receiving upstream
patch, base-image and wrapper updates for its whole life. The minor list is
discovered from Docker Hub on every run; `REDIS_SUPPORTED_MAJORS` in
`.github/workflows/build-and-push.yml` is the only policy knob.

### `redis-sentinel` (`redis-wrapper`)

- Renders `redis.conf` and `sentinel.conf` from env vars at startup
- Manages `redis-server` + `redis-sentinel` as supervised child processes
- Serves `/health` (liveness) and `/role` (master check; JSON body in the vocabulary shared with mongo-ha and mysql-ha — `{"role":"primary"}` on a 200; a replica's 503 carries its replication `state` (`connected`, `syncing`, `link-down`), `ready` (true only when `connected`), and `promotable`, `false` while its first full sync is outstanding; a local master the cluster does not confirm is `{"role":"fenced","state":"master","ready":false}`; fields that could not be read are absent, never guessed) on `HEALTH_PORT` (default 8080), plus `POST /switchover` (promote this node) — credential-gated once `HEALTH_API_PASSWORD` is set (see Health API auth). `/role` is 200 only on the node whose local Redis says `role:master` AND whose local Sentinel names it the primary; a Sentinel that names another node is a 503 at once. A Sentinel that gives **no** answer (stalled, in TILT, restarting) is not a demotion: for `ROLE_SENTINEL_GRACE_SECONDS` (default 60) after its last confirmation, and only while Redis still accepts writes under its own `min-replicas-to-write` fence, the node stays advertised with `"sentinel":"unreachable"` in the body — the fence is what protects a partitioned ex-primary, and a real demotion flips the local Redis to `role:slave` with no Sentinel answer needed. Before this, every Sentinel stall became a 503, HAProxy pulled the primary and reset every client connection on a Redis that was serving the whole time

### `haproxy` (`haproxy-entrypoint`)

- Renders `haproxy.cfg` from `REDIS_NODES` env var at startup
- Routes `:6379` to the backend reporting `role:master`
- Exposes HAProxy stats at `:8404/stats`
- Answers `GET :8404/primary` with 200 while the write backend has a server up and 503 while it has none: whether the cluster has a primary, as a client connecting through the proxy sees it

## Environment variables

Key variables on the Redis nodes (set on Redis-1, referenced by replicas):

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_PASSWORD` | `${{secret(64)}}` | Auth — applied to requirepass, masterauth, sentinel auth-pass, and (when Sentinel auth is on — see below) the Sentinel's own requirepass |
| `REDIS_MASTER_NAME` | `mymaster` | Sentinel master set name |
| `SENTINEL_QUORUM` | `2` | Seed for the odown quorum on first boot. At runtime each node keeps its own Sentinel's quorum at a strict majority of the Sentinels it actually knows (see Self-healing), so this only matters until gossip discovery settles |
| `SENTINEL_DOWN_AFTER_MS` | `5000` | MS before a node is considered down |
| `SENTINEL_FAILOVER_TIMEOUT_MS` | `30000` | Failover abort timeout |
| `REDIS_MIN_REPLICAS_TO_WRITE` | `1` | Master disables writes when fewer healthy replicas |
| `REDIS_MIN_REPLICAS_MAX_LAG` | `10` | Replica lag threshold (seconds) |
| `REDIS_APPENDONLY` | `yes` | AOF persistence (required — see notes) |
| `MAXMEMORY_MB` | 75% of the container memory limit | `maxmemory` ceiling, in MiB. The default leaves the remaining 25% for the BGSAVE/AOF-rewrite fork spike and for client buffers. The replication backlog (`REPL_BACKLOG_SIZE`, default `64mb`) lives **inside** the ceiling once replicas attach and is not evictable, so an explicit ceiling has to leave clear room above it |
| `MAXMEMORY_POLICY` | `noeviction` | Eviction policy stamped with the ceiling. Any policy redis-server accepts (`allkeys-lru`, `volatile-ttl`, …); an unrecognized value logs a warning and keeps `noeviction` rather than crash-looping the node. Set it on **every Redis node** — eviction follows the master role across failovers |
| `HEALTH_API_PASSWORD` | unset | Turns on HTTP Basic auth for the health server's mutating routes (`POST /switchover`); the GET probes stay open. Unset = open, the previous behavior. The Railway template sets it to the cluster's shared `REDIS_PASSWORD` on every Redis node (see Health API auth) |
| `HEALTH_API_USERNAME` | `railway` | Username the Basic credential is checked against |
| `ROLE_SENTINEL_GRACE_SECONDS` | `60` | How long `/role` keeps a Sentinel-confirmed primary advertised while its local Sentinel gives no answer, provided Redis still accepts writes under `min-replicas-to-write`. `0` fails closed on the first unanswered probe (the previous behavior) |
| `SENTINEL_AUTH` | `true` | Sentinel auth for new clusters, reusing `REDIS_PASSWORD` as the Sentinel password (see Sentinel auth). Set to the literal `false` to always generate an open (no-auth) `sentinel.conf` |
| `SENTINEL_AUTH_RETROFIT` | unset | Set to the literal `true` to close a preserved open `sentinel.conf` on this boot (see Sentinel auth). Ignored on a first boot, on a conf that already requires auth, and with `SENTINEL_AUTH=false` |
| `BOOT_ROLE_FROM_SENTINEL_STATE` | `true` | Take the boot role from Sentinel's own `sentinel.conf` instead of `REPLICA_OF`. Set to `false` to pin every boot to the deploy-time topology |
| `BOOT_ROLE_FROM_PEER_SENTINELS` | `true` | On a first boot (no local Sentinel state), ask the peer Sentinels in `SENTINEL_HOSTS` who the master currently is before trusting `REPLICA_OF`; a replica nobody answers waits for its primary's Redis before starting. Set to `false` to disable the query and the wait |
| `QUORUM_SYNC_DISABLED` | unset | Set to `1` to stop the watcher that keeps the local Sentinel's quorum at a majority of the known Sentinels |
| `SENTINEL_PRUNE_DISABLED` | unset | Set to `1` to stop the same watcher from forgetting (via `SENTINEL RESET`) peers that have been down past `SENTINEL_PRUNE_DWELL_SECONDS` (default 1800) |
| `LINK_HEAL_DISABLED` | unset | Set to `1` to stop the replication-link self-heal watcher |
| `PEER_HOST_PINS_DISABLED` | unset | Set to `1` to stop the watcher that keeps peer hostnames pinned in `/etc/hosts` so Sentinel never blocks on DNS (see Self-healing). `PEER_HOST_PINS_INTERVAL_SECONDS` (default 3) is the refresh period; `PEER_HOST_PINS_ABSENT_EXPIRY_SECONDS` (default 300) is how long a name the resolver says has no address keeps its last known one |
| `REPLICA_SYNC_GATE` | `true` | A replica booting with no loadable dataset is stamped `replica-priority 0` — Sentinel never promotes it — until its first full sync completes, when the wrapper lifts the priority back to `100`. Without it a master that dies mid-transfer is replaced by an EMPTY replica and the whole cluster, the returning master included, syncs the empty dataset from it. The gate is persisted as `.sync_gate_pending` on the volume, so a restart before the first sync completes boots gated too; `/role` reports such a node as `promotable:false`. Set to the literal `false` to boot every replica at the default priority |
| `REDIS_PORT` | `6379` | Port Redis listens on. On a standalone node without it, `REDIS_PORT_NUMBER` applies (see Bitnami variables) |
| `REDIS_PORT_NUMBER` | unset | Standalone only. The listener port when `REDIS_PORT` is not set; a value that is not a port from 1 to 65535, or that is `HEALTH_PORT`, logs a warning and keeps `6379` |
| `REDIS_EXTRA_FLAGS` | unset | Standalone only. Extra `redis-server` command-line flags, e.g. `--maxmemory-policy allkeys-lru --save 900 1`. They win over the generated `redis.conf`, except the directives the wrapper manages (see Bitnami variables) |
| `REDIS_DISABLE_COMMANDS` | unset | Standalone only. Comma-separated commands to remove for every client, e.g. `FLUSHDB,FLUSHALL` (each becomes `rename-command <name> ""`) |

### Bitnami variables

Services moved here from the Bitnami Redis image (`bitnami/redis`, `railwayapp/redis`) keep their variables, and three of them keep their meaning on a **standalone** node (`SENTINEL_ENABLED` unset): `REDIS_PORT_NUMBER`, `REDIS_EXTRA_FLAGS` and `REDIS_DISABLE_COMMANDS`. A service that sets none of them boots exactly as before: same `redis.conf`, same `redis-server <conf>` command line.

- **`REDIS_PORT_NUMBER`** is the listener port when `REDIS_PORT` is not set. `REDIS_PORT` is this image's own variable and keeps winning; Bitnami never read it. A `--port` in `REDIS_EXTRA_FLAGS` outranks `REDIS_PORT_NUMBER`, as the command line did on Bitnami. Whichever wins is the one port the health server and every watcher use.
- **`REDIS_EXTRA_FLAGS`** is split as Bitnami split it — the first line, on spaces and tabs, with no quoting — and passed to `redis-server` after the config file, so a flag wins over the generated `redis.conf` and over this image's own variable for the same directive (`--maxmemory-policy` over `MAXMEMORY_POLICY`).
- **`REDIS_DISABLE_COMMANDS`** is split on commas and blanks; each command is removed with `rename-command <name> ""`. That includes commands the wrapper and the platform use: with `CONFIG` disabled a password can only be rotated by editing `REDIS_PASSWORD` and redeploying, and a volume that still holds only an RDB keeps loading it without being moved to AOF.

Flags for directives the wrapper manages are taken out, with one warning naming them, and the other flags still apply:

| Refused in `REDIS_EXTRA_FLAGS` | Why |
|---|---|
| `bind`, `requirepass`, `user default ...` | The health server and the watchers reach Redis on `127.0.0.1` with `REDIS_PASSWORD`; the private network needs both address families |
| `dir`, `dbfilename`, `appendonly`, `appendfilename`, `appenddirname`, `include` | Which dataset a boot loads (AOF, or an RDB to adopt) is decided from the files in the data dir under their default names. A flag that flips AOF, renames a file or includes a file the wrapper never reads would make Redis load a different dataset. Use `DATA_DIR` for the directory |
| `replicaof`, `slaveof`, `masterauth`, `masteruser`, `replica-announce-ip`, `replica-announce-port` | Replication is Sentinel mode's |
| `daemonize`, `supervised`, `sentinel` | The wrapper supervises the process it spawned |

A value `redis-server` rejects never stops the database. `redis-server` exits at once over an unknown directive, a bad value or a command name it does not have; the wrapper sees it exit before it listens, logs which variable it is giving up, and starts it again without it — the commands without the flags, then the flags without the commands, then neither. Fix the variable and redeploy to apply it.

**`REDIS_AOF_ENABLED=no`** is not a setting here — this image always ends up with AOF on — but it is read once, on a standalone node's first boot on a volume. Bitnami ran such a service with `appendonly no`: it never loaded an `appendonlydir`, whatever an earlier configuration had left on the volume. On that first boot the wrapper therefore renames any `appendonlydir` it finds to `appendonlydir.abandoned-<unix ts>` and loads what a redeploy of the Bitnami image would have loaded: `dump.rdb` when there is one, nothing otherwise. After that the `appendonlydir` is this image's own.

The same variable is read once more, whatever the boot, when `redis-server` exits because it cannot load the `appendonlydir` (bad file format, a missing base file, a base written by a newer Redis) and `redis-check-aof` agrees the files are invalid. That happens on a volume where an earlier boot of this image already failed on those files and left its `redis.conf` behind, so the first-boot rule no longer applies. The wrapper renames the directory to `appendonlydir.unloadable-<unix ts>` and exits; the restart loads `dump.rdb` when there is one, nothing otherwise, as the Bitnami image did. Nothing is deleted. Without `REDIS_AOF_ENABLED=no` an unloadable `appendonlydir` is the service's own data and is left where it is.

In Sentinel mode all three are ignored, with a warning for each one that is set. Every node of a cluster has to run the same configuration, and only the node converted from a standalone service carries these variables: a flag applied there alone stops applying at the first failover, and a port moved there alone leaves the replicas and HAProxy pointing at the old one.

### Boot role

`REPLICA_OF` describes the topology at *deploy* time, so regenerating `redis.conf` from it alone re-imposes that topology on every restart — a promoted node would demote itself back onto the node it was promoted over, and a cold restart would recreate the pre-failover cluster wholesale.

Sentinel already records the current master on the same volume: it owns `sentinel.conf` after first boot and rewrites its `sentinel monitor` line after every failover. Each node reads that line at startup and boots into the role it names, falling back to `REPLICA_OF` when there is no readable local state (first boot, fresh volume). The decision is logged as a single `boot role:` line, which calls out an override of `REPLICA_OF` explicitly.

A node that was down for the whole failover never saw the switch, so its `sentinel.conf` still names itself and it comes back as a master — Sentinel demotes it within one failover timeout, as it does today.

A node with no local state at all — a scale-up addition, a replaced volume — asks the peer Sentinels in `SENTINEL_HOSTS` who the master currently is (`BOOT_ROLE_FROM_PEER_SENTINELS`) before falling back to `REPLICA_OF`. The env topology names whoever was master when the template was stamped; a cluster that failed over since would otherwise receive the new node as an invisible chained sub-replica of a demoted ex-master. The answer is only ever used as a replication target: a peer answer naming the booting node itself (the incumbent master coming back on a wiped volume) is refused, because self-promoting an empty dataset would make every data-bearing replica full-sync from it. On a fresh deploy nobody answers that query yet: the primary boots off the env topology, and a replica that started before it waits until the primary's Redis answers, re-asking the peers meanwhile. Every Sentinel of a new cluster therefore starts after its primary did, and a replica never announces a primary that has not run.

## Sentinel auth

New clusters get Sentinel client auth automatically: the first boot that generates `sentinel.conf` writes `requirepass` / `sentinel sentinel-pass` set to the cluster's existing shared `REDIS_PASSWORD` — nothing extra is stamped by the platform. This closes off unauthenticated `SENTINEL SET/RESET/FAILOVER/REMOVE` on port 26379.

`requirepass` on a Sentinel can only land before Sentinel first starts (`SENTINEL CONFIG SET requirepass` is refused at runtime, and the wrapper preserves `sentinel.conf` after first boot), and Sentinels vote for failovers over the same authenticated port — so a cluster mixing authed and open Sentinels cannot exchange votes. To never create that split, a first boot probes the peers it is joining with a credential-less PING and matches their posture:

- No peer answers → a genuinely fresh cluster → **auth on** (the default-on win).
- Peers refuse with `NOAUTH` → the cluster is already authed → **auth on**, matching.
- Any peer answers openly → the cluster runs without auth → **auth off**, matching — a scale-up onto an existing unauthenticated cluster stays unauthenticated.

Existing unauthenticated clusters therefore keep working unchanged, restarts and scale-ups included, and a plain rolling restart never converges to auth. `SENTINEL_AUTH=false` is the kill switch: it forces an open first boot regardless of what the peers say.

An open cluster is closed one node at a time by restarting each node with `SENTINEL_AUTH_RETROFIT=true`. On that boot the node first tells every peer Sentinel that is still open to present the password (`SENTINEL CONFIG SET sentinel-pass`, which the peer persists), then adds `requirepass`, `sentinel sentinel-pass` and the default user's password to its own preserved conf and starts closed. Open and closed Sentinels exchange votes as long as every one of them presents the password: a closed one requires it and an open one ignores the `AUTH` it is sent. If any peer does not answer, the node leaves its conf alone and stays open until its next marked boot, so a closed Sentinel never sits next to an open one that presents nothing.

## Health API auth

Each Redis node's health server (`HEALTH_PORT`, default 8080) has two probe routes and one action: `GET /health`, `GET /role`, and `POST /switchover`, which promotes the node that receives it. The action is reachable by anything on the private network, so it is gated by the cluster's own secret.

With `HEALTH_API_PASSWORD` set, `POST /switchover` requires `Authorization: Basic base64(HEALTH_API_USERNAME:HEALTH_API_PASSWORD)` (username default `railway`). A request without a credential, with a malformed one, or with the wrong username or password is answered `401` with `WWW-Authenticate: Basic realm="railway-ha"` and the body `{"status":"unauthorized"}`; the wrapper logs one line naming the route and never the header. Both halves of the credential are compared in constant time. `GET /health` and `GET /role` never require a credential — HAProxy's routing checks depend on them.

With the variable unset the health server is open, exactly as before. The Railway template sets `HEALTH_API_PASSWORD` to the cluster's shared `REDIS_PASSWORD` on every Redis node, so new clusters enforce from their first boot; an existing cluster starts enforcing once the variable is set on its Redis nodes and they redeploy. Callers can send the credential unconditionally — a node that does not enforce ignores it — which is what makes that rollout safe in either order.

## Self-healing

Beyond boot-time role resolution, three watchers run on every Sentinel-managed node:

- **peer-pins** keeps every peer hostname this node talks to (`SENTINEL_HOSTS`, the replication source, its own private domain, plus every master, replica and peer Sentinel the local Sentinel reports) in `/etc/hosts`, refreshed every `PEER_HOST_PINS_INTERVAL_SECONDS` (default 3). Sentinel resolves peer names on its main thread with no deadline — on every hello a peer publishes, every INFO refresh and every reconnect — so one stalled resolver query froze it for 10–30s: it entered TILT, stopped answering the health server, `/role` went 503 and HAProxy reset every client connection on a primary that was perfectly healthy. With the names in `/etc/hosts` (`hosts: files dns`) that lookup never touches the network. A pin is a cache, not a fixed address: a new address from the resolver replaces it within one interval; a resolver that gives **no** answer (timeout, SERVFAIL) leaves the last known address in place, which is the point; a resolver that says the name has **no** address (NXDOMAIN — a redeploy in progress, or a removed peer) is held for `PEER_HOST_PINS_ABSENT_EXPIRY_SECONDS` (default 300) of continuous absence and then dropped, so the name resolves through DNS again. The pins live in one marked block at the end of the file; the platform's own lines are never touched. `PEER_HOST_PINS_DISABLED=1` turns the watcher off.

- **link-heal** repoints a replica whose replication link is durably broken (`REPLICAOF` reissued at Sentinel's answer), completes a promotion whose `REPLICAOF NO ONE` never landed, and — the case Sentinel structurally cannot fix — repoints a replica attached to the *wrong* master over a healthy link. Sentinel only learns replicas from the master's `INFO`, so a node chained behind a demoted ex-master is invisible to it forever; the watcher compares the replica's own attachment against `SENTINEL get-master-addr-by-name` and acts once the disagreement outlives `LINK_HEAL_WRONG_MASTER_DWELL_SECONDS` (default 300).
- **quorum-sync** keeps the local Sentinel's odown quorum at a strict majority of the Sentinels it actually gossips with (peers flagged `s_down` don't count, so scale-downs shrink it back). `sentinel.conf` otherwise freezes the first-boot quorum forever — after a 3→5 scale-up the original nodes would keep quorum 2 while the new ones write 3. Quorum only gates odown; failover authorization always needs a majority of all known Sentinels, so a transiently low value cannot enable a unilateral failover.

  The same watcher also prunes dead peers from that failover-authorization denominator: Sentinel never forgets a removed node on its own, so after a scale-down the leftover `s_down` entries permanently raise the majority a failover election needs. A peer continuously down past `SENTINEL_PRUNE_DWELL_SECONDS` (default 30 min) triggers a local `SENTINEL RESET` — only while the master reads healthy from that node (never mid-incident), and at most once per `SENTINEL_PRUNE_BACKOFF_SECONDS` (default 1 h). The reset briefly clears the local replica/peer view, which re-populates from the master's INFO and hello gossip within seconds.

## Development

### Prerequisites

- Rust (stable)
- Docker + Docker Buildx

### Build locally

```bash
# Build redis-sentinel
docker build -f redis-sentinel/Dockerfile -t redis-sentinel:local .

# Build haproxy
docker build -f haproxy/Dockerfile -t redis-ha-haproxy:local .
```

### Publish

CI publishes on every push to `main` that touches a component. No image carries a floating `:latest` tag — every published tag is pinned to a Redis/HAProxy version, distro, or commit SHA, so a pull always names an exact build. To add a new Redis major version, add it to the `redis_major` matrix in `.github/workflows/build-and-push.yml`. To bump HAProxy, update `HAPROXY_VERSION`.
