# Operations

How the LMB venue is run: the local copy on a laptop, the production shape, monitoring, runbooks,
capacity planning, and how to test latency and correctness under failure. The contract is
`docs/ARCHITECTURE.md`; this file never overrides it.

> **Status (2026-11-16).** The scripts and manifests were written while the service modules were being
> implemented. What has been verified, and how, is listed in [section 9](#9-what-is-verified-and-what-is-not).
> Metric names and some configuration keys still need reconciling with the module docs; they are kept in
> one place each (`deploy/monitoring/metric-names.env`, `deploy/local/full.env`).

## Contents
1. [Local system](#1-local-system)
2. [Production shape](#2-production-shape)
3. [Monitoring and SLOs](#3-monitoring-and-slos)
4. [Runbooks](#4-runbooks): [start of day](#41-start-of-day), [end of day](#42-end-of-day),
   [rolling restart](#43-rolling-restart--release-of-a-shard), [failover](#44-leader-failover-and-leader-placement),
   [dead member](#45-replacing-a-dead-member), [halt](#46-halting-a-symbol-or-the-market),
   [cutover](#47-hot-symbol-cutover-moving-a-symbol-to-another-shard), [teams and keys](#48-teams-members-and-keys),
   [calendar](#49-trading-calendar-yearly-holidays-and-missed-days), [after a lost day](#410-after-a-lost-day),
   [S3 archive](#411-s3-archive), [trade files](#412-trade-files)
5. [DR activation and the honest RPO](#5-dr-activation-and-the-honest-rpo)
6. [Capacity planning](#6-capacity-planning)
7. [Testing latency and correctness under failure](#7-testing-latency-and-correctness-under-failure)
8. [Files](#8-files)
9. [What is verified and what is not](#9-what-is-verified-and-what-is-not)
10. [Contract change requests and open items](#10-contract-change-requests-and-open-items)

---

## 1. Local system

### 1.1 Quick start

```bash
./mvnw -DskipTests install          # builds every module and dist/target/lmb/lib
scripts/local-up.sh                  # 2 shards x 2 members and everything else, ~30-60 s
scripts/local-status.sh --leaders    # what runs, RSS, who leads each shard
scripts/local-logs.sh gateway-0 -f   # one log; 'node-*' -f follows several, prefixed
scripts/local-down.sh                # stop (data kept; --wipe deletes data/local)
```

No Docker is needed. Every process is `scripts/lmb-run <main-class>` from the distribution, started
detached, with its log in `data/local/logs/<name>.log` and pid in `data/local/pids/<name>.pid`.

| Tier (start order) | Processes (default profile) | Ready when |
|---|---|---|
| nodes | `node-<shard>-<member>`: 2 x 2 `ClusterNodeMain` | `LMB_READY cluster-node S-M`, then a leader per shard |
| controlplane | `controlplane-0/1` | `LMB_READY controlplane <id>` |
| feeds | `consolidator-0/1`, `feedsim-0` | `LMB_READY ...` |
| marketdata | `marketdata-0` (feed A), `marketdata-1` (feed B) | |
| gateways | `gateway-0/1` | `LMB_READY gateway <id>` (after the event streams caught up) |
| posttrade | `posttrade-0` | |
| ledger | `ledger-0` | `LMB_READY ledger 0` (caught up with every shard) |
| replayers | `replayer-<shard>` | |
| archiver | `archiver-0` (closed days to bucket `lmb-worm`; nothing depends on it) | `LMB_READY archiver 0` |

Each tier is started in parallel and must print its `LMB_READY` line within `--timeout` (120 s). If a
process exits first or times out, `local-up.sh` prints the last 40 lines of its log, stops everything it
started and exits 1 (`--keep-on-failure` leaves the system up for inspection). Services whose main class
is not in the distribution yet are **skipped with a warning** (modules land at different times); a
missing `ClusterNodeMain` is fatal.

The default profile is 16 JVMs. Heaps are small (node 160 MB, control plane 128 MB, gateway, market data,
post-trade, ledger, replayer and archiver 96 MB, consolidator, simulator and access 64 MB) and `deploy/local/common.env` caps
metaspace, code cache, direct memory and thread stacks, so the worst case is about 3 GB RSS and the
typical figure is lower; the pre-flight check compares the estimate with `MemAvailable` and refuses to
start above it (`--force` overrides). Aeron runs in SHARED threading with backoff idle strategies and
256 KB-1 MB term buffers, so an idle system uses little CPU.

### 1.2 Profiles and options

| Need | Command |
|---|---|
| Minimal (1 shard x 1 member, one of each, no post-trade or ledger; 7 JVMs) | `scripts/local-up.sh --minimal` |
| One shard, otherwise default | `scripts/local-up.sh --shards 1` (symbols are spread over the shards) |
| Failover drills (3 members tolerate one failure) | `scripts/local-up.sh --members 3` |
| Without some services | `--no-posttrade --no-ledger --no-replayer --no-archiver --no-feedsim --skip marketdata` |
| With PostgreSQL, Redpanda, ClickHouse, MinIO, Prometheus, Grafana, Envoy | `docker compose -f deploy/local/docker-compose.yml up -d` then `scripts/local-up.sh --full` |
| See exactly what would run | `scripts/local-up.sh --dry-run` (prints the generated topology and every resolved command line) |
| Relaunch one process | `scripts/local-up.sh --restart gateway-1` |
| Rehearse the scripts without JVMs | `LMB_RUNNER=scripts/testing/stub-lmb-run LMB_LOCAL_DATA=/tmp/lmb scripts/local-up.sh` |

With 2 members per shard (the default) the shard replicates but tolerates **no** failure: losing either
member loses the majority and the shard stops accepting commands until the member returns. That is the
contract's local profile; use `--members 3` to see a real failover.

**S3 archive locally** (4.11, 4.12). `archiver-0` uploads every closed trading day of every member found under
`data/local/cluster-node` to bucket `lmb-worm` (window empty: always) and appends to the member's `archived.log`;
post-trade writes the daily trade files to `lmb-exports` (`lmb.posttrade.export.enabled=true` in the generated
topology). The members keep `lmb.cluster.purge.requireArchived=true`: retention deletes only what the archiver
confirmed, so with `--no-archiver` nothing is purged (local retention is unset by default anyway).

- Lite (default): no S3. `lmb.s3.localDir=$LMB_DATA/s3`, so the buckets are directories
  `data/local/s3/lmb-worm/<key>` and `data/local/s3/lmb-exports/<key>`, each object with a `<key>.meta` sidecar
  (sha, size, metadata). Plain files: no Object Lock; `--wipe` deletes them.
- `--full`: MinIO of the compose file (127.0.0.1:9002, console http://127.0.0.1:9003, user `lmb-local` /
  `lmb-local-secret`; `lmb.s3.*` in `deploy/local/full.env`). `minio-init` creates `lmb-worm` with Object Lock
  GOVERNANCE 1 day (so `down -v` can still remove it) and `lmb-exports` without lock.
- The image is `bitnamilegacy/minio:2024.10.13` (MinIO RELEASE.2024-10-13 packaged by Bitnami) for both `minio`
  and `minio-init`: `minio/minio` and `minio/mc` can no longer be pulled anonymously (MinIO stopped publishing
  community images in 2025). It is an **archived build: no updates, no security fixes**; acceptable on loopback
  for a laptop, never for a hosted bucket. It has no curl (healthcheck `mc ready self`), keeps data in
  `/bitnami/minio/data`, and starts a setup server before the real one, so `minio-init` retries (30 x 2 s).
  `scripts/testing/s3-it.sh` (the objectstore IT) uses the same image (`MINIO_IMAGE` overrides it).

### 1.3 Configuration of local processes

`local-up.sh` generates `data/local/run/topology.properties` (the base `deploy/local/topology.properties`
plus the profile, with absolute reference data paths) and one launch script per process,
`data/local/run/cmd/<name>.sh`, which is what `--restart` and `kill-leader.sh --restart-after` reuse.
Every process gets:

```
-Dlmb.topology=data/local/run/topology.properties  -Dlmb.data.dir=data/local
-Dlmb.shard.id / -Dlmb.member.id (nodes)  or  -Dlmb.instance.id (everything else; replayers also lmb.shard.id)
-Daeron.dir=-Dlmb.aeron.dir=/dev/shm/lmb-local-<user>-<tag>/<name>     (removed by local-down.sh)
-Dlmb.local.tag=lmb-local-<tag>                                       (finds strays; tag = checksum of the data dir)
```

To add configuration the scripts do not know about, without editing them (later wins):

1. `deploy/local/common.env` (all processes), 2. `deploy/local/full.env` (only with `--full`),
3. `deploy/local/<service>.env` (`node`, `gateway`, `marketdata`, `consolidator`, `feedsim`,
`controlplane`, `posttrade`, `ledger`, `replayer`, `archiver`), 4. `deploy/local/<name>.env` (`node-0-1.env`, `gateway-1.env`),
5. command line: `--env gateway:LMB_GATEWAY_THROTTLE_RATEPERSEC=5000`, `--jvm node-0-0:-Dlmb.cluster.idle=noop`,
`--heap node=256m`.

The env files are bash, sourced with `set -a`. Any `LMB_<KEY>` variable becomes configuration key
`lmb.<key>` through `io.lmb.common.Config` (upper-cased, dots to underscores), so a key that a module adds
tomorrow already works. `LMB_HEAP`, `LMB_JAVA_OPTS` (append: `LMB_JAVA_OPTS="$LMB_JAVA_OPTS -X..."`),
`LMB_COMMON_ARGS` and `LMB_EXTRA_ARGS` (extra `-D` arguments) control the JVM.

### 1.4 Local endpoints

| What | Where (defaults from `io.lmb.common.Topology`) |
|---|---|
| Gateway gRPC / FIX / metrics | 9100+i / 9200+i / 9300+i |
| Market data retransmit / gRPC / metrics | 9500+i / 9510+i / 9520+i |
| Consolidator metrics, feed simulator metrics | 9600+i, 9650 |
| Control plane admin REST / metrics | 9700+i / 9710+i (header `X-LMB-Admin-Token`, default token `lmb-local-admin`) |
| Access operators' REST / directory / metrics | 9750+i (loopback) / 9760+i / 9770+i (`Authorization: Bearer lmb-local-admin`; directory token `lmb-local-access`) |
| Post-trade drop copy FIX / metrics | 9800 / 9810 |
| Ledger metrics | 9820 |
| Archiver metrics | 9830+i; objects in `data/local/s3/` (lite) or MinIO (`--full`) |
| Replayer metrics | 9900 + shard (local workaround, see section 10) |
| Node ports (UDP, Aeron) | 20000 + 1000*shard + 100*member + offset; metrics on offset 9 |
| With the compose profile | Prometheus :9090, Grafana :3000, Envoy REST :8080 (admin :15000), PostgreSQL :5432, Redpanda :19092, ClickHouse :8123, MinIO :9002 (console :9003) |

### 1.5 Troubleshooting

- *"already running"*: `scripts/local-status.sh`, then `scripts/local-down.sh`.
- *A tier times out*: `scripts/local-logs.sh --errors`; the machine may just be slow (`--timeout 300`).
- *Port in use*: the pre-flight check names it; another run (other checkout) or a stale process.
  `scripts/local-down.sh` stops strays carrying this data dir's tag only.
- *"could not determine the leader"*: the nodes printed `LMB_READY` but neither `lmb_cluster_role` on the
  metrics port nor `ClusterTool list-members` answered. Check `metric-names.env`, or set
  `LMB_CLUSTER_DIR_TEMPLATE='{data}/cluster-node/shard-{shard}-member-{member}/cluster'`.
- *Event or Raft log disk keeps growing*: retention waits for the archiver (`lmb_cluster_purge_held_segments`,
  `lmb_cluster_log_purge_held_bytes`); is `archiver-0` running (not `--no-archiver`)? See 4.11.
- *Clean slate*: `scripts/local-down.sh --wipe` (Raft logs, archives, H2 database, lite S3 objects, logs).

---

## 2. Production shape

### 2.1 Placement

```
                   region P (primary)                                          region D (DR)
  AZ a (leaders)              AZ b                    AZ c                     backup hosts
  shard s member 0  <-Raft->  shard s member 1  <->   shard s member 2   ~~~>  ClusterBackup shard s
  gateways, MD A+B,           MD B (opt.), control    replayers, post-trade    (async, RPO > 0)
  consolidators, ctl plane 0  plane 1, post-trade
```

- 16-32 shards x 3 members, one member per AZ. A shard tolerates one member (or one AZ) failure.
- **Leaders in AZ a**: the gateways, market data publishers and consolidators sit in AZ a with the
  leaders, so ingress -> leader is intra-AZ. Commit still needs one follower to append, so every ack
  carries one round trip to the nearest other AZ. In a public cloud that is 0.3-1.5 ms; serious venues
  therefore run the "AZs" as separate halls or racks of one co-location site (tens of microseconds
  apart) and use the remote region only for DR. Aeron Cluster has no leader-affinity setting, so leader
  placement is steered operationally (runbook 4.4) and alerted on (`LmbLeaderOutsidePreferredZone`).
- Member identity is stable: member m of shard s always has the same host/DNS name and disk; the
  topology file maps `lmb.shard.S.member.M.host` to it, and the optional `...zone` key (ignored by
  `Topology`, used by monitoring) records its AZ.
- DR: one `ClusterBackupMain` per shard in region D follows the primary's log asynchronously
  (`LMB_READY cluster-backup <shard>`, data in `<lmb.data.dir>/cluster-backup/shard-S`).

### 2.2 Bare metal (the matcher's natural home): `deploy/baremetal/`

The shard nodes run on dedicated bare-metal hosts; see `deploy/baremetal/README.md` for the host build.
Summary of what it encodes:

- **CPU isolation**: `isolcpus=managed_irq,domain,<cores> nohz_full=<cores> rcu_nocbs=<cores>`,
  `irqaffinity=<housekeeping>`, C-states limited, performance governor (`host-tuning.sh --print-cmdline`,
  `tuned/lmb-latency`). The Aeron C media driver (`lmb-aeronmd@.service`) pins its conductor, sender and
  receiver threads to isolated cores; `deploy/bin/lmb-pin-threads` pins the JVM's busy threads
  (consensus module, clustered service = the matcher, archive recorder) by thread name, leaving GC and
  JIT threads on housekeeping cores.
- **Memory**: explicit hugepages for the heap (`-XX:+UseLargePages`), THP `madvise`, swap off,
  `vm.stat_interval` raised, NUMA balancing off; matcher, driver and NIC on one NUMA node.
- **Network**: IRQs of the trading NIC on housekeeping cores of the NIC's NUMA node, interrupt
  coalescing off, large rings, socket buffers sized for Aeron (`net.core.rmem_max`/`wmem_max` 16 MB),
  busy polling. Kernel bypass (ef_vi/Onload, VMA, or Aeron's DPDK driver) is an optional layer on top.
- **Storage**: NVMe with **power-loss protection** (PLP), XFS, `noatime`, scheduler `none`. With PLP the
  drive's write cache is non-volatile, so syncing the archive (`lmb.archive.fileSyncLevel`,
  `lmb.cluster.fileSyncLevel`) costs microseconds instead of milliseconds. Raft commit in Aeron is
  "appended on a majority", not "fsynced on a majority": with sync level 0 a simultaneous power loss of
  two AZs can lose acknowledged data. Production runs sync level 1 on PLP drives.
- **Time**: linuxptp `ptp4l` on the PTP NIC (hardware timestamping) from GPS-disciplined grandmasters
  (two per site, `ts2phc` config for a Linux-based grandmaster with a GNSS card), `phc2sys` disciplines
  CLOCK_REALTIME; `lmb-ptp-exporter` publishes the offset. Cluster timestamps come from the leader's
  clock, so order timestamps are only as good as PTP: alert at 10 us, page at 100 us (MiFID II RTS 25
  limit for HFT activity).
- **Processes**: one systemd template `lmb@<service>-<id>.service` running `deploy/bin/lmb-service`,
  bound to its own `lmb-aeronmd@<service>-<id>.service`, grouped in `lmb.target`. Matcher nodes restart
  on failure at most 3 times in 10 minutes: a deterministic bug crashes every member on the same entry
  and must not become a restart loop.
- **Internet edge (gateways)**: gRPC TLS in the gateway (`/etc/lmb/tls/gateway.crt`, `.key` in PKCS#8);
  FIX TLS by `lmb-fix-tls.service` (Envoy, `deploy/baremetal/envoy/fix-tls.yaml`) on the FIX port, with
  Artio on `127.0.0.1:9201` behind it (the rendered topology sets `lmb.gateway.fix.bindHost` and
  `.listenPort`). Firewall: only 9100 (gRPC) and 9200 (FIX TLS) from the Internet; 9201, the access
  service, the control plane and every metrics port from the venue's networks only.
- **Secrets**: tokens go in root-owned `0640 root:lmb` env files, never in the topology:
  `/etc/lmb/gateway.env` and `/etc/lmb/posttrade.env` (`LMB_GATEWAY_ACCESS_TOKEN`,
  `LMB_POSTTRADE_ACCESS_TOKEN`), `/etc/lmb/access.env` (`LMB_ACCESS_SERVICETOKEN`, `LMB_ACCESS_DB_*`),
  `/etc/lmb/controlplane.env` (`LMB_DB_*`). Operator token hashes in `/etc/lmb/operators/{controlplane,access}`
  (`<name> <sha256>` lines, see 4.8). Production topologies set `allowDefaultTokens=false`, so a missing
  file stops the service at start rather than running with the local tokens.

### 2.3 Kubernetes: `deploy/k8s/`

`deploy/k8s/render.py` renders plain manifests from `deploy/k8s/values-prod.json` (no Helm or kustomize
needed; output in `deploy/k8s/rendered/`). Per shard: a headless Service (`publishNotReadyAddresses`,
Raft peers must resolve each other before they are "ready") and a StatefulSet with 3 replicas,
`podManagementPolicy: Parallel`, `updateStrategy: OnDelete` (never let Kubernetes roll a shard; runbook
4.3), topology spread over `topology.kubernetes.io/zone` (maxSkew 1, DoNotSchedule) plus hostname
anti-affinity, local NVMe PersistentVolumes (`local-nvme` StorageClass, `WaitForFirstConsumer`,
`Retain`), Guaranteed QoS (requests = limits, integer CPUs, hugepages) for exclusive cores with the
kubelet's static CPU manager and single-NUMA-node topology manager (`kubelet-config-matcher.yaml`), and
the C media driver as a native sidecar sharing a memory-backed `/dev/shm`. No liveness probe on matcher
pods: killing a busy leader for a slow probe causes the failover it was meant to prevent.

**Access, TLS and policies.** The access service is a 2-replica StatefulSet (`lmb-access`, pool general,
pod network) behind the ClusterIP Service `lmb-access-directory:9760` that gateways and post-trade poll;
its operators' API (9750) listens on loopback, so operators use `kubectl -n lmb port-forward
pod/lmb-access-0 9750`. Gateways mount `lmb-gateway-tls` for gRPC TLS and run a `fix-tls` Envoy sidecar
(ConfigMap `lmb-fix-tls`) that owns the FIX port 9200 and forwards to Artio on 127.0.0.1:9201. Secrets
(`lmb-secrets`, `lmb-operators`, `lmb-gateway-tls`) are listed in the docstring of `render.py`.
NetworkPolicies: the control plane's REST only from `operatorNamespaces` (and the other control plane
pod), the access directory only from post-trade pods and `nodeCidrs` (the host-network gateways), metrics
only from `monitoringNamespace`.

**Networking trade-off.** The manifests use `hostNetwork: true` for nodes, gateways, market data and
consolidators: no overlay, veth or conntrack in the path (the CNI typically adds 10-30 us and jitter), and
UDP multicast works. Costs: the pod shares the host's network namespace (NetworkPolicy does not apply,
port collisions are prevented by the topology's unique ports; all members of one shard use the same
ports so one pod template fits, and anti-affinity keeps them on different hosts), and DNS names resolve
to node IPs. The realistic alternative is Multus + the SR-IOV device plugin: pods keep the normal pod
network for control traffic and get a VF of the trading NIC (optionally with kernel bypass) for Aeron
and market data. It isolates better, costs NIC/VF management. Control plane and post-trade use the pod
network.

Leader placement and member-to-zone mapping: a per-shard StatefulSet with topology spread guarantees one
member per zone but not which ordinal lands in which zone. The first scheduling binds each member to its
local PV, and therefore to its node and zone, for life; monitoring learns the zone from node labels
(`attach_metadata: node`). If a fixed member-to-zone mapping is required, render one single-replica
StatefulSet per (shard, member) with a zone node-selector instead (`"statefulSetPerMember": true`).

### 2.4 Container image: `deploy/docker/`

`Dockerfile` packages `dist/target/lmb/lib` with `deploy/bin/lmb-service` (the same launcher systemd
uses) on a Temurin 21 JRE, non-root, `tini` as PID 1. `Dockerfile.aeronmd` builds the Aeron C media
driver 1.54.2. Build from the repository root after `./mvnw -DskipTests install`:
`docker build -f deploy/docker/Dockerfile -t lmb:<version> .`

### 2.5 Small hosted profile: `deploy/hosted/`

The student exchange on ONE Linux VM (about 8 vCPU / 16 GB, systemd, Postgres on the same host; no Kubernetes,
PTP, isolated cores or kernel tuning), unattended for months. Hand-written, no renderer: `topology-hosted.properties`
holds every non-secret key (all services read it through `Topology`), `etc/lmb.env` the heaps, `etc/aeronmd/common.env`
the drivers; `python3 deploy/hosted/check.py` checks it (keys exist in `src/main`, memory fits, ports unique,
units and executables exist, scripts parse).

**Shape.** 1 shard x 3 members as separate processes (`lmb@node-0-{0,1,2}`, base ports 20000/20100/20200), plus
`access-0`, `controlplane-0`, `gateway-0`, `marketdata-0`, `ledger-0`, `posttrade-0`; each with its own Aeron C driver
(`lmb-aeronmd@`, SHARED thread, backoff idle, 1 MB sparse terms, MTU 1408). Plus `lmb-archiver.service`
(`archiver-0`, no Aeron driver: it reads the members' files) uploading closed days to an S3 bucket off the VM. A member crash or a rolling restart of
the members keeps a quorum. Members sync the archive and the log (`fileSyncLevel=1`: all three die together with the
VM). Spreading the members over three VMs is a topology change: `lmb.shard.0.member.M.host` and `LMB_CLIENT_HOST`
per VM. Public: 9100 (gRPC TLS), 9200 (FIX TLS, `lmb-fix-tls.service` -> Artio on 127.0.0.1:9201), 9510 (market
data gRPC), 9800 (drop copy); everything else loopback or firewalled.

| Instance | Heap (`etc/lmb.env`) | GC |
|---|---|---|
| node-0-0, -1, -2 | 1g each | ZGC |
| gateway-0 | 1g | ZGC |
| marketdata-0 | 512m | ZGC |
| controlplane-0, ledger-0 | 512m each | G1 |
| posttrade-0 | 768m | G1 |
| access-0, archiver-0 | 256m each | G1 |
| **sum** | **6.75 GB** + 10 x ~0.35 GB non-heap + Aeron < 0.5 GB + Postgres ~2 GB + OS = ~14.25 GB | |

**Start order** (drop-ins `systemd/lmb@<instance>.service.d/hosted.conf`; each "after" waits for `LMB_READY` via
`lmb-wait-ready`): each driver before its process; the three members and `access-0` (after Postgres) in parallel;
then `controlplane-0`; then `gateway-0`, `marketdata-0`, `ledger-0`, `posttrade-0`; `lmb-archiver.service` after the
three members (`lmb-archiver.service.d/hosted.conf`). `Restart=on-failure` everywhere
(the log-behind watchdog's exit 3 relies on it). Members keep the bare-metal limit (3 restarts in 10 min); the other
services restart forever (10 s). `lmb-hosted-revive.timer` (06:00 Paris) logs and resets failed `lmb@`/`lmb-aeronmd@`
units and starts `lmb.target` again, so a member that gave up overnight is back before pre-open.

**Install.**
1. Release at `/opt/lmb/releases/<id>` with `/opt/lmb/current` linked to it (the units run `/opt/lmb/current/bin`;
   `scripts/lmb-upgrade` switches the link, 4.3) (`lib/`, `deploy/`, `scripts/`, `bin/` = `deploy/bin/*` + `aeronmd` built as in
   `deploy/docker/Dockerfile.aeronmd`); JDK 21 as `java`; Postgres 16 with role and database `lmb`.
2. `deploy/hosted/install.sh` (root; `--dry-run` prints): user `lmb`, `/var/lib/lmb`, `/var/log/lmb`, `/etc/lmb/*`,
   `/var/backups/lmb`, reused units `lmb@.service`, `lmb-aeronmd@.service`, `lmb.target`, `lmb-fix-tls.service` (no
   PTP or pinning units: `lmb.target`'s `Wants=` on them is a no-op), drop-ins, timers, journald and logrotate config;
   `lmb-archiver.service` (shared with bare metal), `/etc/lmb/s3.env` (only when missing: it is edited on the VM);
   enables the 9 instances, the archiver, `lmb.target` and the timers. It warns when the S3 endpoint is unset or
   local, or an S3 secret is missing.
3. S3, off this VM (below): buckets `lmb-worm` (Object Lock) and `lmb-exports`, endpoint and region in
   `/etc/lmb/s3.env`, one key per service.
4. Secrets per `etc/secrets.env.example` (`/etc/lmb/<service>.env` root:lmb 0640, operator hashes, `calendar.token`,
   TLS pair, S3 keys in `archiver.env` and `posttrade.env`); then `systemctl start lmb.target`; load holidays (4.9).

**Disk growth for months.** Both cluster purges wait for the bucket (`lmb.cluster.purge.requireArchived=true`,
`check.py` fails otherwise): a member deletes a log range, snapshot or event segment only once the archiver has
confirmed it in `lmb-worm` (a line in the member's `archived.log`). If the archiver stops, they stop and the disk
grows (`lmb_cluster_purge_held_segments`, `lmb_cluster_log_purge_held_bytes`; 4.11).

| Grows | Bound | Key / unit |
|---|---|---|
| Raft log + snapshots (`/var/lib/lmb/cluster-node/shard-0-member-M`) | log from the day snapshot 3 rolls back; older snapshots deleted; whole 16 MB segments; only what `lmb-worm` holds | `lmb.cluster.log.retainDays=3`, `lmb.archive.segmentLength=16m`, `requireArchived` |
| Event stream recordings (per member) | closed day segments of the last 10 trading days; older ones only once archived | `lmb.events.retention.days=10`, `requireArchived` |
| `archived.log` (per member) | one short line per object, never pruned (kB per year) | archiver |
| Archiver work files (`/var/lib/lmb/archiver/tmp`) | one object being built (a day, gzip); deleted after each unit and at start | `lmb.archiver.tmpDir` |
| Bucket `lmb-worm` (off the VM) | unbounded on our side; each object locked for the bucket's default retention | Object Lock default retention; a lifecycle rule after it, if wanted |
| Bucket `lmb-exports` (off the VM) | unbounded, a few kB per firm per day | none (the trade store never deletes files) |
| Gateway Artio (`gateway-0/fix/{archive,logs}`) | nothing in Artio or the gateway prunes it: one trading day | `lmb-hosted-fix-reset.timer` (19:45 Paris Mon-Fri) |
| Drop copy Artio (`posttrade/0/dropcopy/{archive,logs}`) | same; `dropcopy.ckpt` (cursors) kept | same timer |
| Drop copy cursors | clients offline > 30 days dropped | `lmb.posttrade.dropcopy.cursorRetentionDays=30` |
| Surveillance day files (`posttrade/0/surveillance-<date>.jsonl`) | gzip after 2 days, delete after 60 (never the open file) | `lmb-hosted-prune.timer` (`LMB_PRUNE_GZIP_DAYS`, `_KEEP_DAYS`) |
| Ledger statements (`ledger/0/statements/<date>/`) | unbounded, a few kB per firm per day | none (kept for the students) |
| Postgres trade store (`pt_trade`, `pt_fill`) | unbounded: retention 30 days is reported, not applied (purge off; 4.12) | `lmb.posttrade.tradestore.retentionDays=30`, `purgeEnabled=false` |
| Postgres (ledger rows, other tables) | unbounded, small (one row per firm-symbol-day) | none; control plane command log `commandRetentionMs` (24 h) |
| Backups (`/var/backups/lmb`) | newest 14 dumps | `LMB_BACKUP_KEEP` in `lmb-hosted-pgdump.service` |
| Process logs (journal) | 2 GB, 30 days | `/etc/systemd/journald.conf.d/lmb.conf` |
| GC logs (`/var/log/lmb/<name>-gc.log*`) | 5 x 20 MB per JVM | `LMB_GC_LOG_FILES`, `LMB_GC_LOG_SIZE` (`lmb-service`) |
| `fix-tls.log` | 14 days, 100 MB each | `/etc/logrotate.d/lmb` |
| Aeron dirs (`/dev/shm/aeron-*`) | deleted at driver start and stop | `lmb-aeronmd@.service` |

**S3 archive** (4.11, 4.12; `docs/modules/archiver.md`, `objectstore.md`). The bucket is the system of record for
past days, so **the endpoint must be off this VM** (another provider or region is fine; never 127.0.0.1, localhost
or a MinIO on this VM: the VM's loss would take the archive with it). `install.sh` and `check.py` warn otherwise.

| What | Where |
|---|---|
| Unit | `lmb-archiver.service` (`lmb-service archiver-0`; restarts forever, `Nice=10`, idle IO class; stop waits 30 s for an upload in flight) |
| Upload window | `lmb.archiver.window=19:30-06:30`, `lmb.archiver.zone=Europe/Paris`: after the 19:00 roll, before the 07:00 pre-open; a missed night is caught up the next one |
| Members read | every `/var/lib/lmb/cluster-node/shard-*-member-*` present when the archiver starts (`lmb.archiver.memberDirs` empty) |
| Endpoint, region, path style | `/etc/lmb/s3.env` (`LMB_S3_ENDPOINT`, `LMB_S3_REGION`, `LMB_S3_PATHSTYLE`; shipped: AWS Paris `https://s3.eu-west-3.amazonaws.com`, `eu-west-3`, false), sourced for archiver and post-trade only |
| Credentials | `/etc/lmb/archiver.env`: `LMB_S3_ACCESSKEY`/`LMB_S3_SECRETKEY`, `lmb-worm` PutObject, GetObject, ListBucket, GetObjectRetention (no DeleteObject, no BypassGovernanceRetention). `/etc/lmb/posttrade.env`: its own key, `lmb-exports` PutObject, GetObject, ListBucket |
| Buckets (create first) | `lmb-worm` with Object Lock and a default retention (e.g. GOVERNANCE 30 days; COMPLIANCE once the retention is decided: then not even the root account can delete); `lmb-exports` without lock |
| Purge gate | `lmb.cluster.purge.requireArchived=true` (stated in the topology; `check.py` fails otherwise) |
| Trade files | `lmb.posttrade.export.enabled=true`, bucket `lmb-exports`; `retentionDays=30`, `purgeEnabled=false` (rows kept; 4.12) |
| Metrics | archiver 127.0.0.1:9830 (`lmb_archiver_*`); post-trade 9810 (`lmb_posttrade_export_*`) |

**FIX sequence numbers restart every trading day** (the nightly reset): FIX clients log on with ResetSeqNumFlag(141)=Y
or 1. gRPC sessions and drop copy cursors are unaffected beyond a reconnect. Disable the timer for `cycleSec` soaks.

**Backups.** `lmb-hosted-pgdump.timer` (20:15 Paris, `Persistent=true`): `pg_dump -Fc lmb` (control plane, access,
ledger and trade store tables) + `pg_dumpall --globals-only`, verified with `pg_restore -l`, newest 14 kept. Restore:
stop `lmb@controlplane-0 lmb@access-0 lmb@ledger-0 lmb@posttrade-0`; `pg_restore --clean --if-exists -d lmb
/var/backups/lmb/lmb-<ts>.dump` (as postgres); start them. The ledger and the trade store resume from their restored
cursors and re-read the events since (within the 10-day event retention; beyond it they log a gap); control plane
changes after the dump (reference data, calendar overrides, teams) are lost. Copy the dumps off the VM yourself.

**Calendar.** Paris time (`lmb.controlplane.calendar.zone=Europe/Paris`; timers use `Europe/Paris` too). Holidays:
`lmb-calendar holidays --year <next>` each December (4.9); `lmb-hosted-calendar-check.timer` fails the unit every
day in December (`systemctl --failed`, journal error) until next year has overrides.

**Not covered.** The VM is a single point of failure (members, Postgres, the disk): no DR, no off-host copy of the
dumps, no ClusterBackup, replayer or consolidator; recovery from a lost VM = new VM + last dump + empty cluster. The
closed days in `lmb-worm` survive it, but nothing restores a cluster or a consumer from them yet (section 10).
No monitoring stack (metrics ports are on loopback; scrape them with your own Prometheus). Not run on a real VM yet (only
`check.py` and the prune script were exercised).

---

## 3. Monitoring and SLOs

Every service serves Prometheus metrics on its topology port. **Raw metric names live only in
`deploy/monitoring/metric-names.env`** (names checked against module source are marked CONFIRMED; the
rest are the deploy layer's reading of the contract and must be reconciled when the module docs land).
`python3 deploy/monitoring/render.py` turns that file into Prometheus recording rules (`lmb:*` series,
the only place raw names appear), alert rules per profile (`slo-prod.env`, `slo-local.env`), a Grafana
dashboard and scrape configurations generated from a topology file. Alerts and the dashboard use only
`lmb:*` series, so a rename is a one-line change plus a re-render.

| SLO (production, bare metal) | Target | Alert |
|---|---|---|
| Ack latency (gateway in -> report out) p50 / p99 / p99.9 | 50 us / 200 us / 1 ms | warn above for 2 min; p99.9 pages after 5 min |
| Matcher service time per command p99 | 20 us | warn |
| Market data publish delay (event -> wire) p99 | 100 us | warn |
| Shard without leader (failover time) | < 2 s | page at 5 s |
| Replay divergence | 0 | page immediately |
| Feed gap rate | < 1e-4 of messages | warn |
| PTP offset | < 10 us | warn 10 us, page 100 us |
| Replication lag (follower behind leader commit) | < 1 MB | warn after 30 s |
| DR backup lag | < 5 s | page after 1 min (it is the RPO) |
| Gateway in-flight queue depth | < 80 % of `lmb.gateway.inflight.max` | warn |
| Matcher utilisation | < 50 % sustained | warn (capacity) |

Quantiles are per process (HdrHistogram over a window); they are aggregated across processes with
`max`, never averaged.

Severities: `page` (wake someone), `warning` (look the same day), `info` (the venue recovered by itself; read it
the next morning). Missed days and purged event ranges are alerted on per component (runbook 4.10); one-off
events are counted over 24 h, so their alerts stay up through the next trading day.

---

## 4. Runbooks

All admin actions go through the control plane REST API (either instance; only the lock holder runs the
scheduler and allocator, but every instance accepts admin calls) with your own operator token:
`X-LMB-Admin-Token: <token>`. The audit (`GET /api/audit`) records the operator the token belongs to;
`X-LMB-Actor` is honoured only on local setups with the single shared token. `CP=http://<controlplane>:9700`.
Teams, members and keys are the access service's (4.8).

```bash
cp() { curl -fsS -H "X-LMB-Admin-Token: $(cat ~/.lmb/controlplane-token)" "$@"; }
```

### 4.1 Start of day

1. T-60 min: hosts healthy (`node_exporter`, PTP offset < 1 us on every matcher host, disks < 60 %).
2. Start (or confirm running) shard nodes; every shard has 3 members and a leader in AZ a
   (`lmb:shard_leaders`, `LmbLeaderOutsidePreferredZone` silent). Steer leaders if needed (4.4).
3. Replayers report zero divergence for the previous day's log (`lmb:replay_divergence`).
4. Control plane: exactly one lock holder (`lmb_controlplane_is_leader` sums to 1). `cp $CP/api/status`,
   `cp $CP/api/shards` (all connected, every `tradingDate` today's), `scripts/lmb-calendar list --year $(date +%Y)`
   shows today if it is a holiday or a half day (4.9).
5. Reference data: `cp $CP/api/symbols`, `cp $CP/api/limits`; budget allocation `cp $CP/api/budgets`
   sums to at most each firm's limit.
6. Consolidators: every external venue non-stale; NBBO reference prices flowing per symbol.
7. Market data A and B publishing heartbeats; a test subscriber arbitrates A/B without gaps.
8. Gateways up behind the participant-facing addresses; test firm logs on, sends and cancels an order on
   a test symbol per shard (the drill symbol is halted again afterwards).
9. The scheduler moves symbols PRE_OPEN -> AUCTION_CALL -> CONTINUOUS as cluster timers; watch
   `SymbolStateChanged` on the event stream and the opening uncross per symbol.

### 4.2 End of day

1. The scheduler runs the closing auction and moves symbols to CLOSED (resting orders expire,
   `END_OF_DAY`).
2. Wait for post-trade sink lag 0 on every sink and shard (trade store, drop copy, surveillance). After the
   DayRollover below, the ledger writes the day's statements once every shard has rolled
   (`ledger_statement_day`, `<statementsDir>/<yyyymmdd>/`). A shard that is down or behind holds them back:
   `lmb_ledger_statement_dates_waiting{shard}` > 0, log `statements for trading date D wait on shard(s) N`
   (`LmbLedgerStatementsLate` after 30 min). Nothing to do: they are written once it rolls, its missed dates
   get `CARRIED` lines.
3. Reconcile: trade count and notional per shard from the event stream = ClickHouse = clearing file;
   drop-copy sequence complete per firm. Surveillance (file mode) writes one file per trading day,
   `<stem>-<yyyymmdd>.jsonl`, complete once the next day's exists; its first lines are `DayFile` records (one per
   shard, the cursor at the switch: not events) and `Gap` records mark purged ranges. Only the newest file is read
   at start, so older ones can be archived. Drop copy prunes by itself the cursors of clients offline longer than
   `lmb.posttrade.dropcopy.cursorRetentionDays` (30; they come back as new clients, from the day start).
4. At the calendar's DAY_ROLL the control plane sends DayRollover to every shard (orders expired, dedupe and
   intraday risk cleared, positions carried, symbols PRE_OPEN, the day-start header written). Each shard's
   leader then takes a snapshot by itself (`lmb.cluster.snapshotOnDayRoll`; check
   `lmb_cluster_day_snapshot_date` equals the new date on every shard, `lmb_cluster_day_snapshots_missed`
   unchanged). By hand, only if that failed: `ClusterTool <cluster-dir> snapshot` on the leader, and
   `cp -X POST $CP/api/dayroll` if a shard did not roll.
5. Ledger at each shard's day start: positions are compared with the header's `PositionCarried`. A difference
   is a `ledger_reconciliation` row: `adjusted` = false is a bug to report (`LmbLedgerReconciliationMismatch`;
   the ledger keeps its own), `adjusted` = true is an adoption after a gap. A statement date inside a gap has
   `gap` = true and a `gaps.txt` in its directory (ranges in `ledger_gap`): those statements miss the lost
   events; tell the firms.
6. Replayers finish the day with zero divergence. Each member then purges by itself the Raft log and event
   segments older than the retained days (`lmb.cluster.log.retainDays`, `lmb.events.retention.days`;
   `lmb_cluster_log_start_position` moves forward, `lmb_cluster_log_purge_failures` unchanged), but only what the
   archiver has confirmed in bucket `lmb-worm` (`lmb.cluster.purge.requireArchived=true`, the default): the day
   just closed is uploaded overnight inside `lmb.archiver.window` and purged at a later pass. Held work:
   `lmb_cluster_purge_held_segments`, `lmb_cluster_log_purge_held_bytes` (4.11). Never purge by hand.
   A few minutes after the last shard's roll, post-trade exports the day's trade files (4.12).
7. Maintenance (OS, JVM, releases) happens after this point, one member at a time (4.3).

### 4.3 Rolling restart / release of a shard

Releases are directories (`bin/ lib/ ...`); the live one is a symlink on each host
(`LMB_UPGRADE_LINK`, default `/opt/lmb/current -> /opt/lmb/releases/<id>`). Rule: a release that changes
the state machine's behaviour must not be mixed within a shard (determinism: every member produces identical
output for the same log), so releases happen after the day roll, every member of a shard is on the new build
before the next open, and the new build is validated by the replayer first. `scripts/lmb-upgrade` does it:

```bash
scripts/lmb-upgrade /opt/lmb/releases/<id> --dry-run   # preconditions + plan, changes nothing
scripts/lmb-upgrade /opt/lmb/releases/<id>             # run, or continue a recorded run
scripts/lmb-upgrade /opt/lmb/releases/<id> --rollback  # roll back a recorded run
```

1. **Preconditions** (else exit 1, nothing changed), from every member's metrics endpoint: one leader per
   shard; every member and shard on the same `lmb_cluster_trading_date` (rolled); a member reports
   `lmb_cluster_day_snapshot_date` == that date (the gauge is per process: 0 on a member restarted since);
   `lmb_cluster_last_event_seq` and `lmb_cluster_commit_position` equal to the leader's; now before
   `LMB_UPGRADE_DEADLINE` (HH:MM on the trading date, `LMB_UPGRADE_TZ` Europe/Paris; set it to the pre-open)
   minus `LMB_UPGRADE_MARGIN_SEC` (1800). Before the roll the trading date is today and the deadline has passed.
2. **Verification with the new build**, per shard: a follower's member directory is copied
   (`cp -a --reflink=auto`) to `LMB_UPGRADE_SCRATCH` on its host and the new release's
   `VerifyMain <copy> --from-snapshot --shard S` must print `OK ... from snapshot at` and exit 0: it loads the
   latest snapshot (the day snapshot; no snapshot versioning, so an unreadable format shows here) and replays
   to the end identically. Failure: exit 1, nothing changed.
3. **Switch**, per shard: followers (member order), then the leader (one election); for each, the link on its
   host is swapped atomically, `systemctl restart lmb@node-S-M`, `lmb-wait-ready`, then caught up (its
   lastEventSeq and commit position equal to the leader's within `LMB_UPGRADE_CATCHUP_SEC`) before the next.
   Then `LMB_UPGRADE_SERVICES` (`instance[@host]`, in order). Exit 0.
4. **Rollback** when a member fails to restart, to become ready or to catch up, or no step can start before
   deadline - margin: links back to the recorded old release, then every unit that was (being) switched is
   restarted on it, per shard followers first and leader last (leader as of then), then the services. Exit 2.
   If a rollback restart fails too: exit 3, state kept; fix that member and re-run with `--rollback`.
5. **State file** (`LMB_UPGRADE_STATE`, `/var/lib/lmb/upgrade/state`; one run at a time, `flock`): new/old
   release, deadline, the old link target per host, `started`/`done`/`reverted` per unit. A re-run after a crash
   continues (skipping `done` units) or, past the deadline or mid-rollback, rolls back. Archived as
   `state.done.<ts>` or `state.rolledback.<ts>`. To undo a finished upgrade: `lmb-upgrade <old-release>`.

Hosts are reached with `LMB_UPGRADE_REMOTE` (`ssh -o BatchMode=yes {host}`; `LMB_UPGRADE_LOCAL_HOSTS` run
locally), units with `LMB_UPGRADE_SYSTEMCTL`, readiness with `LMB_UPGRADE_WAIT_READY`, verification with
`LMB_UPGRADE_VERIFY` (all overridable; the header of the script lists every variable). Members and hosts
come from `LMB_TOPOLOGY`. Rehearsal without JVMs: `scripts/testing/test-lmb-upgrade` (stubs in
`scripts/testing/stub-upgrade-env`).

Gaps: units sharing a host share its link (the systemd units run `/opt/lmb/current/bin`):
a unit there that crash-restarts during the run starts on the new build early. `VerifyMain` does not print the
trading date of the snapshot it loaded; the script relies on precondition 1 (day snapshot taken) and on
`--from-snapshot` taking the latest one.

Manual fallback (same order), one member at a time: stop follower -> switch its link -> start -> wait until
caught up (`lmb:replication_lag_bytes` ~ 0, `lmb_cluster_last_event_seq` equal to the leader's) -> next
follower -> leader (one election, < 2 s). Validate first with `VerifyMain <copy of a follower dir>
--from-snapshot` run from the new release. Kubernetes (`OnDelete`): `kubectl delete pod lmb-shard-S-M` in that
order. Never in market hours unless forced.

### 4.4 Leader failover and leader placement

Automatic: when the leader dies or is partitioned, the followers elect a new one after
`lmb.cluster.leaderHeartbeatTimeoutMs`; clients (`CommandClient`) follow the redirect, gateways resubmit
in-flight commands with `possResend = TRUE` (deduplicated by `(firmId, clOrdId)`), event stream
consumers fail over by `eventSeq`. Nothing to do except find out why (`LmbShardMemberDown`).

Steering the leader back into AZ a (or a drill): the cluster has no "transfer leadership" call, so stop
the misplaced leader gracefully (`systemctl stop lmb@node-S-M`, or `kubectl delete pod`); one of the two
others wins the election. Repeat until the leader is in AZ a, then start the stopped member (it rejoins
as follower). Do it outside the opening and closing auctions. Locally:
`scripts/kill-leader.sh <shard> [--signal TERM] [--restart-after 5]` with `--members 3`.

### 4.5 Replacing a dead member

A member whose host or disk is gone (the shard runs on 2 of 3 and tolerates nothing more, so this is
urgent):
1. Provision a host in the same AZ with the same identity (same host name / DNS, same ports in the
   topology; on Kubernetes delete the PVC and pod of that ordinal so it is rescheduled with a new local
   PV in the same zone).
2. Start the member with an empty data directory. If the peers still hold the whole log, Aeron Cluster catches
   it up from the leader. If they purged part of it (`log.retainDays`), the member re-seeds itself at start
   (`lmb.cluster.log.seedFromPeers`, `LogSeeder`: it copies the peers' latest snapshot and the log after it,
   `lmb_cluster_reseeded` increments), then joins. Watch replication lag drop to 0.
3. Its event stream is materialised by replaying the log after that snapshot, so it serves only events after it
   (older requests get TOO_OLD there and go to the peers); confirm `lmb_cluster_last_event_seq` matches the
   leader.
   The same re-seed covers a member that was stopped or cut off for longer than the retained log: at start it
   re-seeds; if it was running all along, the log-behind watchdog (`lmb.cluster.log.behindCheckSec`,
   `lmb_cluster_log_behind_peers`) makes `ClusterNodeMain` exit with status 3 and the service manager restarts
   it (systemd `Restart=on-failure`; check the restart policy of other runtimes), which re-seeds.
4. If the member id must change instead (different host), that is a membership change: stop, update the
   topology on every member and client, rolling restart. Avoid it; keep identities stable.

### 4.6 Halting a symbol or the market

```bash
cp -X POST $CP/api/symbols/<id>/halt         # HALTED: new orders and replaces rejected, cancels allowed, book kept
cp -X POST $CP/api/symbols/<id>/resume       # back to CONTINUOUS
cp -X POST $CP/api/symbols/<id>/auction/start   # AUCTION_CALL (re-open through an auction, recommended)
cp -X POST $CP/api/symbols/<id>/auction/stop    # uncross and continue
cp -X POST $CP/api/market/halt               # every symbol on every shard
cp -X POST $CP/api/market/resume
cp -X POST $CP/api/firms/<id>/kill           # firm kill switch (new orders rejected, cancels work)
cp -X POST $CP/api/masscancel                # mass cancel (scope in the body, see docs/modules/controlplane.md)
```

A market-wide halt is one `SymbolStateCommand` per symbol in each shard's log: atomic per shard, **not**
across shards (contract rule 5); expect a few hundred microseconds between shards. Confirm with
`cp $CP/api/commands` (every command confirmed by its `SymbolStateChanged`). Re-open after a halt
through an auction, not straight into continuous trading.

### 4.7 Hot-symbol cutover (moving a symbol to another shard)

A symbol whose flow saturates its shard (utilisation alert, ack p99 rising for every symbol on that
shard) moves to a lighter shard. Order books cannot migrate between logs, so the move is a
remove-and-relist:
1. Prefer end of day. Intraday it is an emergency procedure announced to participants.
2. Halt the symbol on the old shard; announce. Then `DELETE /api/symbols/<id>` (state REMOVED: every
   resting order is canceled with `SYMBOL_REMOVED`, participants get the reports).
3. Change the symbol's shard in the control plane database (the only copy of the reference data). Gateways
   pick it up from the symbol directory (`GET /internal/v1/symbols`, polled every `lmb.symbols.pollMs`) and from
   the new shard's `SymbolDefined`; consolidators need a restart.
4. Define it on the new shard (`POST /api/symbols` -> `SymbolDefinition`), start in AUCTION_CALL, let
   participants re-enter orders, uncross, continue.
5. Risk: the firm's per-shard budgets rebalance from `RiskLimitApplied` (allocator). Positions for the
   symbol stay on the old shard for the rest of the day (contract: risk is per shard).
Design the shard map so that the top symbols by message rate are spread out from the start; keep 30 %
headroom per shard (section 6).

### 4.8 Teams, members and keys

`scripts/lmb-team` (python3, no dependencies) talks to the access service's operators' API and, when
registering a team, to the control plane for its risk limits. Production:

```bash
kubectl -n lmb port-forward pod/lmb-access-0 9750 &      # or: ssh -L 9750:127.0.0.1:9750 access-az-a-01
export LMB_ACCESS_TOKEN_FILE=~/.lmb/access-token LMB_CONTROLPLANE_TOKEN_FILE=~/.lmb/controlplane-token
export LMB_CONTROLPLANE_URL=http://<controlplane>:9700
```

| Task | Command |
|---|---|
| New team, one session and key per member | `lmb-team register 400 "Delta Quant" --member alice --member bob --tier restricted --credit-limit <cents> --max-position <shares>` |
| Another member | `lmb-team add-member 400 carol` |
| Panic key (cancel only) / drop copy key | `lmb-team issue-key 400 --scopes CANCEL` / `--scopes DROP_COPY` |
| Planned rotation | `lmb-team rotate <keyId> --grace-hours 24` (both keys work for 24 h, then the old one's connections end) |
| Leaked key | `lmb-team revoke <keyId>`, then `lmb-team issue-key ...`; the connections end within about 3 s |
| Suspend a team's access | `lmb-team disable 400` (ends every session; orders are canceled where cancel-on-disconnect is on: also `cp -X POST $CP/api/firms/400/kill?cancelOrders=true` to be sure) |
| Promote a bot | `lmb-team set-tier 400 bot` or `set-session-tier <sessionId> bot` (effective at the next logon) |
| Who did what | `lmb-team audit 50` |

Keys are printed once: hand them over on the spot (a password manager share, not chat). Only their SHA-256
is stored, so a lost key is revoked and reissued, never recovered.

Operator tokens (both admin APIs): generate a token, keep it in `~/.lmb/`, and add its hash to the
`lmb-operators` secret (k8s) or `/etc/lmb/operators/<service>` (bare metal):

```bash
tok=$(openssl rand -base64 32 | tr -d '=+/' ); echo "$tok" > ~/.lmb/access-token; chmod 600 ~/.lmb/access-token
printf '%s %s\n' "$USER" "$(printf '%s' "$tok" | sha256sum | cut -d' ' -f1)"   # line for the operators file
```

The services read the file at start; restart the access service and control plane instances one at a time to
pick up a new operator (any instance serves either API). The service token (`access-service-token`) is shared by
the access service, gateways and post-trade: rotate it by updating the secret and restarting all three
(gateways keep their snapshot meanwhile, so the order path is unaffected).

### 4.9 Trading calendar: yearly holidays and missed days

The default calendar is Paris time, Mon-Fri: pre-open 07:00, opening auction 07:15, continuous 09:00, closing
auction 17:30, close 17:35, day roll 19:00 (docs/modules/controlplane.md). Holidays and half days are per-date
overrides, loaded once a year (in December, for the next year) with `scripts/lmb-calendar` (python3, no dependencies;
`LMB_CONTROLPLANE_URL`, `LMB_CONTROLPLANE_TOKEN[_FILE]`):

| Task | Command |
|---|---|
| Preview, then load next year's Euronext Paris closures (1 Jan, Good Friday, Easter Monday, 1 May, 25-26 Dec) and half days (24 and 31 Dec: closing auction 14:00, close 14:05) | `lmb-calendar holidays --year 2027 --dry-run`, then without `--dry-run` (idempotent; weekend dates skipped) |
| See the overrides | `lmb-calendar list --year 2027` |
| Extra closure / special hours | `lmb-calendar set 20270614 --closed --note "..."`, `lmb-calendar set <date> --close-auction 15:00 --close 15:05` |
| Back to the defaults | `lmb-calendar delete <date>` |

**After a missed or lost day** (control plane, a shard or the whole venue down for one or several trading days, a
day roll missed): nothing to do by hand. When the control plane leads again and a shard is reachable, a shard whose
trading date is older than the calendar's is rolled straight to the current date, whatever the time (its resting
orders expire, positions carry over), then the calendar or enforcement opens it at the current phase. Until its roll
nothing opens it. Watch for it: WARN `shard N rolled late ... (K trading days skipped)` in the control plane log,
`lmb_controlplane_late_day_rolls` / `lmb_controlplane_skipped_trading_days` per shard, and
`lmb_controlplane_shard_trading_date` against `lmb_controlplane_calendar_trading_date`. A manual `POST /api/dayroll`
is refused while a calendar timer is still to fire on that shard (within `leadMs`, 5 min, of a phase).

**Soak tests only**: `lmb.controlplane.calendar.cycleSec=36` makes every 36 s a trading day (100 days an hour) with
real day rolls, closes and statements; refused unless `lmb.controlplane.allowDefaultTokens=true`.

### 4.10 After a lost day

A trading day is lost when the venue or a component is down for one or several trading days, a day roll is
missed, or a day's events are no longer retained (`lmb.events.retention.days`). Nothing is restarted or edited by
hand; every component comes back at the next trading day by itself:

- **Shards**: rolled late, straight to the calendar's date (orders expire, positions carry over), then opened at the
  current phase (4.9). A stale calendar timer is refused (`EXPIRED_TRANSITION`), never replayed.
- **Members**: one whose log ends before its peers' log start is re-seeded from a snapshot at start
  (`lmb_cluster_reseeded` = 1); a running one exits with status 3 and systemd restarts it.
- **Consumers**: a purged cursor reopens at the earliest retained event (control plane, ledger, post-trade sinks,
  drop copy catch-up) or at the day start (gateway, market data), records the gap and goes on. Purged events are
  not backfilled. A member purges only ranges the archiver confirmed (`requireArchived=true`), so every purged
  event is in bucket `lmb-worm`, key `events/shard-<S>/<yyyymmdd>/<firstSeq>-<lastSeq>.events.gz` (`<yyyymmdd>` =
  the trading day; normally one object per shard and day, covering `[D_prev+1 .. D]`). The Raft log of that day goes
  under `raftlog/shard-<S>/<yyyymmdd>/` (archiver stage in progress: until it lands the Raft log is held, never
  purged). Fetch a day with 4.11 ("Reading a day"); no consumer reads the bucket back
  (section 10). With the gate off (`requireArchived=false`: tests, the soak) purged events exist nowhere.

| Alert (severity) | Means | Check | Do |
|---|---|---|---|
| `LmbShardRolledLate` (info) | the control plane rolled a shard outside its scheduled roll | control plane WARN `shard N rolled late`, `lmb:skipped_trading_days:increase24h` | nothing; note the skipped dates |
| `LmbShardOnStaleTradingDate` (warning) | a shard's date is older than the calendar's for 15 min | `cp $CP/api/shards`, `LmbControlPlaneLockHolders`, `LmbShardNoLeader`, control plane log | bring the shard or control plane back; the late roll follows. `POST /api/dayroll` only if it is refused for no reason (not within 5 min of a phase) |
| `LmbConsumerStreamTooOld` (info) | `consumer` was down longer than the event retention and skipped the purged events | its log (first retained seq); for the gateway, readiness | nothing; ledger and post-trade alert separately |
| `LmbDaySnapshotMissed` (warning) | the latest roll has no snapshot on a member, or one was missed / failed in 24 h | node log `day snapshot`, `lmb_cluster_day_snapshot_date`, disk | `ClusterTool <cluster-dir> snapshot` on the leader (4.2 step 4) |
| `LmbLogPurgeFailing` (warning) | Raft log purge passes fail (retried); disk grows | node log, `lmb_cluster_log_start_position`, disk, permissions | fix the cause; the next pass purges |
| `LmbMemberLogBehindPeers` (warning) | a running member cannot catch up from its peers' logs | systemd `Restart=on-failure`, the unit's exit status 3, `lmb_cluster_reseeded` | restart it; if re-seeding fails, replace it (4.5) |
| `LmbLedgerGap` (warning) | the ledger's cursor was purged: `ledger_gap` row, positions adopted at the next day start | `ledger_gap`, `ledger_reconciliation` (`adjusted` = true), statements with `gap` = true / `gaps.txt` | tell the firms which statements miss events |
| `LmbLedgerReconciliationMismatch` (warning) | a ledger position differs from the matcher's day-start header outside a gap | `ledger_reconciliation` (`adjusted` = false), ledger WARN | report it as a bug with the rows; the ledger keeps its own |
| `LmbPostTradeSinkGap` (warning) | sink `sink` skipped a purged range | `pt_gap` (trade store), `Gap` records (surveillance file / Kafka), sink log | tell the consumers of that sink (ClickHouse, WORM, clearing) |
| `LmbDropCopyCursorClamped` (warning) | a drop copy client's cursor was purged; its catch-up starts at the earliest retained event (PossResend=Y) | post-trade WARN with the CompID | tell the firm; the trade store has the missing fills |
| `LmbMarketDataShardWaitingForRoll` (warning) | the publisher found a shard's day start unreadable; its symbols are silent | publisher WARN `no longer retained` | nothing; the shard's next roll restores them |
| `LmbMarketDataCheckpointDiscarded` (info) | a publisher checkpoint was older than the day or ahead of the stream | publisher log | nothing (that shard is read from its day start) |
| `LmbLedgerStatementsLate` (warning) | statements wait on a shard | `lmb_ledger_statement_dates_waiting{shard}` | bring the shard back (4.2 step 2) |

### 4.11 S3 archive

Each night every member's closed trading days go to the write-once bucket `lmb-worm` (Object Lock), which is the
system of record for past days; nothing local is purged before it is there (`docs/modules/archiver.md`,
`objectstore.md`, `cluster.md` 5.4 and 7).

**Who.** One archiver per host that runs members (`lmb-archiver.service` hosted and bare metal, a sidecar per
member pod on Kubernetes, `archiver-0` locally). It reads the
members' files offline (`events/`, `archive/`; the members keep running), uploads inside `lmb.archiver.window`, and
after each confirmed object appends a line to the member's `<memberDir>/archived.log` (`events`, `raft` or `snapshot`:
range or position, key, sha). The member re-reads that file at every purge pass: a new line releases the purge
without a restart. The archiver is its only writer; never edit it by hand.

**Objects** (`<yyyymmdd>` = the trading day the content belongs to, `00000000` before the first roll; one closed day
per shard = one unit):

| Key in `lmb-worm` | Content |
|---|---|
| `events/shard-<S>/<yyyymmdd>/<firstSeq>-<lastSeq>.events.gz` | the day's events `[D_prev+1 .. D]` as the event stream serves them (gzip: `LMBEV001`, shardId i32, tradingDate i32, firstSeq i64, lastSeq i64, little endian, then `[length i32 LE][event]` per event). A member holding only part of the day uploads the range it holds. |
| `raftlog/shard-<S>/<yyyymmdd>/<startPos>-<endPos>.raft.gz` | the committed Raft log between the previous and this day snapshot (`day-snapshots.txt`), with a header naming shard, terms and positions |
| `raftlog/shard-<S>/<yyyymmdd>/snapshot-<logPosition>.gz` | that day snapshot's service and consensus-module recordings |

Every object carries user metadata `content-sha256` (SHA-256 of the **uncompressed** content) plus `kind`, `shard`,
`trading-date` and the range. Events are identical on every member, so every member's archiver tries every unit: the
first uploads, the others get `ALREADY_PRESENT` and write their own ledger line. The `raftlog/` units are the
archiver's next stage (in progress; if their content differs between members, their keys gain a `member-<M>/` level
and archiver.md says so). Until they land, every member's Raft log purge stays held: the disk grows by each day's
log, and `lmb_cluster_log_purge_held_bytes` > 0 is expected.

Health (labels `shard`, `member`): `lmb_archiver_last_archived_date` (yyyymmdd) is the previous trading date by
the end of the window; `lmb_archiver_pending_units` is 0 after the window; `lmb_archiver_last_success_timestamp_seconds`
moves each night; `lmb_archiver_failures_total`, `_conflicts_total`, `_source_changed_total` flat;
`lmb_archiver_backoff_seconds` 0; `lmb_archiver_in_window` 1 inside the window. On the members:
`lmb_cluster_purge_held_segments` and `lmb_cluster_log_purge_held_bytes` fall back after each night.

| Watches | Means | Check | Do |
|---|---|---|---|
| `LmbArchiverBehind`, `LmbArchiverDayNotArchived`: `lmb_archiver_last_success_timestamp_seconds` old, `lmb_archiver_pending_units` > 0 after the window, no scrape | archiver down or behind | `systemctl status lmb-archiver`, `journalctl -u lmb-archiver`, `lmb_archiver_in_window`, `_source_changed_total` | start it; it restarts forever on its own. A missed night is caught up the next one (oldest first). To catch up now: `LMB_ARCHIVER_WINDOW=` (empty = always) in `/etc/lmb/instances/archiver-0.env`, `systemctl restart lmb-archiver`, remove the line and restart once `pending_units` is 0 (uploads are `Nice`/idle IO, but they read the disk during trading) |
| `LmbArchiverFailing`: `lmb_archiver_failures_total` rising, `lmb_archiver_backoff_seconds` > 0 | store errors (credentials, endpoint, network, bucket); the round stops and retries with backoff (5 s doubling to 300 s); the process never exits | archiver WARN `archive store error; retrying in N s`; the cause names `bucket/key`: `access denied (check credentials...)` = key, secret, policy or the bucket's region; a timeout or connection refused = endpoint or network; a signature / `RequestTimeTooSkewed` error = the VM's clock. Reproduce with the archiver's key (below: `aws s3 ls s3://lmb-worm/`) | fix the key (rotation below), `/etc/lmb/s3.env` (endpoint off the VM, region, path style) or the network, then `systemctl restart lmb-archiver` (env files are read at start). Nothing is lost meanwhile: purges wait |
| `LmbArchiveConflict` (page): `lmb_archiver_conflicts_total` > 0 | an object already exists under the unit's key with another `content-sha256`; no ledger line, so the member keeps that range (safe) and goes on with later days | archiver ERROR naming both shas and the member. Every member conflicts: the object came from elsewhere (another venue or a test writing to the same bucket, a manual upload). All members but one: the one whose upload made the object (archiver log) diverges: replayer divergence, `VerifyMain` on a copy of its dir (4.3) | a diverging member is a bug: keep its data, replace it (4.5). A wrong object: copy it aside, delete it (GOVERNANCE: `aws s3api delete-object --bucket lmb-worm --key <key> --version-id <v> --bypass-governance-retention` with an admin key, never the archiver's); the next round uploads the right one. Under COMPLIANCE it cannot be deleted: that range stays held on the members; escalate |
| `LmbPurgeHeld`: `lmb_cluster_purge_held_segments` > 0 or `lmb_cluster_log_purge_held_bytes` growing for days, disk filling | a purge waits for the bucket | node WARN once per roll naming the held ranges and `archived.log`; `tail <memberDir>/archived.log`; the archiver rows above; archiver WARN `events [a..b] wait: the trading date of that day is unknown here` (a member holding only part of its oldest day needs a peer's object for the date); snapshots outside `day-snapshots.txt` (periodic or manual) are never purged | fix the archiver; the next pass purges. Raft log held until the `raftlog/` stage lands: expected (budget it). Last resort when the disk will fill before the bucket is back: add disk. `requireArchived=false` on the members (rolling restart, 4.3) purges days that are **not** in the bucket: they are then lost for good; set it back to true at once |

**Reading a day from the bucket** (an audit, a lost consumer, a replay by hand). With the archiver's key, read-only
use is safe (it cannot delete):

```bash
set -a; . /etc/lmb/s3.env; . /etc/lmb/archiver.env; set +a
export AWS_ACCESS_KEY_ID=$LMB_S3_ACCESSKEY AWS_SECRET_ACCESS_KEY=$LMB_S3_SECRETKEY AWS_DEFAULT_REGION=$LMB_S3_REGION
aws s3 ls --endpoint-url "$LMB_S3_ENDPOINT" s3://lmb-worm/events/shard-0/                       # the days held
aws s3 cp --endpoint-url "$LMB_S3_ENDPOINT" --recursive s3://lmb-worm/events/shard-0/20261201/ day/
aws s3api head-object --endpoint-url "$LMB_S3_ENDPOINT" --bucket lmb-worm \
    --key events/shard-0/20261201/<first>-<last>.events.gz --query Metadata    # content-sha256, range
gunzip -c day/<first>-<last>.events.gz | sha256sum                             # must equal content-sha256
# MinIO client instead: mc alias set lmb "$LMB_S3_ENDPOINT" "$LMB_S3_ACCESSKEY" "$LMB_S3_SECRETKEY"
#   mc ls lmb/lmb-worm/events/shard-0/ ; mc cp --recursive lmb/lmb-worm/events/shard-0/20261201/ day/ ; mc stat <object>
```

Locally (lite) the same objects are plain files: `data/local/s3/lmb-worm/<key>` with `<key>.meta` (the sha);
`--full`: `mc alias set lmb http://127.0.0.1:9002 lmb-local lmb-local-secret`. The Raft log of a day is under
`raftlog/shard-<S>/<yyyymmdd>/` the same way. Decoding: the events format is above (Java:
`io.lmb.archiver.EventDayFormat.Reader`; no CLI). Nothing replays a day from the bucket into a consumer, a member or
`VerifyMain` yet (section 10): put back by hand only what you can read.

**Credential rotation** (one key per service; the archiver's on `lmb-worm`, post-trade's on `lmb-exports`):
create the new key with the same policy; write it to `/etc/lmb/archiver.env` (or `posttrade.env`,
`LMB_S3_ACCESSKEY`/`LMB_S3_SECRETKEY`); `systemctl restart lmb-archiver` (any time: an upload cut short is redone,
answered `ALREADY_PRESENT` if it had landed) or `systemctl restart lmb@posttrade-0` (after the close: drop copy
sessions reconnect; sinks resume from their cursors); check `lmb_archiver_failures_total` /
`lmb_posttrade_export_failures` stay flat over the next round or pass; then revoke the old key. An endpoint or
provider change is the same with `/etc/lmb/s3.env` (the new bucket must already hold what the members purge
against: copy the old bucket first, or the members' `archived.log` lines point at objects that are gone).

### 4.12 Trade files

Post-trade's trade store (`pt_trade`, `pt_fill` in PostgreSQL, H2 locally) writes one anonymised file per firm and
day plus a tape to bucket `lmb-exports` (`lmb.posttrade.export.enabled=true` in every shipped profile;
`docs/modules/posttrade.md`). Clients will later download them through presigned URLs (not done).

- **When.** A trading date D is over once every shard's trade-store cursor has passed a `DayRolled` to a later date
  (the ledger's statement rule): normally a few minutes after the last shard's roll (19:00 Paris + one
  `lmb.posttrade.export.intervalMs` pass, 60 s). A shard that is down or stops rolling holds D and every later date
  back. Each pass exports, oldest first, the dates that are over, have rows and are not yet in `pt_export_day`, on
  its own thread: a failing export never stalls the sinks.
- **What.** `trades/<yyyymmdd>/firm-<firmId>.csv.gz` per firm with fills that day, and `trades/<yyyymmdd>/tape.csv.gz`
  (always; header only when the date has fills but no trades). Gzip CSV, header row, `\n`. Firm file:
  `time_utc,ts_ns,shard,symbol_id,side,price_cents,quantity,cl_ord_id,exec_id,liquidity` (only the firm's own fills:
  no counterparty, session or order; side `B`/`S`, liquidity `M`/`T`/`A`/`N`). Tape:
  `time_utc,ts_ns,symbol_id,price_cents,quantity,aggressor_side,auction` (every trade, no firm identifiers;
  aggressor `B`/`S`/empty, auction `Y`/`N`). Metadata `content-sha256` (uncompressed), `trading-date`, `rows`.
  Done dates: `pt_export_day(trading_date, trades, fills, firms, exported_ts_ns)`.
- **Health** (alerts `LmbTradeExportBehind`, `LmbTradeExportFailing`, `LmbTradeExportConflict`; `LmbTradeStorePurgeable`
  is info only while the purge is off). `lmb_posttrade_export_last_date` = the previous trading date after the roll;
  `lmb_posttrade_export_pending_days` 0; `lmb_posttrade_export_failures` and `_export_conflicts` flat. Failures
  (bucket, credentials, database): WARN, the pass stops and retries (1 s doubling to 5 min); fix as in 4.11
  (post-trade's key in `/etc/lmb/posttrade.env`). A conflict (the key exists with other content): ERROR once per key,
  the date stays not done (retried each pass, its rows never purged), later dates go on.

**Re-running a date** (a file deleted or wrong, a conflict resolved): the pass re-exports any date with rows that
has no `pt_export_day` row; identical content is answered `ALREADY_PRESENT`, so a re-run is harmless.

```sql
DELETE FROM pt_export_day WHERE trading_date = 20261201;   -- psql lmb; the next pass (60 s) exports it again
```

If the content changed (rows added after a late gap, a fix), first move the date's objects out of
`lmb-exports/trades/<yyyymmdd>/` (no Object Lock there), or the pass reports a conflict. Never re-run a date whose
rows were already purged: it exports nothing and the bucket copy is the only one.

**Retention (30 days, off).** A date is purgeable when its export is done and it is more than
`lmb.posttrade.tradestore.retentionDays` (30) calendar days before the latest trading date in the store (not the
wall clock: a stopped venue deletes nothing). With `lmb.posttrade.tradestore.purgeEnabled=false` (the default and
every shipped profile) nothing is deleted: INFO `trade store retention disabled ... would delete ...` once per day
and `lmb_posttrade_store_purgeable_rows`. To enable it later:

1. Check every purgeable date is in the bucket: `SELECT * FROM pt_export_day ORDER BY trading_date` and
   `aws s3 ls --recursive s3://lmb-exports/trades/` (keys and sizes); `lmb_posttrade_export_conflicts` flat.
2. Take a dump first (`lmb-hosted-pgdump.service`, 2.5).
3. `lmb.posttrade.tradestore.purgeEnabled=true` in the topology (hosted: `topology-hosted.properties`; `check.py`
   then warns), `systemctl restart lmb@posttrade-0` after the close.
4. The next pass deletes, one transaction per date, the `pt_trade`/`pt_fill` rows of the purgeable dates (INFO
   `trade store retention: deleted trading date D (...)`, `lmb_posttrade_store_purged_rows`). Never `pt_cursor`,
   `pt_gap`, `pt_export_day`, the files, the ledger's tables or the event stream. Afterwards the files are the only
   copy of those fills (drop copy catch-up reads the event stream, not the store).

---

## 5. DR activation and the honest RPO

`ClusterBackupMain` in region D copies each shard's log asynchronously. **RPO is not zero for a region
loss**: it is the backup lag at the moment of failure, normally well under a second, bounded by the
`LmbDrBackupLagHigh` alert (5 s). Inside the primary region RPO is 0 (quorum commit before any output).
Trades in the lost window may already have been reported to participants (acks and fills leave only
after quorum commit in region P, which is exactly why they can be missing from D): reconciliation
against participants' drop copies and the clearing feed is part of activation, not an afterthought.

Activation (decided by the incident lead, not automatic):
1. Declare: primary region unreachable for > N minutes, or ordered. Halt is implicit (nothing trades).
2. **Fence region P** first: block participant access and inter-region links to P so a partially alive
   primary cannot keep trading (split brain across regions is the worst outcome). Confirm.
3. Stop the backups; record each shard's last `eventSeq` in region D. That is the recovery point; the
   difference from the last `eventSeq` seen by downstream systems (Kafka mirror, drop copy, clearing)
   is the data loss to reconcile.
4. Start 3-member shards in region D from the backup data (topology `deploy/prod/topology-dr.properties`;
   the backup directory holds the recording log and snapshots a node can start from; Aeron
   `ClusterTool seed-recording-log-from-snapshot` where needed). Check every shard elects a leader.
5. Start control plane (PostgreSQL replica promoted in D), consolidators, market data, gateways,
   post-trade; replayers verify the recovered logs.
6. Re-open: market-wide halt state, publish the recovery point and the list of trades that the venue
   no longer has but participants may have received (from drop copies / clearing), cancel all resting
   orders if the incident lead decides so, re-open through auctions.
7. Later, rebuild region P as the new DR site (backups running from D), then switch back in a planned
   window.

RTO target: 30 minutes, dominated by the decision and fencing, not by the software (start-up from
backup data takes a few minutes per shard, shards in parallel).

---

## 6. Capacity planning

Sizes from the SBE schema (block lengths + 8-byte header) and Aeron framing (32-byte data frame header,
32-byte cluster session header on ingress, frames aligned to 32 bytes):

| Item | Bytes |
|---|---|
| NewOrder in the Raft log (58 + 8 + 32 + 32, aligned) | 160 |
| Cancel in the log | 128 |
| Event recording per new resting order (ExecutionReport NEW 192 + BookDelta 128 + CommandApplied 128) | ~450 |
| Event recording per fill (adds Trade 128 + 2 ExecutionReports 384 + BookDelta 128) | ~1,100 |
| **Planning figure, per command, per member, log + events** | **~650** |

Storage per day, per member: `commands per shard per day x 650 B`. Example: a venue handling 600 M
messages/day over 16 shards = 37.5 M per shard -> **~24 GB per member per day**, ~1.2 TB/day for all 48
members, plus ~0.4 TB/day of DR backup copies, plus the WORM archive (compresses ~4:1). Keep 5 trading
days on local NVMe (snapshots every night allow purging older segments after WORM upload): 2 x 1.92 TB
PLP NVMe per matcher host with one member, 3.84 TB if two members share a host.

Throughput per shard: the matcher is one thread. Plan from the measured `lmb_cluster_service_time_ns`
p50 (target < 2 us per command, i.e. > 500 k commands/s of raw capacity) but **size so that the busiest
second of the day keeps the shard below 50 % utilisation and the 1-minute peak below 30 %**: openings and
news produce 10-20x the average rate within milliseconds, and queueing delay grows as rho/(1-rho).
Example: 37.5 M commands/day/shard is ~1,600/s average over 6.5 h, opening peaks ~50 k/s: well inside
one shard. A shard reaching 30 % at the 1-minute peak gets a hot-symbol cutover (4.7) or the shard map is
rebalanced at the next end of day. Replication bandwidth per shard: peak commands/s x 160 B x 2 followers
(log) plus event-stream consumers (~450 B x number of consumers: 2 gateways, 2 publishers, control
plane, post-trade, replayer) - ~200 Mbit/s at 50 k/s, size NICs at 25 GbE and above for burst headroom.

Memory per matcher member: heap sized from symbol count x book depth (preallocated pools) - typically
4-8 GB, plus Aeron term buffers (log channel 3 x term length) and archive page cache; 64 GB hosts.

---

## 7. Testing latency and correctness under failure

**Latency.** Measure open-loop (a fixed send schedule, not "send the next when the last was acked"), or
coordinated omission hides every stall. `io.lmb.tools.LoadGeneratorMain` drives gateways; measure
from the client's send timestamp to the report's receive timestamp with HdrHistogram, and compare with
the gateway's `lmb_gateway_ack_latency_ns` and the node's `lmb_cluster_service_time_ns` to attribute
time to network, gateway, consensus and matcher. Report p50/p99/p99.9/max at several fixed rates up to
the knee; latency at saturation is meaningless. On bare metal, timestamp at the NIC (hardware
timestamps) for the external view. Locally, numbers only compare versions on the same laptop.

**Correctness under failure** (run locally with `--members 3`, in staging on the production shape):

| Fault | How | Invariants checked |
|---|---|---|
| Leader crash | `scripts/kill-leader.sh S` (SIGKILL) under load; `--restart-after` | no acked order lost (every ack's order appears in the event stream after failover), `eventSeq` dense and gap-free per shard, no duplicate fills after `possResend` resubmission, failover < 2 s |
| Leader pause (GC/VM stall) | `kill-leader.sh S --signal STOP`, then `kill -CONT` | old leader steps down, no split-brain output, same invariants |
| Follower crash and catch-up | `kill -9` a follower, restart later | catches up, its event stream identical (replayer and `last_event_seq`) |
| Network partition / loss | bare metal: `iptables`/`tc netem loss 5% delay 1ms` between members | no output without quorum; liveness returns after heal |
| Disk full / slow disk | small filesystem, `dm-delay` | node stops cleanly rather than diverging |
| Clock step | `date -s` / PTP fault on the leader | timestamps monotonic per shard (cluster time), no effect on matching order |
| Gateway crash | kill a gateway mid-flow | clients reconnect to the other gateway, get missed reports (`ShardCursor` resume), cancel-on-disconnect applied |
| Whole-system crash | `scripts/local-down.sh --force`, then `local-up.sh` | recovery from logs; replayer: zero divergence; post-trade resumes from cursors without duplicates downstream |

Every run ends with the replayer comparing `CommandApplied.chainHash` for the whole log, and with a
reconciliation of the event stream against drop copy, Kafka and ClickHouse (counts and hashes). A
failure test that only checks "the system came back" is not a correctness test.

**Soak test** (lost days and the S3 archive, 4.9-4.12): `scripts/soak-test.sh` runs the real venue without Docker
(`local-up.sh --shards 1 --members 3`, every service including `archiver-0`; data `data/soak`, report
`data/soak-report/summary.txt`) with the compressed calendar (`--cycle-sec`, 36), event retention 2 days, Raft log
retention 1 day (64 KB log terms and archive segments, so a light flow purges daily), the purge gate on
(`lmb.cluster.purge.requireArchived=true`: retention deletes only what `archived.log` covers), the archiver lite
(buckets as directories under `data/soak/s3`, window empty, `lmb.archiver.pollSec=5`), the trade export
(`lmb.posttrade.export.intervalMs=5000`) and `LoadGeneratorMain` at 10 orders/s, relaunched whenever it ends.
Scenarios (`--only <name>`, repeatable): `normal` (`--days` 10: one trading day per cycle, day snapshots on every
member, ledger days closed and statement files, no gap counter moves; every closed day has its
`events/`, `raftlog/` range and day `snapshot-` objects and an `events`, `raft` and `snapshot` line in every member's
`archived.log`; held metrics and `lmb_archiver_pending_units` back to 0; no member's first event seq or log start
beyond what the bucket holds contiguously from seq 1 / position 0), `venue-down` (4 cycles: late roll straight to
the calendar's date, `skipped_trading_days` = the weekdays in between, trading resumes), `cp-down` (both control
planes down across a close and the next open: no roll meanwhile, then a late roll; `EXPIRED_TRANSITION` lines are
counted, not failed), `consumers` (ledger, post-trade, then market data A down until every member purged past its
cursor: gap counted, catches up, same pid a cycle later), `member` (a follower down two rolls until its peers' log
start passed it: re-seeded or relaunched after exit 3, catches up; then held 0 and nothing purged beyond the
bucket), `cold` (down and up mid-day, then at the roll), `archiver` (`archiver-0` down across two rolls and until
both purges are held: `lmb_cluster_purge_held_segments` and `_log_purge_held_bytes` > 0, no new object, first
event seqs and log starts still within the bucket; restarted: the missed days archived on every member, uploaded
oldest first (object mtimes), held back to 0, first event seq and log start move on). The final checks always run:
all processes alive, every member and the control plane on the calendar's date, no gap counter moved outside the
scenario that causes it, replayer divergence 0 and verified up to the leader's seq, every closed day seen archived
(the re-seeded member excused for the days it missed), the bucket's events contiguous through the latest day start,
held 0, `lmb_archiver_failures` and `_conflicts` 0, the trade export caught up and, per closed date with trades,
`trades/<date>/tape.csv.gz` rows = the date's `pt_trade` rows and the firm files' rows = its `pt_fill` rows
(`posttrade-0` is stopped for the H2 query and relaunched), no `ERROR` line or stack trace in any log (distinct ones
in `errors.txt`). Exit 1 on any failed check; the data dir is kept then. About 45 min; 14 JVMs plus the load
generator, about 2.7 GB.

---

## 8. Files

| Path | What |
|---|---|
| `scripts/local-up.sh`, `local-down.sh`, `local-status.sh`, `local-logs.sh`, `kill-leader.sh` | local system |
| `scripts/lib/local-common.sh` | shared shell helpers (topology, ports, processes, leader detection) |
| `scripts/testing/stub-lmb-run` | JVM-free stand-in for `lmb-run` to rehearse the scripts |
| `scripts/validate-deploy.sh` | validates everything in `deploy/` and `scripts/` without starting services |
| `deploy/local/common.env`, `full.env` | local process configuration layers |
| `deploy/local/docker-compose.yml` + `prometheus/ grafana/ envoy/ postgres/ clickhouse/` | optional infrastructure |
| `deploy/monitoring/metric-names.env` | the one place for raw metric names |
| `deploy/monitoring/render.py`, `slo-*.env`, `generated/` | rules, alerts, dashboard, scrape configs |
| `deploy/prod/` | production topology generator, inventory example, rendered primary and DR topologies |
| `deploy/docker/` | container images (distribution, Aeron C media driver) |
| `deploy/k8s/` | Kubernetes renderer, values, kubelet config, rendered manifests |
| `deploy/baremetal/` | systemd units (including `lmb-fix-tls.service`), Envoy FIX TLS config, host tuning, tuned profile, sysctl, linuxptp, notes |
| `scripts/lmb-team` | operator CLI for teams, members, keys and tiers (access service + control plane) |
| `scripts/lmb-calendar` | operator CLI for calendar overrides; yearly Euronext Paris holiday load (4.9) |
| `scripts/lmb-upgrade` | overnight release: preconditions, verification with the new build, rolling switch, rollback (4.3) |
| `scripts/testing/test-lmb-upgrade`, `stub-upgrade-env` | JVM-free rehearsal of `lmb-upgrade` |
| `deploy/bin/` | production launcher, thread pinning, PTP exporter (used by bare metal and the image) |
| `deploy/hosted/` | small hosted profile (2.5): topology, env (`etc/s3.env`: S3 endpoint), systemd drop-ins and timers, nightly scripts, `install.sh`, `check.py` |
| `deploy/baremetal/systemd/lmb-archiver.service` | the S3 archiver unit (4.11; used by the hosted profile) |
| `scripts/testing/s3-it.sh` | objectstore integration test against a throwaway MinIO container (127.0.0.1:29400) |

---

## 9. What is verified and what is not

See `scripts/validate-deploy.sh` for the checks themselves.

Verified (2026-11-16): every shell script passes `bash -n` (shellcheck is not installed on the build
machine); the whole local orchestration was rehearsed with `scripts/testing/stub-lmb-run` instead of JVMs:
start order and readiness for 2x2 and 2x3 profiles, leader wait, `kill-leader.sh` with relaunch,
`--restart`, failure of a process before readiness (automatic teardown), readiness timeout, SIGKILL
fallback for a process that ignores SIGTERM, `--wipe`, no leftover processes or `/dev/shm` directories;
leader detection from the Prometheus format with a fake `curl`; `--dry-run` against the real
distribution (correctly reports which main classes are not built yet); YAML and JSON files parse;
systemd units pass `systemd-analyze verify` apart from the binaries that do not exist on the build host.

Soak (2026-12-02, `scripts/soak-test.sh`, real JVMs, 1 x 3 plus `archiver-0`, cycle 36 s, 39 trading days from
20261202 to 20270128 in 25 min; 79 checks, 78 passed, the one failure in the soak's own check, see below): normal
days, whole venue and control plane down (late rolls, skipped days counted), ledger, post-trade and market data past the retention (gaps counted, no
crash loop), member re-seeded (on the shard's trading date and day start at once), cold restarts mid-day and at the
roll, archiver down for three days (purges held, nothing purged beyond the bucket, the missed days uploaded oldest
first, both purges resume), every closed day's events, Raft log and day snapshot in the bucket with ledger lines on
every member (also the days a member was down, on the other two), the trade export equal to the trade store for 37
dates (tape rows = `pt_trade`, firm rows = `pt_fill`), replayer clean, no store failure or conflict, no ERROR line
or stack trace in any log. The one failure: `late roll counted` in cp-down asked for at least one skipped day, but
the control plane came back before a second boundary and rolled one day late with none skipped, which is correct;
the check no longer asks for a skipped day (venue-down still checks for at least 3). Bugs the soak found and that were fixed
before this run: Raft log ranges dated `00000000` when the archiver ran two rolls behind, and a re-seeded member's
first segment holding the event purge for ever. The soak uses the file object store (buckets as directories) and
runs only without Docker: PostgreSQL, Kafka, ClickHouse, MinIO and Envoy are not exercised.

S3 archive (2026-12-02): `objectstore` `S3ObjectStoreIT` against MinIO (`scripts/testing/s3-it.sh`: single and
multipart uploads, Object Lock retention, conflicts, bad credentials, unreachable endpoint); `archiver`
`ArchiverClusterTest` and `ArchiveEndToEndTest` (three real members; events, Raft log and snapshot units; purge
released only after archiving; failing store and conflicts; a re-seeded member; replay verified from the bucket
alone); cluster-node `PurgeGateTest`; posttrade `TradeExportTest` (H2 and a local-directory store); the soak above.
The compose MinIO (`bitnamilegacy/minio:2024.10.13`, buckets and Object Lock created by `minio-init`) was started and
removed once with Docker. Not run: real AWS S3 or another provider, the archiver against MinIO in a full start
(`--full`), the hosted unit on a VM, the 4.11 and 4.12 procedures themselves.

Not verified until the modules land: anything involving real JVMs (actual start-up times, RSS against the
3 GB budget, that each service honours the `-D` keys passed, that `ClusterTool list-members` output
parses), the metric names not marked CONFIRMED, `docker compose` and Envoy (Docker may not be run on the
build machine), the Kubernetes manifests against a real API server (no kubectl/helm available; checked
structurally), the Dockerfiles, PromQL semantics (no promtool), and every production tuning value, which
must be measured on the target hardware.

---

## 10. Contract change requests and open items

1. **Replayer metrics port per shard.** `Topology.replayerMetricsPort()` takes no shard, but there is one
   replayer per shard. Local workaround: `-Dlmb.replayer.metricsPort=9900+shard`. Request
   `replayerMetricsPort(shard)` (default 9900 + shard).
2. **Post-trade instances.** Production runs 2 post-trade instances but the topology has single
   `dropCopyFixPort`/`metricsPort` keys; fine on separate hosts only. Request per-instance keys.
3. **DR backup in the topology.** `ClusterBackupMain` reads `lmb.backup.host` etc. outside `Topology`;
   request backup host, ports and metrics port as `Topology` methods so monitoring and manifests can be
   generated from one file.
4. **Zone key.** Request an optional `lmb.shard.S.member.M.zone` in `Topology` (monitoring uses it
   already, `Topology` ignores it).
5. **Metric names** in `metric-names.env` that are not CONFIRMED: commit latency (ingress -> applied),
   election duration, replication lag, matcher busy ratio, snapshot timestamp, gateway in-flight
   capacity, a `shard` label on `lmb_gateway_ack_latency_ns`, market data publish delay, feed gaps and
   staleness, post-trade sink lag, replayer divergence and lag, DR backup lag. Gauges named `*_count`
   that are cumulative would better be counters (`*_total`).
6. **UDP endpoints** for market data (multicast groups A/B), the feed simulator and consolidators are
   not in `Topology`; production needs them in the topology file to generate network plans.
7. **Leader exposure.** Leader detection relies on `lmb_cluster_role`; a stdout line on role change
   (`LMB_ROLE <shard> <member> LEADER`) would make drills observable without metrics.
8. **Lost-day metrics.** `lmb_cluster_day_snapshots_missed`, `_day_snapshot_failures` and `_log_purge_failures`
   are gauges counting since start; the rules use `increase()` on them (correct across restarts, but promtool
   lints it): counters would be cleaner. `lmb_gateway_stream_too_old_total` has no `shard` label.
9. **Artio and surveillance growth (hosted, 2.5).** Nothing in the gateway or post-trade bounds the Artio archive
   and session logs, nor the surveillance day files; the hosted profile wipes Artio state nightly (FIX sequence
   reset) and prunes day files from outside. Request in-process bounds (Artio archive pruning below the oldest
   resendable position, a surveillance retention key) so a crash restart and the nightly reset are the same path.
10. **S3 archive and trade files (4.11, 4.12).**
    - Raft log ranges and day snapshots (`raftlog/...`) are not archived yet: under `requireArchived=true` every
      member's Raft log purge stays held and the disk grows by each day's log until that stage lands
      (`lmb_cluster_log_purge_held_bytes` > 0 everywhere, so a "purge held" alert fires for real meanwhile).
    - No replay from S3: nothing reads `lmb-worm` back (no consumer reopens from the bucket, no member restore, no
      `VerifyMain` or replayer input, no CLI to decode an `.events.gz`); a lost consumer's purged range is in the bucket
      but must be read by hand (4.11).
    - Presigned download URLs of the trade files for clients are not done (`objectstore` has no presign).
    - A member that holds only part of its oldest day waits for a peer's object to learn its date; if no member
      holds the whole day, that range is never archived nor purged. Snapshots outside `day-snapshots.txt`
      (periodic, manual) are never purged.
    - A conflict needs an operator; under COMPLIANCE a wrong object cannot be removed and the range stays held.
    - Trade files: a shard that stops rolling holds every later export (and so retention) back; the exporter fails
      (WARN, counted) until the trade store sink has opened once; a shard added later is not seen until the store
      opens with it; rows written after a gap that purged their `DayRolled` are filed under the previous date;
      retention never deletes files.
    - `lmb-exports` has no Object Lock and no lifecycle; `lmb-worm` lifecycle (deletion after the lock) is the bucket
      owner's decision.
    - The local MinIO is an archived Bitnami build with no security updates (1.2); the lite profile's buckets are
      plain directories without Object Lock.
    - The archiver runs in every profile (local `archiver-0`, hosted and bare metal `lmb-archiver.service` per
      matcher host, Kubernetes a sidecar per member pod); only the local and hosted profiles have been run.
      `scripts/lmb-upgrade` restarts `lmb-archiver.service` when listed (`scripts/testing/test-lmb-upgrade`).
