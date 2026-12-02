#!/usr/bin/env python3
"""Renders Kubernetes manifests for LMB profiles (`prod`, `society`). Standard library only (no Helm).

    python3 deploy/k8s/render.py                    # write deploy/k8s/rendered/<profile>/*.yaml
    python3 deploy/k8s/render.py check              # exit 1 if rendered/ is out of date or checks fail
    python3 deploy/k8s/render.py --profile society  # render or check a single profile

Inputs:
  prod     deploy/prod/site.json + deploy/k8s/values-prod.json -> deploy/k8s/rendered/prod/
  society  deploy/k8s/site-society.json + deploy/k8s/values-society.json -> deploy/k8s/rendered/society/

Outputs per profile: 00-base.yaml (namespace, priority classes, optional storage class, topology
ConfigMap), 10-shards.yaml (per shard: headless Service, StatefulSet with the archiver sidecar,
PodDisruptionBudget), 20-services.yaml (gateways, market data, consolidators, control plane, access,
post-trade, ledger, replayers, network policies), and 30-dr-backup.yaml (when DR/backup is configured).
Secrets are not rendered; create them with your secret manager:
  lmb-secrets          cluster-secret, db-url, db-user, db-password, ledger-db-url, ledger-db-user,
                       ledger-db-password, access-db-url, access-db-user, access-db-password,
                       posttrade-db-url, posttrade-db-user, posttrade-db-password,
                       posttrade-dropcopy-admin-key (optional: disables ALL-firms drop-copy session when absent),
                       access-service-token (gateways and post-trade read the access directory with it),
                       controlplane-service-token (gateways, post-trade and consolidators read the symbol
                       directory, GET /internal/v1/symbols, with it), archiver-s3-access-key,
                       archiver-s3-secret-key, posttrade-s3-access-key, posttrade-s3-secret-key
                       (optional: archiver sidecars and post-trade; without them the AWS SDK default chain)
  lmb-operators        controlplane, access: one `<name> <sha256 of token>` line per operator
  lmb-gateway-tls      tls.crt, tls.key (type kubernetes.io/tls; the key in PKCS#8, e.g. cert-manager
                       privateKey.encoding: PKCS8): gRPC TLS in the gateway, FIX TLS in its Envoy sidecar

Design notes (docs/operations.md 2.3): one StatefulSet per shard, 3 replicas, podManagementPolicy Parallel,
OnDelete updates, no liveness probe on matchers, the Aeron C driver as a native sidecar sharing a
memory-backed /dev/shm, and hard hostname anti-affinity so two members of a shard never share a node.
`prod` adds 3-zone spread, hostNetwork for the latency path, Guaranteed QoS with integer CPUs, hugepages,
and local NVMe PVs; `society` targets a 3-node single-AZ cluster with Burstable QoS and SHARED drivers.
"""
import argparse
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "deploy", "monitoring"))
from render import to_yaml  # noqa: E402  (deploy/monitoring/render.py)

OUT = os.path.join(HERE, "rendered")
PROFILES = {
    "prod": ("deploy/prod/site.json", "deploy/k8s/values-prod.json"),
    "society": ("deploy/k8s/site-society.json", "deploy/k8s/values-society.json"),
}
CLIENT_SERVICES = ("gateway", "marketdata", "consolidator", "controlplane", "posttrade", "ledger", "replayer")
# Launcher / container plumbing vars (deploy/bin/lmb-service, k8s fieldRef), not Java config keys.
NON_KEY_VARS = re.compile(
    r"^LMB_(HEAP|GC|GC_LOG_FILES|GC_LOG_SIZE|TOPOLOGY|DATA_DIR|LOG_DIR|EXTERNAL_DRIVER|"
    r"LARGE_PAGES|JAVA_OPTS|SHARD_ID|MEMBER_ID|INSTANCE_ID|PIN|CPUS|POD_INDEX|AERON_DIR)$"
)
# Keys read only by deploy/monitoring/render.py rather than Java Topology.
MONITORING_KEYS = {"lmb.access.instances", "lmb.feedsim.instances"}


def load(profile):
    site_rel, vals_rel = PROFILES[profile]
    with open(os.path.join(ROOT, site_rel)) as f:
        site = json.load(f)
    with open(os.path.join(ROOT, vals_rel)) as f:
        vals = json.load(f)
    return site, vals


def base_port(s):
    return 20000 + 100 * s


def svc_dns(name, svc, v):
    return f"{name}.{svc}.{v['namespace']}.svc.{v['clusterDomain']}"


def prop_val(val):
    return str(val).lower() if isinstance(val, bool) else str(val)


# ---------------------------------------------------------------------------------------------------
def topology(site, v):
    shards, members = site["shards"], site["membersPerShard"]
    lines = [f"lmb.shards={shards}", f"lmb.members={members}"]
    for s in range(shards):
        for m in range(members):
            lines.append(f"lmb.shard.{s}.member.{m}.host={svc_dns(f'lmb-shard-{s}-{m}', f'lmb-shard-{s}', v)}")
            lines.append(f"lmb.shard.{s}.member.{m}.basePort={base_port(s)}")
    g = v["gateway"]["replicas"]
    lines.append(f"lmb.gateways={g}")
    for i in range(g):
        lines += [f"lmb.gateway.{i}.host={svc_dns(f'lmb-gateway-{i}', 'lmb-gateway', v)}",
                  f"lmb.gateway.{i}.grpcPort=9100", f"lmb.gateway.{i}.fixPort=9200", f"lmb.gateway.{i}.metricsPort=9300"]
    md_n = v["marketdata"]["replicas"]
    lines.append(f"lmb.md.instances={md_n}")
    for i in range(md_n):
        lines += [f"lmb.md.{i}.host={svc_dns(f'lmb-marketdata-{i}', 'lmb-marketdata', v)}",
                  f"lmb.md.{i}.retransmitPort=9500", f"lmb.md.{i}.grpcPort=9510", f"lmb.md.{i}.metricsPort=9520"]
    cons_n = v["consolidator"]["replicas"]
    lines.append(f"lmb.consolidators={cons_n}")
    lines += [f"lmb.consolidator.{i}.metricsPort=9600" for i in range(cons_n)]
    cp_n = v["controlplane"]["replicas"]
    lines.append(f"lmb.controlplane.instances={cp_n}")
    for i in range(cp_n):
        lines += [f"lmb.controlplane.{i}.host={svc_dns(f'lmb-controlplane-{i}', 'lmb-controlplane', v)}",
                  f"lmb.controlplane.{i}.restPort=9700", f"lmb.controlplane.{i}.metricsPort=9710"]
    a = v["access"]["replicas"]
    access_url = f"http://lmb-access-directory.{v['namespace']}.svc.{v['clusterDomain']}:9760"
    lines.append(f"lmb.access.instances={a}")
    for i in range(a):
        lines += [f"lmb.access.{i}.host={svc_dns(f'lmb-access-{i}', 'lmb-access', v)}", f"lmb.access.{i}.adminPort=9750",
                  f"lmb.access.{i}.internalPort=9760", f"lmb.access.{i}.metricsPort=9770"]
    lines += ["lmb.access.operatorsFile=/etc/lmb/operators/access", "lmb.access.allowDefaultTokens=false",
              "lmb.controlplane.operatorsFile=/etc/lmb/operators/controlplane", "lmb.controlplane.allowDefaultTokens=false",
              f"lmb.gateway.access.url={access_url}", f"lmb.posttrade.access.url={access_url}",
              "lmb.gateway.tls.certChain=/etc/lmb/tls/tls.crt", "lmb.gateway.tls.privateKey=/etc/lmb/tls/tls.key",
              # Artio on loopback, the Envoy sidecar owns the FIX port with TLS
              "lmb.gateway.fix.bindHost=127.0.0.1", "lmb.gateway.fix.listenPort=9201"]
    if v["marketdata"].get("tls"):
        lines += ["lmb.md.tls.certChain=/etc/lmb/tls/tls.crt", "lmb.md.tls.privateKey=/etc/lmb/tls/tls.key"]
    lines += ["lmb.posttrade.dropCopyFixPort=9800", "lmb.posttrade.metricsPort=9810", "lmb.ledger.metricsPort=9820",
              "lmb.replayer.metricsPort=9900",
              "lmb.feedsim.instances=0"]
    # S3 archive (docs/operations.md 4.11, 4.12): members purge only what their archiver sidecar confirmed in
    # wormBucket; the trade store exports daily files to exportBucket and keeps every row (purge off)
    worm_bucket = v["archiver"].get("wormBucket", v.get("wormBucket", "lmb-worm"))
    export_bucket = v["archiver"].get("exportBucket", v.get("exportBucket", "lmb-exports"))
    lines += ["lmb.cluster.purge.requireArchived=true", f"lmb.archiver.bucket={worm_bucket}",
              f"lmb.archiver.window={v['archiver']['window']}", "lmb.archiver.zone=Europe/Paris",
              "lmb.posttrade.export.enabled=true", f"lmb.posttrade.export.bucket={export_bucket}",
              "lmb.posttrade.tradestore.retentionDays=30", "lmb.posttrade.tradestore.purgeEnabled=false"]
    for k, val in v.get("topology", {}).items():
        lines.append(f"{k}={prop_val(val)}")
    return "\n".join(lines) + "\n"


def dr_topology(site, v):
    """The DR cluster reaches the primary members through externally published per-member DNS names
    (ExternalDNS or static records for the hostNetwork pods), same ports."""
    lines = [f"lmb.shards={site['shards']}", f"lmb.members={site['membersPerShard']}"]
    for s in range(site["shards"]):
        for m in range(site["membersPerShard"]):
            lines.append(f"lmb.shard.{s}.member.{m}.host=lmb-shard-{s}-{m}.{v['externalDomain']}")
            lines.append(f"lmb.shard.{s}.member.{m}.basePort={base_port(s)}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------------------------------
def res(cpu, mem, huge=None, cpu_limit=None, mem_limit=None):
    req = {"cpu": str(cpu), "memory": mem}
    lim = {"cpu": str(cpu if cpu_limit is None else cpu_limit),
           "memory": mem if mem_limit is None else mem_limit}
    if huge:
        req["hugepages-2Mi"] = huge
        lim["hugepages-2Mi"] = huge
    return {"requests": req, "limits": lim}


def labels(component, extra=None):
    lab = {"app.kubernetes.io/name": "lmb", "app.kubernetes.io/component": component}
    lab.update(extra or {})
    return lab


def aeronmd_sidecar(v, cpu, mem, name, cpu_limit=None, mem_limit=None, rt_caps=None):
    aeronmd_cfg = v.get("aeronmd", {})
    if rt_caps is None:
        rt_caps = v.get("rtCaps", True)
    if "env" in aeronmd_cfg:
        env = [{"name": "AERON_DIR", "value": "/dev/shm/aeron"}]
        env += [{"name": k, "value": prop_val(val)} for k, val in aeronmd_cfg["env"].items()]
        seen = {e["name"] for e in env}
        for k, val in (("AERON_DRIVER_TIMEOUT", "10000"), ("AERON_DIR_DELETE_ON_START", "1")):
            if k not in seen:
                env.append({"name": k, "value": val})
    else:
        mode = "DEDICATED" if isinstance(cpu, int) and cpu >= 3 else "SHARED_NETWORK"
        env = [{"name": "AERON_DIR", "value": "/dev/shm/aeron"},
               {"name": "AERON_THREADING_MODE", "value": mode},
               {"name": "AERON_CONDUCTOR_IDLE_STRATEGY", "value": "backoff"},
               {"name": "AERON_SENDER_IDLE_STRATEGY", "value": "noop"},
               {"name": "AERON_RECEIVER_IDLE_STRATEGY", "value": "noop"},
               {"name": "AERON_SOCKET_SO_RCVBUF", "value": "4194304"},
               {"name": "AERON_SOCKET_SO_SNDBUF", "value": "4194304"},
               {"name": "AERON_RCV_INITIAL_WINDOW_LENGTH", "value": "4194304"},
               {"name": "AERON_DRIVER_TIMEOUT", "value": "10000"},
               {"name": "AERON_DIR_DELETE_ON_START", "value": "1"}]
    caps = {"drop": ["ALL"], "add": ["IPC_LOCK", "SYS_NICE"]} if rt_caps else {"drop": ["ALL"]}
    return {
        "name": "aeronmd", "image": v["aeronmdImage"], "restartPolicy": "Always",
        "env": env,
        "resources": res(cpu, mem, cpu_limit=cpu_limit, mem_limit=mem_limit),
        "startupProbe": {"exec": {"command": ["test", "-f", "/dev/shm/aeron/cnc.dat"]},
                         "periodSeconds": 1, "failureThreshold": 30},
        "securityContext": {"allowPrivilegeEscalation": False, "capabilities": caps},
        "volumeMounts": [{"name": "shm", "mountPath": "/dev/shm"}],
    }


def pod_spec(v, component, cfg, containers, init=None, host_network=True, extra_volumes=None,
             anti_affinity_labels=None, zone_terms=None, spread_labels=None):
    spec = {
        "priorityClassName": "lmb-critical" if host_network else "lmb-standard",
        "terminationGracePeriodSeconds": 60,
        "enableServiceLinks": False,
    }
    if cfg.get("pool"):
        spec["nodeSelector"] = {"lmb.io/pool": cfg["pool"]}
        spec["tolerations"] = [{"key": "lmb.io/dedicated", "operator": "Equal", "value": cfg["pool"], "effect": "NoSchedule"}]
    spec.update({
        "securityContext": {"runAsUser": 10001, "runAsGroup": 10001, "fsGroup": 10001, "runAsNonRoot": True},
        "containers": containers,
        "volumes": [{"name": "config", "configMap": {"name": "lmb-topology"}},
                    {"name": "logs", "emptyDir": {"sizeLimit": cfg.get("logSizeLimit", v.get("logSizeLimit", "20Gi"))}}]
        + (extra_volumes or []),
    })
    if host_network:
        spec["hostNetwork"] = True
        spec["dnsPolicy"] = "ClusterFirstWithHostNet"
    if init:
        spec["initContainers"] = init
    aff = {}
    if anti_affinity_labels:
        aff["podAntiAffinity"] = {"requiredDuringSchedulingIgnoredDuringExecution": [
            {"labelSelector": {"matchLabels": anti_affinity_labels}, "topologyKey": "kubernetes.io/hostname"}]}
    if zone_terms:
        aff["nodeAffinity"] = {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
            {"matchExpressions": [{"key": "topology.kubernetes.io/zone", "operator": "In", "values": zone_terms}]}]}}
    if aff:
        spec["affinity"] = aff
    if spread_labels:
        spec["topologySpreadConstraints"] = [{
            "maxSkew": 1, "minDomains": 3, "topologyKey": "topology.kubernetes.io/zone",
            "whenUnsatisfiable": "DoNotSchedule", "labelSelector": {"matchLabels": spread_labels}}]
    return spec


def lmb_container(v, service, cfg, env, metrics_port, ports, mounts, huge=None, external_driver=True, ready=True,
                  cluster_secret=True, rt_caps=True, client_host=False):
    e = [{"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
         {"name": "LMB_HEAP", "value": cfg["heap"]},
         {"name": "LMB_EXTERNAL_DRIVER", "value": "1" if external_driver else "0"}]
    if client_host:
        e.append({"name": "LMB_CLIENT_HOST", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}})
    if cluster_secret:
        e.append({"name": "LMB_CLUSTER_SECRET", "valueFrom": {"secretKeyRef": {"name": v["secretName"], "key": "cluster-secret"}}})
    if external_driver:
        e.append({"name": "LMB_AERON_DIR", "value": "/dev/shm/aeron"})
    if huge:
        e.append({"name": "LMB_LARGE_PAGES", "value": "1"})
    if cfg.get("gc") and "LMB_GC" not in env:
        e.append({"name": "LMB_GC", "value": cfg["gc"]})
    java_opts = cfg.get("javaOpts", v.get("javaOpts"))
    if java_opts:
        e.append({"name": "LMB_JAVA_OPTS", "value": java_opts})
    gc_log_files = cfg.get("gcLogFiles", v.get("gcLogFiles"))
    if gc_log_files is not None:
        e.append({"name": "LMB_GC_LOG_FILES", "value": str(gc_log_files)})
    gc_log_size = cfg.get("gcLogSize", v.get("gcLogSize"))
    if gc_log_size:
        e.append({"name": "LMB_GC_LOG_SIZE", "value": str(gc_log_size)})
    e += [{"name": k, "value": str(val)} for k, val in env.items()]
    caps = {"drop": ["ALL"], "add": ["IPC_LOCK", "SYS_NICE"]} if rt_caps else {"drop": ["ALL"]}
    c = {
        "name": service, "image": v["image"], "args": [service], "env": e,
        "resources": res(cfg["cpu"], cfg["memory"], huge, cfg.get("cpuLimit"), cfg.get("memoryLimit")),
        "ports": [{"name": n, "containerPort": p, "protocol": proto} for n, p, proto in ports],
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": caps},
        "volumeMounts": [{"name": "config", "mountPath": "/etc/lmb/topology.properties", "subPath": "topology.properties"},
                         {"name": "logs", "mountPath": "/var/log/lmb"}] + mounts,
    }
    if ready:
        c["readinessProbe"] = {"httpGet": {"path": "/metrics", "port": metrics_port}, "periodSeconds": 5, "failureThreshold": 3}
    return c


def member_dir(s, m):
    return f"/var/lib/lmb/cluster-node/shard-{s}-member-{m}"


def archiver_sidecar(v, s, bp):
    """The S3 archiver (docs/modules/archiver.md) as a second container of the member pod. It appends archived.log in
    the member's own directory, so it needs the member's volume read-write (not read-only), and a local PV is shared
    only by pods on the same node: a sidecar follows the member wherever it is scheduled, and a crash restarts the
    sidecar only. The member directory is named explicitly (pod index), so a start before the member created it
    works. Metrics on basePort + 10 (host network: members of two shards may share a node). No readiness probe: an
    archiver down must not make the member unready (PodDisruptionBudget)."""
    a = v["archiver"]
    port = bp + 10
    env = {"LMB_INSTANCE_ID": "0", "LMB_GC": a.get("gc", "g1"), "LMB_ARCHIVER_METRICSPORT": str(port),
           "LMB_S3_REGION": a["s3Region"], "LMB_S3_ENDPOINT": a.get("s3Endpoint", ""),
           "LMB_S3_PATHSTYLE": "true" if a.get("s3PathStyle") else "false"}
    c = lmb_container(v, "archiver", a, env, port, [("arch-metrics", port, "TCP")],
                      [{"name": "data", "mountPath": "/var/lib/lmb"}], external_driver=False, ready=False,
                      cluster_secret=False, rt_caps=False)
    c["env"].insert(0, {"name": "LMB_POD_INDEX", "valueFrom": {"fieldRef": {
        "fieldPath": "metadata.labels['apps.kubernetes.io/pod-index']"}}})
    c["env"].append({"name": "LMB_ARCHIVER_MEMBERDIRS", "value": member_dir(s, "$(LMB_POD_INDEX)")})
    c["env"] += s3_secret_env(v, "archiver")
    return c


def s3_secret_env(v, service):
    """Per-service S3 keys from the secret, optional: without them the AWS SDK default chain (IRSA, pod identity)."""
    return [{"name": k, "valueFrom": {"secretKeyRef": {"name": v["secretName"], "key": f"{service}-{key}", "optional": True}}}
            for k, key in (("LMB_S3_ACCESSKEY", "s3-access-key"), ("LMB_S3_SECRETKEY", "s3-secret-key"))]


def statefulset(v, name, component, replicas, pod_labels, spec, svc_name, pvc=None, metrics_port=None, parallel=True):
    ss = {
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": name, "namespace": v["namespace"], "labels": pod_labels},
        "spec": {
            "serviceName": svc_name, "replicas": replicas,
            "podManagementPolicy": "Parallel" if parallel else "OrderedReady",
            "updateStrategy": {"type": "OnDelete"},
            "persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Retain", "whenScaled": "Retain"},
            "selector": {"matchLabels": pod_labels},
            "template": {"metadata": {"labels": pod_labels,
                                      "annotations": {"prometheus.io/scrape": "true", "prometheus.io/port": str(metrics_port)}},
                         "spec": spec},
        },
    }
    if pvc:
        ss["spec"]["volumeClaimTemplates"] = [{
            "metadata": {"name": "data"},
            "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": pvc[1],
                     "resources": {"requests": {"storage": pvc[0]}}}}]
    return ss


def headless(v, name, sel, ports):
    return {"apiVersion": "v1", "kind": "Service",
            "metadata": {"name": name, "namespace": v["namespace"], "labels": sel},
            "spec": {"clusterIP": "None", "publishNotReadyAddresses": True, "selector": sel,
                     "ports": [{"name": n, "port": p, "protocol": proto} for n, p, proto in ports]}}


def pdb(v, name, sel, max_unavailable=1):
    return {"apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
            "metadata": {"name": name, "namespace": v["namespace"]},
            "spec": {"maxUnavailable": max_unavailable, "selector": {"matchLabels": sel}}}


# ---------------------------------------------------------------------------------------------------
def base_docs(site, v):
    ns = v["namespace"]
    docs = [
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns, "labels": {"pod-security.kubernetes.io/enforce": "privileged"}}},
        {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "lmb-critical"},
         "value": 1000000000, "preemptionPolicy": "Never", "description": "LMB latency path: never preempted by other workloads"},
        {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "lmb-standard"},
         "value": 100000, "description": "LMB support services"},
    ]
    if v.get("createStorageClass", True):
        docs.append({"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": {"name": v["storageClass"]},
                     "provisioner": "kubernetes.io/no-provisioner", "volumeBindingMode": "WaitForFirstConsumer",
                     "reclaimPolicy": "Retain"})
    docs.append({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "lmb-topology", "namespace": ns},
                 "data": {"topology.properties": topology(site, v)}})
    return docs


def shard_docs(site, v):
    docs = []
    n = v["node"]
    members = site["membersPerShard"]
    multi_zone = len(site["primary"]["zones"]) >= members
    rt_caps = n.get("rtCaps", v.get("rtCaps", True))
    huge = n.get("hugepages2Mi")
    driver_mem = n.get("driverMemory", v.get("aeronmd", {}).get("memory", "1Gi"))
    for s in range(site["shards"]):
        bp = base_port(s)
        mport = bp + 9
        sel = labels("node", {"lmb.io/shard": str(s)})
        ports = [("archive-ctl", bp + 0, "UDP"), ("archive-repl", bp + 1, "UDP"), ("ingress", bp + 2, "UDP"),
                 ("consensus", bp + 3, "UDP"), ("log", bp + 4, "UDP"), ("catchup", bp + 5, "UDP"),
                 ("event-ctl", bp + 6, "UDP"), ("archive-resp", bp + 7, "UDP"), ("backup", bp + 8, "UDP"),
                 ("metrics", mport, "TCP")]
        env = dict(n.get("env", {}), LMB_SHARD_ID=str(s))
        if n.get("pin"):
            env["LMB_PIN"] = n["pin"]
        mounts = [{"name": "data", "mountPath": "/var/lib/lmb"}, {"name": "shm", "mountPath": "/dev/shm"}]
        vols = [{"name": "shm", "emptyDir": {"medium": "Memory", "sizeLimit": n["shmSize"]}}]
        if huge:
            mounts.append({"name": "hugepages", "mountPath": "/hugepages"})
            vols.append({"name": "hugepages", "emptyDir": {"medium": "HugePages"}})
        node = lmb_container(v, "node", n, env, mport, ports, mounts, huge=huge, rt_caps=rt_caps)
        arch = archiver_sidecar(v, s, bp)
        driver = aeronmd_sidecar(v, n["driverCpu"], driver_mem, "node",
                                 cpu_limit=n.get("driverCpuLimit"), mem_limit=n.get("driverMemoryLimit"), rt_caps=rt_caps)
        spec = pod_spec(v, "node", n, [node, arch], init=[driver],
                        host_network=n.get("hostNetwork", True), extra_volumes=vols,
                        anti_affinity_labels=sel, spread_labels=sel if multi_zone else None)
        name = f"lmb-shard-{s}"
        docs.append(headless(v, name, sel, ports))
        if v.get("statefulSetPerMember"):
            for m in range(members):
                msel = dict(sel, **{"lmb.io/member": str(m)})
                mspec = json.loads(json.dumps(spec))
                mspec.pop("topologySpreadConstraints", None)
                if multi_zone:
                    mspec.setdefault("nodeSelector", {})["topology.kubernetes.io/zone"] = site["primary"]["zones"][m]
                mspec["containers"][0]["env"].append({"name": "LMB_MEMBER_ID", "value": str(m)})
                for e in mspec["containers"][1]["env"]:
                    if e["name"] == "LMB_ARCHIVER_MEMBERDIRS":
                        e["value"] = member_dir(s, str(m))
                docs.append(statefulset(v, f"{name}-m{m}", "node", 1, msel, mspec, name, (n["storage"], v["storageClass"]), mport))
        else:
            docs.append(statefulset(v, name, "node", members, sel, spec, name, (n["storage"], v["storageClass"]), mport))
        docs.append(pdb(v, name, sel))
    return docs


def service_docs(site, v):
    docs = []
    zones = site["primary"]["zones"]
    multi_zone = len(zones) >= site["membersPerShard"]
    default_driver_mem = v.get("aeronmd", {}).get("memory", "1Gi")
    specs = [
        ("gateway", v["gateway"]["replicas"], [("grpc", 9100, "TCP"), ("fix", 9200, "TCP"), ("metrics", 9300, "TCP")], 9300, True),
        ("marketdata", v["marketdata"]["replicas"], [("retransmit", 9500, "TCP"), ("grpc", 9510, "TCP"), ("metrics", 9520, "TCP")], 9520, True),
        ("consolidator", v["consolidator"]["replicas"], [("metrics", 9600, "TCP")], 9600, True),
        ("controlplane", v["controlplane"]["replicas"], [("rest", 9700, "TCP"), ("metrics", 9710, "TCP")], 9710, False),
        # stateless over its database; the operators' API (9750) listens on loopback: kubectl port-forward
        ("access", v["access"]["replicas"], [("directory", 9760, "TCP"), ("metrics", 9770, "TCP")], 9770, False),
        ("posttrade", v["posttrade"]["replicas"], [("dropcopy", 9800, "TCP"), ("metrics", 9810, "TCP")], 9810, False),
        # exactly one ledger: it is the only writer of its tables
        ("ledger", 1, [("metrics", 9820, "TCP")], 9820, False),
        ("replayer", v.get("replayer", {}).get("replicas", site["shards"]), [("metrics", 9900, "TCP")], 9900, False),
    ]
    for comp, replicas, ports, mport, ext_driver in specs:
        if replicas == 0:
            continue
        cfg = v[comp]
        sel = labels(comp)
        zone = cfg.get("zone") if multi_zone else None
        zone_terms = [zones[0]] if zone == "leader" else [zones[-1]] if zone == "last" else None
        rt_caps = cfg.get("rtCaps", v.get("rtCaps", True))
        env = {}
        c = lmb_container(v, comp, cfg, env, mport, ports,
                          ([{"name": "data", "mountPath": "/var/lib/lmb"}] if cfg.get("storage") else
                           [{"name": "scratch", "mountPath": "/var/lib/lmb"}]) +
                          ([{"name": "shm", "mountPath": "/dev/shm"}]),
                          external_driver=ext_driver, rt_caps=rt_caps,
                          client_host=(comp in CLIENT_SERVICES))
        secret_env = {
            "controlplane": (("LMB_DB_URL", "db-url"), ("LMB_DB_USER", "db-user"), ("LMB_DB_PASSWORD", "db-password"),
                             ("LMB_CONTROLPLANE_SERVICETOKEN", "controlplane-service-token")),
            "access": (("LMB_ACCESS_DB_URL", "access-db-url"), ("LMB_ACCESS_DB_USER", "access-db-user"),
                       ("LMB_ACCESS_DB_PASSWORD", "access-db-password"), ("LMB_ACCESS_SERVICETOKEN", "access-service-token")),
            "gateway": (("LMB_GATEWAY_ACCESS_TOKEN", "access-service-token"), ("LMB_SYMBOLS_TOKEN", "controlplane-service-token")),
            "posttrade": (("LMB_POSTTRADE_DB_URL", "posttrade-db-url"), ("LMB_POSTTRADE_DB_USER", "posttrade-db-user"),
                          ("LMB_POSTTRADE_DB_PASSWORD", "posttrade-db-password"),
                          ("LMB_POSTTRADE_ACCESS_TOKEN", "access-service-token"), ("LMB_SYMBOLS_TOKEN", "controlplane-service-token")),
            "consolidator": (("LMB_SYMBOLS_TOKEN", "controlplane-service-token"),),
        }.get(comp, ())
        c["env"] += [{"name": k, "valueFrom": {"secretKeyRef": {"name": v["secretName"], "key": key}}} for k, key in secret_env]
        extra_vols = []
        if comp in ("controlplane", "access"):
            c["volumeMounts"].append({"name": "operators", "mountPath": "/etc/lmb/operators", "readOnly": True})
            extra_vols.append({"name": "operators", "secret": {"secretName": "lmb-operators", "defaultMode": 0o440}})
        sidecars = []
        if comp == "gateway":
            c["volumeMounts"].append({"name": "tls", "mountPath": "/etc/lmb/tls", "readOnly": True})
            c["ports"] = [p for p in c["ports"] if p["name"] != "fix"]
            extra_vols += [{"name": "tls", "secret": {"secretName": "lmb-gateway-tls", "defaultMode": 0o440}},
                           {"name": "fix-tls", "configMap": {"name": "lmb-fix-tls"}}]
            sidecars.append(fix_tls_sidecar(v))
        if comp == "marketdata" and cfg.get("tls"):
            c["volumeMounts"].append({"name": "tls", "mountPath": "/etc/lmb/tls", "readOnly": True})
            extra_vols.append({"name": "tls", "secret": {"secretName": "lmb-gateway-tls", "defaultMode": 0o440}})
        if comp == "ledger":
            c["env"] += [{"name": k, "valueFrom": {"secretKeyRef": {"name": v["secretName"], "key": key}}}
                         for k, key in (("LMB_LEDGER_DB_URL", "ledger-db-url"), ("LMB_LEDGER_DB_USER", "ledger-db-user"),
                                        ("LMB_LEDGER_DB_PASSWORD", "ledger-db-password"))]
        if comp == "replayer":
            c["env"].append({"name": "LMB_REPLAYER_METRICSPORT", "value": "9900"})
        if comp == "posttrade":  # daily trade files to exportBucket + optional drop-copy admin key
            c["env"].append({"name": "LMB_POSTTRADE_DROPCOPY_ADMINKEY",
                             "valueFrom": {"secretKeyRef": {"name": v["secretName"],
                                                            "key": "posttrade-dropcopy-admin-key", "optional": True}}})
            a = v["archiver"]
            c["env"] += [{"name": "LMB_S3_REGION", "value": a["s3Region"]},
                         {"name": "LMB_S3_ENDPOINT", "value": a.get("s3Endpoint", "")},
                         {"name": "LMB_S3_PATHSTYLE", "value": "true" if a.get("s3PathStyle") else "false"}] + s3_secret_env(v, "posttrade")
        vols = [{"name": "shm", "emptyDir": {"medium": "Memory", "sizeLimit": "2Gi"}}] + extra_vols
        if not cfg.get("storage"):
            vols.append({"name": "scratch", "emptyDir": {"sizeLimit": "50Gi"}})
        init = ([aeronmd_sidecar(v, cfg["driverCpu"], cfg.get("driverMemory", default_driver_mem), comp,
                                 cpu_limit=cfg.get("driverCpuLimit"), mem_limit=cfg.get("driverMemoryLimit"),
                                 rt_caps=rt_caps)]
                if ext_driver else None)
        spec = pod_spec(v, comp, cfg, [c] + sidecars, init=init, host_network=cfg.get("hostNetwork", False), extra_volumes=vols,
                        anti_affinity_labels=sel if comp != "replayer" else None, zone_terms=zone_terms,
                        spread_labels=sel if zone == "spread" else None)
        if zone == "spread":
            spec["topologySpreadConstraints"][0]["minDomains"] = min(replicas, 3)
        name = f"lmb-{comp}"
        docs.append(headless(v, name, sel, ports))
        pvc = (cfg["storage"], cfg.get("storageClass", v["storageClass"])) if cfg.get("storage") else None
        docs.append(statefulset(v, name, comp, replicas, sel, spec, name, pvc, mport))
        if comp in ("gateway", "marketdata", "controlplane", "posttrade", "access"):
            docs.append(pdb(v, name, sel))
    # admin REST for operators (any control plane instance accepts admin calls)
    docs.append({"apiVersion": "v1", "kind": "Service",
                 "metadata": {"name": "lmb-admin", "namespace": v["namespace"]},
                 "spec": {"selector": labels("controlplane"), "ports": [{"name": "rest", "port": 9700, "targetPort": 9700}]}})
    # the access directory the gateways and post-trade poll (any instance answers)
    docs.append({"apiVersion": "v1", "kind": "Service",
                 "metadata": {"name": "lmb-access-directory", "namespace": v["namespace"]},
                 "spec": {"selector": labels("access"), "ports": [{"name": "directory", "port": 9760, "targetPort": 9760}]}})
    docs.append({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "lmb-fix-tls", "namespace": v["namespace"]},
                 "data": {"envoy.yaml": FIX_TLS_ENVOY}})
    docs += network_policies(v)
    return docs


# Envoy terminating TLS for the gateway's FIX port (Artio has no TLS); same listener as
# deploy/baremetal/envoy/fix-tls.yaml with the Secret's file names. Logs (with the participant's address,
# which Artio no longer sees) go to stdout.
FIX_TLS_ENVOY = """admin:
  address: {socket_address: {address: 127.0.0.1, port_value: 15201}}
static_resources:
  listeners:
    - name: fix_tls
      address: {socket_address: {address: 0.0.0.0, port_value: 9200}}
      per_connection_buffer_limit_bytes: 65536
      filter_chains:
        - transport_socket:
            name: envoy.transport_sockets.tls
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext
              common_tls_context:
                tls_params: {tls_minimum_protocol_version: TLSv1_2}
                tls_certificates:
                  - certificate_chain: {filename: /etc/lmb/tls/tls.crt}
                    private_key: {filename: /etc/lmb/tls/tls.key}
          filters:
            - name: envoy.filters.network.tcp_proxy
              typed_config:
                "@type": type.googleapis.com/envoy.extensions.filters.network.tcp_proxy.v3.TcpProxy
                stat_prefix: fix_tls
                cluster: artio
                idle_timeout: 600s
                access_log:
                  - name: envoy.access_loggers.stdout
                    typed_config:
                      "@type": type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StdoutAccessLog
  clusters:
    - name: artio
      type: STATIC
      connect_timeout: 1s
      load_assignment:
        cluster_name: artio
        endpoints:
          - lb_endpoints:
              - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: 9201}}}
"""


def fix_tls_sidecar(v):
    ft = v["gateway"].get("fixTls", {})
    return {
        "name": "fix-tls", "image": v["envoyImage"],
        "args": ["-c", "/etc/envoy/envoy.yaml", "--concurrency", "1", "--log-level", "warn", "--disable-hot-restart"],
        "ports": [{"name": "fix", "containerPort": 9200, "protocol": "TCP"}],
        # Guaranteed QoS in prod (hostNetwork: integer CPUs); configurable/burstable in society
        "resources": res(ft.get("cpu", 1), ft.get("memory", "256Mi"),
                         cpu_limit=ft.get("cpuLimit"), mem_limit=ft.get("memoryLimit")),
        "readinessProbe": {"tcpSocket": {"port": 9200}, "periodSeconds": 5},
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
        "volumeMounts": [{"name": "fix-tls", "mountPath": "/etc/envoy", "readOnly": True},
                         {"name": "tls", "mountPath": "/etc/lmb/tls", "readOnly": True}],
    }


def network_policies(v):
    """Ingress allow-lists for the admin and credential ports. Gateways may run on hostNetwork (reaching
    the access directory and control plane from nodeCidrs) or on the pod network (matched by podSelector);
    operators reach the control plane from the operator namespaces; Prometheus scrapes from the monitoring
    namespace. The control plane's port serves both the operators' API (operator tokens) and the symbol
    directory (service token). The access service's operators' API listens on loopback only (kubectl
    port-forward), whatever the policy."""
    ns = v["namespace"]
    mon = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": v["monitoringNamespace"]}}}
    ops = [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": n}}} for n in v["operatorNamespaces"]]
    nodes = [{"ipBlock": {"cidr": c}} for c in v["nodeCidrs"]]
    cp_clients = ["posttrade"] + (["consolidator"] if v["consolidator"]["replicas"] > 0 else []) + ["gateway"]
    access_clients = ["posttrade", "gateway"]

    def tcp_ports(ps):
        return [{"protocol": "TCP", "port": p} for p in ps]

    def policy(name, comp, rules):
        ing = []
        for frm, ports in rules:
            rule = {"ports": ports}
            if frm:
                rule["from"] = frm
            ing.append(rule)
        return {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                "metadata": {"name": name, "namespace": ns},
                "spec": {"podSelector": {"matchLabels": labels(comp)}, "policyTypes": ["Ingress"],
                         "ingress": ing}}
    return [
        policy("lmb-controlplane-ingress", "controlplane", [
            (ops + [{"podSelector": {"matchLabels": labels("controlplane")}}], tcp_ports([9700])),
            (nodes + [{"podSelector": {"matchLabels": labels(c)}} for c in cp_clients], tcp_ports([9700])),
            # Ephemeral Aeron UDP reply/MDC streams from hostNetwork shard nodes carry Cilium's
            # reserved `remote-node` identity, which k8s ipBlock/podSelector cannot match.
            ([], [{"protocol": "UDP"}]),
            ([mon], tcp_ports([9710]))]),
        policy("lmb-access-ingress", "access", [
            (nodes + [{"podSelector": {"matchLabels": labels(c)}} for c in access_clients], tcp_ports([9760])),
            ([mon], tcp_ports([9770]))]),
    ]


def dr_docs(site, v):
    b = v["backup"]
    sel = labels("backup")
    ns = v["namespace"]
    rt_caps = b.get("rtCaps", v.get("rtCaps", True))
    c = lmb_container(v, "backup", b, {}, 9910, [("metrics", 9910, "TCP")],
                      [{"name": "data", "mountPath": "/var/lib/lmb"}, {"name": "shm", "mountPath": "/dev/shm"}],
                      ready=False, rt_caps=rt_caps)
    c["env"].append({"name": "LMB_BACKUP_HOST", "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}}})
    c["volumeMounts"][0]["name"] = "dr-config"
    driver = aeronmd_sidecar(v, b.get("driverCpu", 2), b.get("driverMemory", "1Gi"), "backup",
                             cpu_limit=b.get("driverCpuLimit"), mem_limit=b.get("driverMemoryLimit"), rt_caps=rt_caps)
    spec = pod_spec(v, "backup", b, [c], init=[driver], host_network=b.get("hostNetwork", True),
                    extra_volumes=[{"name": "shm", "emptyDir": {"medium": "Memory", "sizeLimit": "4Gi"}},
                                   {"name": "dr-config", "configMap": {"name": "lmb-topology-dr"}}],
                    anti_affinity_labels=sel)
    return [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "lmb-topology-dr", "namespace": ns},
         "data": {"topology.properties": dr_topology(site, v)}},
        headless(v, "lmb-backup", sel, [("metrics", 9910, "TCP")]),
        statefulset(v, "lmb-backup", "backup", site["shards"], sel, spec, "lmb-backup", (b["storage"], v["storageClass"]), 9910),
    ]


def outputs(profile):
    site_rel, vals_rel = PROFILES[profile]
    site, v = load(profile)
    header = f"# GENERATED by deploy/k8s/render.py from {site_rel} and {vals_rel}. Do not edit.\n"

    def multi(docs):
        return header + "".join("---\n" + to_yaml(d) + "\n" for d in docs)
    out = {
        "00-base.yaml": multi(base_docs(site, v)),
        "10-shards.yaml": multi(shard_docs(site, v)),
        "20-services.yaml": multi(service_docs(site, v)),
    }
    if "dr" in site and "backup" in v:
        out["30-dr-backup.yaml"] = multi(dr_docs(site, v))
    out["kustomization.yaml"] = header + "---\n" + to_yaml({
        "apiVersion": "kustomize.config.k8s.io/v1beta1",
        "kind": "Kustomization",
        "metadata": {"name": f"lmb-rendered-{profile}"},
        "resources": sorted(out.keys()),
    }) + "\n"
    return out


# ---------------------------------------------------------------------------------------------------
def java_literals():
    lits = set()
    for path in glob.glob(os.path.join(ROOT, "*", "src", "main", "java", "**", "*.java"), recursive=True):
        with open(path, encoding="utf-8") as f:
            lits.update(re.findall(r'"([^"\\\n]*)"', f.read()))
    return lits


def key_known(key, lits):
    if key in lits:
        return True
    parts = re.split(r"\.(\d+)\.", key)  # lmb.shard.0.member.1.host -> lmb.shard, 0, member, 1, host
    if len(parts) == 1:
        return False
    names = parts[0::2]
    if names[0] + "." not in lits:
        return False
    for n in names[1:]:
        if not ({"." + n + ".", "." + n, n, n + "."} & lits):
            return False
    return True


def mem_gib(s):
    s = str(s).strip()
    units = {"Ki": 1.0 / (1024 * 1024), "Mi": 1.0 / 1024, "Gi": 1.0, "Ti": 1024.0,
             "K": 1e3 / (1024 ** 3), "M": 1e6 / (1024 ** 3), "G": 1e9 / (1024 ** 3)}
    for suf, mult in units.items():
        if s.endswith(suf):
            return float(s[:-len(suf)]) * mult
    return float(s) / (1024 ** 3)


def structural_checks(profile, site, v, files, lits=None):
    """Profile-aware structural and Java config-key checks."""
    import yaml  # PyYAML, only for the checks
    if lits is None:
        lits = java_literals()
    env_of = {k.upper().replace(".", "_").replace("-", "_"): k for k in lits if k.startswith("lmb.")}
    relaxed = profile == "society" or bool(v.get("relaxed"))
    multi_zone = len(site["primary"]["zones"]) >= site["membersPerShard"]
    problems = []
    statefulsets = []
    topo_props = {}
    keys_checked = 0

    for fname, text in files.items():
        for d in yaml.safe_load_all(text):
            if not d:
                continue
            where = f"{profile}/{fname}:{d.get('kind')}/{d.get('metadata', {}).get('name')}"
            for k in ("apiVersion", "kind", "metadata"):
                if k not in d:
                    problems.append(f"{where}: missing {k}")
            if d.get("kind") == "ConfigMap" and d.get("metadata", {}).get("name") == "lmb-topology":
                seen_keys = set()
                for line in d.get("data", {}).get("topology.properties", "").splitlines():
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    k, _, val = line.partition("=")
                    k = k.strip()
                    topo_props[k] = val.strip()
                    keys_checked += 1
                    if k in seen_keys:
                        problems.append(f"{where}: duplicate key {k}")
                    seen_keys.add(k)
                    if not k.startswith("lmb."):
                        problems.append(f"{where}: {k} is not an lmb.* key")
                    elif k not in MONITORING_KEYS and not key_known(k, lits):
                        problems.append(f"{where}: {k} is not read by any Java source")
            if d.get("kind") != "StatefulSet":
                continue
            statefulsets.append(d)
            spec = d["spec"]
            tmpl = spec["template"]
            if any(tmpl["metadata"]["labels"].get(k) != val for k, val in spec["selector"]["matchLabels"].items()):
                problems.append(f"{where}: selector does not match template labels")
            pod = tmpl["spec"]
            if pod.get("hostNetwork"):
                if pod.get("dnsPolicy") != "ClusterFirstWithHostNet":
                    problems.append(f"{where}: hostNetwork without ClusterFirstWithHostNet")
                if not relaxed:
                    for c in pod["containers"] + pod.get("initContainers", []):
                        r = c.get("resources", {})
                        if r.get("requests") != r.get("limits"):
                            problems.append(f"{where}/{c['name']}: requests != limits (not Guaranteed QoS)")
                        cpu = str(r.get("limits", {}).get("cpu", ""))
                        if not cpu.isdigit():
                            problems.append(f"{where}/{c['name']}: cpu '{cpu}' is not an integer (no exclusive cores)")
            ss_name = d["metadata"]["name"]
            if ss_name.startswith("lmb-shard-"):
                if "livenessProbe" in pod["containers"][0]:
                    problems.append(f"{where}: matcher must not have a liveness probe")
                if spec["updateStrategy"]["type"] != "OnDelete":
                    problems.append(f"{where}: shards must use OnDelete")
                anti_terms = pod.get("affinity", {}).get("podAntiAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution", [])
                if not any(t.get("topologyKey") == "kubernetes.io/hostname" for t in anti_terms):
                    problems.append(f"{where}: shard missing hostname podAntiAffinity")
                if not relaxed and multi_zone and not pod.get("topologySpreadConstraints") and spec["replicas"] > 1:
                    problems.append(f"{where}: no zone spread")
            if ss_name in tuple(f"lmb-{c}" for c in CLIENT_SERVICES):
                primary_env = {e["name"]: e for e in pod["containers"][0].get("env", [])}
                ch = primary_env.get("LMB_CLIENT_HOST", {})
                if ch.get("valueFrom", {}).get("fieldRef", {}).get("fieldPath") != "status.podIP":
                    problems.append(f"{where}: missing LMB_CLIENT_HOST from status.podIP")
            if relaxed and ss_name == "lmb-marketdata":
                vols = {vol["name"]: vol for vol in pod.get("volumes", [])}
                mounts = {m["name"]: m for m in pod["containers"][0].get("volumeMounts", [])}
                if vols.get("tls", {}).get("secret", {}).get("secretName") != "lmb-gateway-tls":
                    problems.append(f"{where}: marketdata missing tls secret volume lmb-gateway-tls in relaxed profile")
                if mounts.get("tls", {}).get("mountPath") != "/etc/lmb/tls":
                    problems.append(f"{where}: marketdata missing /etc/lmb/tls volumeMount in relaxed profile")
            for c in pod["containers"] + pod.get("initContainers", []):
                cname = c["name"]
                for p in c.get("ports", []):
                    pname = p.get("name", "")
                    if len(pname) > 15:
                        problems.append(f"{where}/{cname}: port name '{pname}' exceeds 15 characters")
                env_map = {e["name"]: e.get("value") for e in c.get("env", [])}
                for var in env_map:
                    if var.startswith("LMB_") and not NON_KEY_VARS.match(var):
                        keys_checked += 1
                        if var not in env_of:
                            problems.append(f"{where}/{cname}: {var} is not the LMB_* form of any Java configuration key")
                if relaxed:
                    if cname == "aeronmd":
                        for idle_var in ("AERON_SENDER_IDLE_STRATEGY", "AERON_RECEIVER_IDLE_STRATEGY",
                                         "AERON_CONDUCTOR_IDLE_STRATEGY", "AERON_SHARED_IDLE_STRATEGY"):
                            if env_map.get(idle_var) == "noop":
                                problems.append(f"{where}/{cname}: {idle_var}=noop forbidden in relaxed profile")
                    elif c.get("image") == v["image"]:
                        if not env_map.get("LMB_JAVA_OPTS"):
                            problems.append(f"{where}/{cname}: missing LMB_JAVA_OPTS in relaxed profile")

    if relaxed and v.get("marketdata", {}).get("replicas", 0) > 0 and not topo_props.get("lmb.md.tls.certChain"):
        problems.append(f"{profile}: lmb.md.tls.certChain must be set in topology.properties in relaxed profile")

    budget = v.get("nodeBudget")
    if budget:
        steady_gib = 0.0
        failover_gib = 0.0
        failover_nodes = budget["failoverNodes"]
        for d in statefulsets:
            spec = d["spec"]
            replicas = spec["replicas"]
            pod = spec["template"]["spec"]
            pod_gib = sum(mem_gib(c.get("resources", {}).get("limits", {}).get("memory", "0"))
                          for c in pod["containers"] + pod.get("initContainers", []))
            steady_gib += replicas * pod_gib
            anti = pod.get("affinity", {}).get("podAntiAffinity", {})
            has_host_anti = any(
                t.get("topologyKey") == "kubernetes.io/hostname"
                for t in anti.get("requiredDuringSchedulingIgnoredDuringExecution", [])
            )
            failover_replicas = min(replicas, failover_nodes) if has_host_anti else replicas
            failover_gib += failover_replicas * pod_gib
        steady_cap = budget["nodes"] * budget["allocatableGiBPerNode"] - budget["reservedGiB"]
        failover_cap = failover_nodes * budget["allocatableGiBPerNode"] - budget["reservedGiB"]
        if steady_gib > steady_cap:
            problems.append(f"{profile}: nodeBudget steady-state {steady_gib:.2f} GiB > {steady_cap:.2f} GiB available")
        if failover_gib > failover_cap:
            problems.append(f"{profile}: nodeBudget {failover_nodes}-node failover {failover_gib:.2f} GiB > {failover_cap:.2f} GiB available")

    return problems, keys_checked


def main():
    parser = argparse.ArgumentParser(description="Render or check Kubernetes manifests for LMB profiles.")
    parser.add_argument("action", nargs="?", choices=["check"], help="Check rendered manifests without writing")
    parser.add_argument("--profile", choices=list(PROFILES), help="Only render or check this profile")
    args = parser.parse_args()
    selected = [args.profile] if args.profile else list(PROFILES)

    if args.action == "check":
        lits = java_literals()
        all_problems = []
        stray_root = sorted(os.path.basename(p) for p in glob.glob(os.path.join(OUT, "*.yaml")))
        if stray_root:
            all_problems.append(f"unexpected top-level files in deploy/k8s/rendered/: {', '.join(stray_root)}")
        for profile in selected:
            site, v = load(profile)
            files = outputs(profile)
            pdir = os.path.join(OUT, profile)
            stale = [n for n, c in files.items() if not os.path.exists(os.path.join(pdir, n))
                     or open(os.path.join(pdir, n)).read() != c]
            extra = sorted(f for f in (os.listdir(pdir) if os.path.isdir(pdir) else [])
                           if f.endswith(".yaml") and f not in files)
            problems, nkeys = structural_checks(profile, site, v, files, lits=lits)
            if stale:
                all_problems.append(f"{profile}: out of date (run python3 deploy/k8s/render.py): {', '.join(stale)}")
            if extra:
                all_problems.append(f"{profile}: unexpected extra files in rendered/{profile}/: {', '.join(extra)}")
            all_problems.extend(problems)
            if not stale and not extra and not problems:
                print(f"deploy/k8s/rendered/{profile} is up to date and passes structural & config checks ({nkeys} keys)")
        for p in all_problems:
            print("problem: " + p)
        return 1 if all_problems else 0

    for profile in selected:
        files = outputs(profile)
        pdir = os.path.join(OUT, profile)
        os.makedirs(pdir, exist_ok=True)
        for existing in os.listdir(pdir):
            if existing.endswith(".yaml") and existing not in files:
                os.unlink(os.path.join(pdir, existing))
        for n, c in files.items():
            with open(os.path.join(pdir, n), "w") as f:
                f.write(c)
            print(f"wrote deploy/k8s/rendered/{profile}/{n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
