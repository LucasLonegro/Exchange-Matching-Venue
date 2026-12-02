#!/usr/bin/env python3
"""Static checks of the small hosted profile (deploy/hosted, docs/operations.md 2.5). No network, standard library.

    python3 deploy/hosted/check.py        # exit 1 on any problem

- every lmb.* key in topology-hosted.properties, and every LMB_* variable of etc/ that is not a launcher or
  script variable, is a configuration key read by the Java sources (src/main);
- the JVM heaps of etc/lmb.env x the instances of install.sh, plus non-heap, Aeron, Postgres and the OS, fit the VM;
- ports (Topology defaults + overrides, Envoy, Postgres) are unique;
- every unit, instance and executable the profile references exists; the shell scripts parse;
- the S3 endpoint (etc/s3.env, and /etc/lmb/s3.env when run on the VM) is set and not this VM (WARNING only).
"""
import glob
import os
import re
import socket
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
VM_GB = 16.0
NON_HEAP_GB = 0.35      # per JVM: metaspace 128m + code cache 64m + direct 128m + stacks (etc/lmb.env)
AERON_SHM_GB = 0.5      # all drivers' sparse term buffers, cnc and counters
POSTGRES_GB = 2.0
OS_GB = 1.5             # kernel, journald, sshd, page cache floor
# Variables read by the launcher (deploy/bin/lmb-service) or the hosted scripts, not configuration keys.
NON_KEY_VARS = re.compile(r"^LMB_(HEAP|GC|GC_LOG_FILES|GC_LOG_SIZE|TOPOLOGY|DATA_DIR|LOG_DIR|EXTERNAL_DRIVER|"
                          r"LARGE_PAGES|JAVA_OPTS|BACKUP_\w+|PRUNE_\w+|CALENDAR|CONTROLPLANE_URL|"
                          r"CONTROLPLANE_TOKEN_FILE)$")
SYSTEM_UNITS = {"postgresql.service", "network-online.target", "time-sync.target", "timers.target",
                "multi-user.target", "lmb.target"}

problems = []
warnings = []


def fail(msg):
    problems.append(msg)


def read(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


# ---- configuration keys -------------------------------------------------------------------------------------
def java_literals():
    lits = set()
    for path in glob.glob(os.path.join(ROOT, "*", "src", "main", "java", "**", "*.java"), recursive=True):
        lits.update(re.findall(r'"([^"\\\n]*)"', read(path)))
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


def topology_props():
    props = {}
    for line in read(os.path.join(HERE, "topology-hosted.properties")).splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            k, _, v = line.partition("=")
            if k in props:
                fail(f"topology: {k} set twice")
            props[k.strip()] = v.strip()
    return props


def check_keys(props, lits):
    env_of = {k.upper().replace(".", "_").replace("-", "_"): k for k in lits if k.startswith("lmb.")}
    for k in props:
        if not k.startswith("lmb."):
            fail(f"topology: {k} is not an lmb.* key")
        elif not key_known(k, lits):
            fail(f"topology: {k} is not read by any Java source")
    n = len(props)
    files = glob.glob(os.path.join(HERE, "etc", "**", "*.env*"), recursive=True)
    for path in files:
        for var in sorted(set(re.findall(r"\b(LMB_[A-Z0-9_]+)=", read(path)))):
            if NON_KEY_VARS.match(var):
                continue
            n += 1
            if var not in env_of:
                fail(f"{os.path.relpath(path, HERE)}: {var} is not the LMB_* form of any Java configuration key")
    return n


# ---- heaps --------------------------------------------------------------------------------------------------
def gb(size):
    m = re.fullmatch(r"(\d+)([mg])", size)
    return int(m.group(1)) / (1024.0 if m.group(2) == "m" else 1.0)


def instances():
    install = read(os.path.join(HERE, "install.sh"))
    m = re.search(r'^INSTANCES="([^"]+)"', install, re.M)
    return m.group(1).split()


def jvms(insts):
    """The lmb@ instances plus the archiver (its own unit, installed with the bare-metal units)."""
    bare = re.search(r'^BAREMETAL_UNITS="([^"]+)"', read(os.path.join(HERE, "install.sh")), re.M).group(1).split()
    return insts + (["archiver-0"] if "lmb-archiver.service" in bare else [])


def check_heaps(insts):
    heaps = dict(re.findall(r"^\s*(\w+)\)\s+LMB_HEAP=(\w+);", read(os.path.join(HERE, "etc", "lmb.env")), re.M))
    total = 0.0
    rows = []
    for i in insts:
        svc = i.split("-")[0]
        if svc not in heaps:
            fail(f"heap: no LMB_HEAP for {svc} in etc/lmb.env (launcher default 2g)")
            continue
        total += gb(heaps[svc])
        rows.append(f"{i}={heaps[svc]}")
    jvms = len(insts)
    need = total + jvms * NON_HEAP_GB + AERON_SHM_GB + POSTGRES_GB + OS_GB
    print(f"heaps: {' '.join(rows)}")
    print(f"memory: heap {total:.2f} + non-heap {jvms}x{NON_HEAP_GB} + aeron {AERON_SHM_GB} + postgres {POSTGRES_GB}"
          f" + os {OS_GB} = {need:.2f} GB of {VM_GB}")
    if need > VM_GB * 0.9:
        fail(f"memory: {need:.2f} GB leaves less than 10% of {VM_GB} GB")


# ---- ports --------------------------------------------------------------------------------------------------
def check_ports(props):
    def p(key, default):
        return int(props.get(key, default))
    ports = {}

    def add(name, port):
        if port in ports:
            fail(f"port {port}: {ports[port]} and {name}")
        ports[port] = name
    for s in range(p("lmb.shards", 1)):
        for m in range(p("lmb.members", 2)):
            base = p(f"lmb.shard.{s}.member.{m}.basePort", 20000 + 1000 * s + 100 * m)
            for off in range(10):  # Topology.*_OFFSET 0..9
                add(f"node-{s}-{m}+{off}", base + off)
    for g in range(p("lmb.gateways", 2)):
        add(f"gateway-{g} grpc", p(f"lmb.gateway.{g}.grpcPort", 9100 + g))
        add(f"gateway-{g} fix (envoy)", p(f"lmb.gateway.{g}.fixPort", 9200 + g))
        add(f"gateway-{g} metrics", p(f"lmb.gateway.{g}.metricsPort", 9300 + g))
    if "lmb.gateway.fix.listenPort" in props:
        add("gateway artio", p("lmb.gateway.fix.listenPort", 0))
    for i in range(p("lmb.md.instances", 2)):
        add(f"md-{i} retransmit", p(f"lmb.md.{i}.retransmitPort", 9500 + i))
        add(f"md-{i} grpc", p(f"lmb.md.{i}.grpcPort", 9510 + i))
        add(f"md-{i} metrics", p(f"lmb.md.{i}.metricsPort", 9520 + i))
        add(f"md-{i} incremental", int(props.get(f"lmb.md.{i}.incremental", f":{9540 + i}").rsplit(":", 1)[1]))
        add(f"md-{i} snapshot", int(props.get(f"lmb.md.{i}.snapshot", f":{9550 + i}").rsplit(":", 1)[1]))
    for i in range(p("lmb.controlplane.instances", 2)):
        add(f"controlplane-{i} rest", p(f"lmb.controlplane.{i}.restPort", 9700 + i))
        add(f"controlplane-{i} metrics", p(f"lmb.controlplane.{i}.metricsPort", 9710 + i))
    for i in range(p("lmb.access.instances", 1)):
        for name, base in (("adminPort", 9750), ("internalPort", 9760), ("metricsPort", 9770)):
            add(f"access-{i} {name}", p(f"lmb.access.{i}.{name}", p(f"lmb.access.{name}", base) + i))
    add("posttrade dropcopy", p("lmb.posttrade.dropCopyFixPort", 9800))
    add("posttrade metrics", p("lmb.posttrade.metricsPort", 9810))
    add("ledger metrics", p("lmb.ledger.metricsPort", 9820))
    add("archiver metrics", p("lmb.archiver.metricsPort", 9830))
    add("envoy admin", 15201)
    add("postgres", 5432)
    # the defaults above must still be the Java ones
    for f, nums in (("common/src/main/java/io/lmb/common/Topology.java", ["20000", "9100", "9200", "9300", "9500",
                                                                         "9510", "9520", "9700", "9710", "9800", "9810"]),
                    ("ledger/src/main/java/io/lmb/ledger/LedgerConfig.java", ["9820"]),
                    ("archiver/src/main/java/io/lmb/archiver/ArchiverConfig.java", ["9830"]),
                    ("access/src/main/java/io/lmb/access/AccessConfig.java", ["9750", "9760", "9770"]),
                    ("marketdata/src/main/java/io/lmb/marketdata/MdConfig.java", ["9540", "9550"])):
        src = read(os.path.join(ROOT, f))
        for n in nums:
            if n not in src:
                fail(f"ports: default {n} no longer in {f}; update check.py")
    return len(ports)


# ---- units and executables ----------------------------------------------------------------------------------
def check_units(insts):
    install = read(os.path.join(HERE, "install.sh"))
    bare = re.search(r'^BAREMETAL_UNITS="([^"]+)"', install, re.M).group(1).split()
    timers = re.search(r'^TIMERS="([^"]+)"', install, re.M).group(1).split()
    known = set(SYSTEM_UNITS) | set(bare) | {f"lmb@{i}.service" for i in insts}
    for u in bare:
        if not os.path.isfile(os.path.join(ROOT, "deploy", "baremetal", "systemd", u)):
            fail(f"units: {u} not in deploy/baremetal/systemd")
    for t in timers:
        for ext in ("service", "timer"):
            if not os.path.isfile(os.path.join(HERE, "systemd", f"{t}.{ext}")):
                fail(f"units: deploy/hosted/systemd/{t}.{ext} missing")
        known |= {f"{t}.service", f"{t}.timer"}
    for path in glob.glob(os.path.join(HERE, "systemd", "*")):
        name = os.path.basename(path)
        if name.endswith(".service.d"):
            if name[:-2] not in known:
                fail(f"units: drop-in {name} for an instance install.sh does not enable")
            path = os.path.join(path, "hosted.conf")
            if not os.path.isfile(path):
                fail(f"units: {name}/hosted.conf missing")
                continue
        elif name not in known:
            fail(f"units: {name} is not installed by install.sh")
        text = read(path)
        for line in text.splitlines():
            m = re.match(r"^(After|Before|Wants|Requires|BindsTo|PartOf|WantedBy)=(.*)", line)
            if m:
                for ref in m.group(2).split():
                    if ref not in known:
                        fail(f"units: {name} references unknown unit {ref}")
        for exe in re.findall(r"^ExecStart=(\S+)", text, re.M):
            local = exe.replace("/opt/lmb/current/", ROOT + "/", 1)
            if exe.startswith("/opt/lmb/current/") and not os.access(local, os.X_OK):
                fail(f"units: {name} runs {exe}, not an executable in the tree")
        if name.endswith(".timer") and "Europe/Paris" not in text:
            fail(f"units: {name} is not in Paris time")
    for ref in ("/opt/lmb/current/bin/lmb-service", "/opt/lmb/current/bin/lmb-wait-ready"):
        if not os.access(ref.replace("/opt/lmb/current/bin/", ROOT + "/deploy/bin/"), os.X_OK):
            fail(f"units: {ref} missing in deploy/bin")
    if not os.access(os.path.join(ROOT, "scripts", "lmb-calendar"), os.X_OK):
        fail("units: scripts/lmb-calendar missing")
    for script in glob.glob(os.path.join(HERE, "bin", "*")) + [os.path.join(HERE, "install.sh"),
                                                               os.path.join(ROOT, "deploy", "bin", "lmb-service")]:
        text = read(script)
        try:
            if "bash" in text.splitlines()[0]:
                subprocess.run(["bash", "-n", script], check=True, capture_output=True)
            else:
                compile(text, script, "exec")
        except (subprocess.CalledProcessError, SyntaxError):
            fail(f"scripts: {os.path.relpath(script, ROOT)} does not parse")
    return len(known)


# ---- S3 archive -----------------------------------------------------------------------------------------------
LOCAL_HOSTS = re.compile(r"^(localhost|127\.\d+\.\d+\.\d+|\[?::1\]?|0\.0\.0\.0)$", re.I)


def check_s3(props):
    """The archive must be off this VM: warn on a missing or local endpoint (the shipped file and the installed one)."""
    if props.get("lmb.cluster.purge.requireArchived", "true") != "true":
        fail("s3: lmb.cluster.purge.requireArchived must stay true (the members purge only what the bucket holds)")
    if props.get("lmb.posttrade.tradestore.purgeEnabled", "false") != "false":
        warnings.append("s3: lmb.posttrade.tradestore.purgeEnabled=true deletes trade rows (docs/operations.md 4.12)")
    me = {socket.gethostname().lower(), socket.getfqdn().lower()}
    for path in (os.path.join(HERE, "etc", "s3.env"), "/etc/lmb/s3.env"):
        if not os.path.isfile(path):
            if path.startswith(HERE):
                fail("s3: etc/s3.env missing")
            continue
        found = re.findall(r"^LMB_S3_ENDPOINT=(.*)$", read(path), re.M)
        endpoint = found[-1].strip().strip('"') if found else ""
        if not endpoint:
            warnings.append(f"s3: LMB_S3_ENDPOINT unset in {path} (AWS default for the region); set it explicitly")
            continue
        host = re.sub(r"^\w+://", "", endpoint).split("/")[0]
        host = host.rsplit(":", 1)[0] if host.count(":") == 1 else host
        if LOCAL_HOSTS.match(host) or host.lower() in me:
            warnings.append(f"s3: LMB_S3_ENDPOINT={endpoint} in {path} is this VM; the archive must be off it")


def main():
    lits = java_literals()
    props = topology_props()
    insts = instances()
    nkeys = check_keys(props, lits)
    check_heaps(jvms(insts))
    nports = check_ports(props)
    nunits = check_units(insts)
    check_s3(props)
    print(f"keys: {nkeys} checked; ports: {nports} unique; units: {nunits} known; instances: {len(insts)}")
    for w in warnings:
        print("WARNING:", w)
    for p in problems:
        print("PROBLEM:", p)
    print("OK" if not problems else f"{len(problems)} problem(s)")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
