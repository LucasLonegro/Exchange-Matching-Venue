#!/usr/bin/env bash
# Installs the small hosted profile on this VM (docs/operations.md 2.5). Run as root from an unpacked
# release at /opt/lmb/current -> /opt/lmb/releases/<id> (lib/, bin/ with lmb-service, lmb-wait-ready and aeronmd, deploy/, scripts/).
# Idempotent. Does not create secrets (etc/secrets.env.example), the database, or TLS files.
#   install.sh [--dry-run]
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
DEPLOY="$(dirname "$HERE")"
RUN=; [ "${1:-}" = --dry-run ] && RUN=echo

# Instances of lmb@.service (members first; the drop-ins order the rest).
INSTANCES="node-0-0 node-0-1 node-0-2 access-0 controlplane-0 gateway-0 marketdata-0 ledger-0 posttrade-0"
# Shared units reused from bare metal (PTP and thread pinning are not part of this profile).
BAREMETAL_UNITS="lmb@.service lmb-aeronmd@.service lmb.target lmb-fix-tls.service"
TIMERS="lmb-hosted-fix-reset lmb-hosted-pgdump lmb-hosted-prune lmb-hosted-calendar-check lmb-hosted-revive"

$RUN id lmb >/dev/null 2>&1 || $RUN useradd --system --home-dir /var/lib/lmb --shell /usr/sbin/nologin lmb
$RUN install -d -o lmb -g lmb -m 0750 /var/lib/lmb /var/log/lmb
$RUN install -d -o root -g lmb -m 0750 /etc/lmb /etc/lmb/aeronmd /etc/lmb/instances /etc/lmb/operators /etc/lmb/tls
$RUN install -d -o postgres -g postgres -m 0700 /var/backups/lmb
$RUN install -m 0640 -o root -g lmb "$HERE/topology-hosted.properties" /etc/lmb/topology.properties
$RUN install -m 0640 -o root -g lmb "$HERE/etc/lmb.env" /etc/lmb/lmb.env
$RUN install -m 0640 -o root -g lmb "$HERE/etc/aeronmd/common.env" /etc/lmb/aeronmd/common.env
$RUN install -D -m 0644 "$HERE/etc/journald-lmb.conf" /etc/systemd/journald.conf.d/lmb.conf
$RUN install -m 0644 "$HERE/etc/logrotate-lmb" /etc/logrotate.d/lmb

for u in $BAREMETAL_UNITS; do $RUN install -m 0644 "$DEPLOY/baremetal/systemd/$u" "/etc/systemd/system/$u"; done
for d in "$HERE"/systemd/*.service.d; do
  $RUN install -D -m 0644 "$d/hosted.conf" "/etc/systemd/system/$(basename "$d")/hosted.conf"
done
for t in $TIMERS; do
  $RUN install -m 0644 "$HERE/systemd/$t.service" "$HERE/systemd/$t.timer" /etc/systemd/system/
done
$RUN systemctl daemon-reload
$RUN systemctl restart systemd-journald

for i in $INSTANCES; do $RUN systemctl enable "lmb@$i.service"; done
$RUN systemctl enable lmb.target lmb-fix-tls.service
for t in $TIMERS; do $RUN systemctl enable --now "$t.timer"; done
echo "installed; create the secrets (deploy/hosted/etc/secrets.env.example), then: systemctl start lmb.target"
