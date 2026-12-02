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
# Shared units reused from bare metal (PTP and thread pinning are not part of this profile). lmb-archiver.service is
# not an lmb@ instance (no Aeron driver); its drop-in orders it after the members.
BAREMETAL_UNITS="lmb@.service lmb-aeronmd@.service lmb.target lmb-fix-tls.service lmb-archiver.service"
TIMERS="lmb-hosted-fix-reset lmb-hosted-pgdump lmb-hosted-prune lmb-hosted-calendar-check lmb-hosted-revive"

$RUN id lmb >/dev/null 2>&1 || $RUN useradd --system --home-dir /var/lib/lmb --shell /usr/sbin/nologin lmb
$RUN install -d -o lmb -g lmb -m 0750 /var/lib/lmb /var/log/lmb
$RUN install -d -o root -g lmb -m 0750 /etc/lmb /etc/lmb/aeronmd /etc/lmb/instances /etc/lmb/operators /etc/lmb/tls
$RUN install -d -o postgres -g postgres -m 0700 /var/backups/lmb
$RUN install -m 0640 -o root -g lmb "$HERE/topology-hosted.properties" /etc/lmb/topology.properties
$RUN install -m 0640 -o root -g lmb "$HERE/etc/lmb.env" /etc/lmb/lmb.env
$RUN install -m 0640 -o root -g lmb "$HERE/etc/aeronmd/common.env" /etc/lmb/aeronmd/common.env
# S3 endpoint: installed once, then edited on the VM (never overwritten).
[ -e /etc/lmb/s3.env ] || $RUN install -m 0640 -o root -g lmb "$HERE/etc/s3.env" /etc/lmb/s3.env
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
$RUN systemctl enable lmb.target lmb-fix-tls.service lmb-archiver.service
for t in $TIMERS; do $RUN systemctl enable --now "$t.timer"; done
# The bucket must be off this VM (the members purge only what it holds): warn on a local or missing endpoint.
s3=/etc/lmb/s3.env; [ -e "$s3" ] || s3="$HERE/etc/s3.env"
endpoint="$(sed -n 's/^LMB_S3_ENDPOINT=//p' "$s3" | tail -1 | tr -d '"')"
if [ -z "$endpoint" ]; then
  echo "WARNING: LMB_S3_ENDPOINT unset in $s3 (AWS default for the region); set it explicitly" >&2
else
  host="${endpoint#*://}"; host="${host%%/*}"; host="${host##*@}"
  case "$host" in \[*\]:*) host="${host#\[}"; host="${host%%\]*}" ;; \[*\]) host="${host#\[}"; host="${host%\]}" ;; *) host="${host%%:*}" ;; esac
  me="$(hostname 2>/dev/null || true)"; fqdn="$(hostname -f 2>/dev/null || true)"
  case "$host" in
    localhost|127.*|::1|0.0.0.0)
      echo "WARNING: LMB_S3_ENDPOINT=$endpoint is this VM; the archive must be off it (docs/operations.md 2.5)" >&2 ;;
    *)
      if { [ -n "$me" ] && [ "$host" = "$me" ]; } || { [ -n "$fqdn" ] && [ "$host" = "$fqdn" ]; }; then
        echo "WARNING: LMB_S3_ENDPOINT=$endpoint is this VM; the archive must be off it (docs/operations.md 2.5)" >&2
      fi ;;
  esac
fi
for f in archiver posttrade; do
  [ -n "$RUN" ] || grep -Eqs '^LMB_S3_SECRET_?KEY=.' "/etc/lmb/$f.env" ||
    echo "WARNING: no LMB_S3_ACCESSKEY/LMB_S3_SECRETKEY in /etc/lmb/$f.env (etc/secrets.env.example)" >&2
done
echo "installed; create the secrets (deploy/hosted/etc/secrets.env.example), then: systemctl start lmb.target"
