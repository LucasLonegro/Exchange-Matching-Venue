#!/usr/bin/env bash
# MinIO integration test of the objectstore module (S3ObjectStoreIT): starts a throwaway MinIO container
# (lmb-s3-it on 127.0.0.1:29400, removed on exit), waits for health, runs `./mvnw -pl objectstore -Ps3-it test`
# and prints the surefire counts. Exit 0 when the IT passes. Needs Docker.
#   scripts/testing/s3-it.sh
#   MVN_REPO=/path/to/m2 MVN_LOCK=/path/to/lock scripts/testing/s3-it.sh   # private Maven repo, shared build lock
#   MINIO_IMAGE=minio/minio:RELEASE.2024-10-13T13-34-11Z scripts/testing/s3-it.sh   # another image
# Default image: bitnamilegacy/minio:2024.10.13, the one deploy/local/docker-compose.yml runs (minio/minio can no
# longer be pulled anonymously: MinIO stopped publishing community images, 2025). It is an archived build (no
# updates). Bitnami images take no `server` arguments; other images get `server /data`.
set -u
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
NAME=lmb-s3-it; PORT=29400; IMAGE="${MINIO_IMAGE:-bitnamilegacy/minio:2024.10.13}"
args=(server /data); case "$IMAGE" in *bitnami*) args=();; esac

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM
cleanup
docker run -d --name "$NAME" -p "127.0.0.1:$PORT:9000" --memory 256m \
  -e MINIO_ROOT_USER=lmb-it -e MINIO_ROOT_PASSWORD=lmb-it-secret-key \
  "$IMAGE" "${args[@]}" >/dev/null || { echo "FAIL could not start $NAME from $IMAGE (set MINIO_IMAGE?)"; exit 1; }

for _ in $(seq 1 60); do
  # Bitnami runs a setup MinIO first and restarts it: wait for the real one
  case "$IMAGE" in *bitnami*) docker logs "$NAME" 2>&1 | grep -q "MinIO setup finished" || { sleep 1; continue; };; esac
  curl -fsS "http://127.0.0.1:$PORT/minio/health/live" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "http://127.0.0.1:$PORT/minio/health/live" >/dev/null 2>&1 || { echo "FAIL MinIO not healthy"; docker logs "$NAME" | tail -20; exit 1; }

mvn=("$root/mvnw" -q -pl objectstore -Ps3-it test "-Dlmb.s3.it.endpoint=http://127.0.0.1:$PORT")
[ -n "${MVN_REPO:-}" ] && mvn+=("-Dmaven.repo.local=$MVN_REPO")
[ -n "${MVN_LOCK:-}" ] && mvn=(flock "$MVN_LOCK" "${mvn[@]}")
(cd "$root" && "${mvn[@]}") > "${TMPDIR:-/tmp}/lmb-s3-it.log" 2>&1
rc=$?
grep -h "Tests run:" "$root"/objectstore/target/surefire-reports/*IT.txt 2>/dev/null
if [ $rc -eq 0 ]; then echo "PASS s3-it"; else
  grep -E "FAIL|ERROR|expected" "${TMPDIR:-/tmp}/lmb-s3-it.log" | head -30; echo "FAIL s3-it (log ${TMPDIR:-/tmp}/lmb-s3-it.log)"; fi
exit $rc
