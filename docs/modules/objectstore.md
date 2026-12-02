# objectstore

Module `objectstore` (`io.lmb.objectstore`, artifact `lmb-objectstore`). Write-once object storage for the S3
archive: closed trading days to `lmb-worm` (archiver) and daily trade files to `lmb-exports` (post-trade).
Depends only on the AWS SDK v2 (`s3` plus the JDK `url-connection-client`) and slf4j; no lmb-* module, no Netty,
no Apache HTTP client, no AWS CRT native library. In `dist`.

## Classes

* `ObjectStore`: the API (`putIfAbsent`, `head`, `list`, `get`, `bucket`, `close`). Objects are never
  overwritten or deleted through it. Every failure is an `IOException` naming `bucket/key`; a missing key on
  `get` is a `NoSuchFileException`. Bad arguments (key, sha, metadata key) are `IllegalArgumentException`.
  * `putIfAbsent(key, file, contentSha256, metadata) -> PutOutcome`: `UPLOADED`, `ALREADY_PRESENT` (same
    `content-sha256`, nothing written), `CONFLICT` (different or missing sha, nothing written).
    `contentSha256` is the hex SHA-256 of the logical (uncompressed) content, stored as user metadata
    `content-sha256`. After an upload the object is read back (size, metadata) and a mismatch is an IOException.
  * `head(key) -> Optional<ObjectInfo(key, size, contentSha256 or null, lastModified, metadata)>`;
    `metadata` excludes `content-sha256`.
  * `list(prefix)`: every page, sorted by key; only key, size, lastModified (S3 listings carry no user
    metadata: `head` the objects you need to check).
  * `get(key, target)`: a `<target>.tmp-<uuid>` beside the target, fsync, atomic move.
  * Keys: relative, `/`-separated, no empty, `.` or `..` segment, not ending in `.meta`, no `.tmp-`.
    Metadata keys: lower-case `[a-z0-9-]`.
* `S3ObjectStore`: AWS SDK v2 sync client over `UrlConnectionHttpClient` (connect and socket-read timeouts),
  per-attempt timeout, standard retry strategy. `putIfAbsent`: HEAD; then one PUT when the file is at most
  the part size, otherwise a multipart upload (parts streamed from file ranges, aborted on any failure).
  Both carry the SDK's SHA-256 checksum (per part, composite on multipart), `If-None-Match: *` (a 412/409 is
  re-HEADed and answered `ALREADY_PRESENT`/`CONFLICT`) and, with `lockMode` and `lockDays`, per-object Object
  Lock retention (`now + lockDays`). Verification also checks the object's lock mode when `lockMode` is set
  (needs `s3:GetObjectRetention`). `get` validates the SDK checksum (`checksumMode=ENABLED`; single-part
  objects only, the SDK skips composite ones). 403 errors say "access denied (check credentials...)".
* `FileObjectStore`: the same contract on `<localDir>/<bucket>/<key>` plus `<key>.meta` (Properties: sha, size,
  commit time, `meta.*`). Data then sidecar, each `*.tmp-<uuid>` + fsync + atomic move, then a directory
  fsync. The sidecar is the commit marker: tmp files and data without a sidecar are invisible and the next
  put overwrites them. Puts are serialised per store, across processes too (`<localDir>/.<bucket>.lock`).
  For the lite local profile and other modules' unit tests; no SDK calls.
* `ObjectStores`: `open(Function<String,String> config, bucket)` (`lmb.s3.localDir` set -> `FileObjectStore`,
  else `S3ObjectStore`), `systemConfig()` (system property, then environment, the `io.lmb.common.Config` rule
  for callers without lmb-common; with lmb-common pass `k -> Config.get(k, null)` or the topology lookup),
  `sha256(Path)`.
* `S3Settings`: the parsed `lmb.s3.*` keys; `toString()` never prints the secret.

## Configuration

Empty values count as unset.

| Key | Default | Meaning |
|---|---|---|
| `lmb.s3.localDir` | unset | Use `FileObjectStore` under this directory. |
| `lmb.s3.endpoint` | AWS | Endpoint override, e.g. `http://127.0.0.1:9002` (MinIO). |
| `lmb.s3.region` | `eu-west-3` | Signing region. |
| `lmb.s3.pathStyle` | true with an endpoint | Path-style addressing (MinIO). |
| `lmb.s3.accessKey` / `lmb.s3.secretKey` | SDK default chain | Static credentials; both or neither. Also read from env `LMB_S3_ACCESS_KEY` / `LMB_S3_SECRET_KEY`. |
| `lmb.s3.partSizeMb` | 64 | MiB; single PUT up to it, multipart above. Minimum 5 (S3). |
| `lmb.s3.lockMode` | unset | `GOVERNANCE` or `COMPLIANCE`. Alone: the bucket default applies, and its mode is checked. |
| `lmb.s3.lockDays` | unset | Per-object retention days (needs `lockMode`). |
| `lmb.s3.connectTimeoutMs` | 5000 | TCP connect. |
| `lmb.s3.readTimeoutMs` | 60000 | Socket read. |
| `lmb.s3.attemptTimeoutSec` | 900 | One HTTP attempt, a whole part included (covers a stalled write). |
| `lmb.s3.maxAttempts` | 4 | SDK standard retries, first attempt included. |

The common lookup maps `lmb.s3.accessKey` to `LMB_S3_ACCESSKEY`; the design's `LMB_S3_ACCESS_KEY` /
`LMB_S3_SECRET_KEY` are read as a fallback by `S3Settings`.

## Tests

* `FileObjectStoreTest` (default build): round trip, `ALREADY_PRESENT`, `CONFLICT` (original kept), list by
  prefix, torn tmp files and data without a sidecar ignored and overwritten, concurrent puts of one key upload
  once, bad keys/sha/metadata, a missing source file.
* `S3SettingsTest` (default build): defaults, MinIO config, bad values, `systemConfig`, and a server that
  accepts and never answers: `head` fails within the timeouts with the key in the message.
* `S3ObjectStoreIT` (only with `-Ps3-it`; surefire's default includes do not match `*IT`, so the default build
  does not even list it): creates its own Object Lock bucket; small and multipart (5 MiB parts, 12 MiB file)
  uploads, `ALREADY_PRESENT`, `CONFLICT`, head/list/get round trip with sha, GOVERNANCE retention on single and
  multipart objects, `If-None-Match: *` answered 412, wrong secret -> IOException "access denied", an
  unreachable endpoint fails within 5 s, no multipart upload left open.
* `scripts/testing/s3-it.sh`: starts MinIO `lmb-s3-it` on 127.0.0.1:29400 (removed on exit), waits for health,
  runs `./mvnw -pl objectstore -Ps3-it test`, prints the counts. `MVN_REPO` / `MVN_LOCK` select a Maven repo and
  a build lock; `MINIO_IMAGE` overrides the image (see Known gaps).

## Known gaps

* `minio/minio` (Docker Hub, also used by `deploy/local/docker-compose.yml`) can no longer be pulled
  anonymously, nor from quay.io. The IT passes with `MINIO_IMAGE=bitnamilegacy/minio:2024.10.13` (same MinIO
  release; Bitnami runs a setup server first, the script waits for it). The compose file still names the old
  images (`minio/minio`, `minio/mc`).
* `list` returns no sha or metadata (one HEAD per object would be needed).
* `FileObjectStore` keeps no Object Lock semantics (files are plain, deletable); it is for local use only.
* No server-side copy, delete or presigned URLs yet (presigned downloads of `lmb-exports` come later).
* No metrics; callers count failures and log the gap.
