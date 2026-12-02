package io.lmb.objectstore;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.GetObjectRetentionResponse;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Against a MinIO started by scripts/testing/s3-it.sh (run with -Ps3-it; never in the default build). */
class S3ObjectStoreIT
{
    private static final String ENDPOINT = System.getProperty("lmb.s3.it.endpoint", "http://127.0.0.1:29400");
    private static final String BUCKET = "lmb-it-" + UUID.randomUUID().toString().substring(0, 8);

    private static S3ObjectStore plain;
    private static S3ObjectStore locked;

    @TempDir
    Path dir;

    private static Map<String, String> config(final String... extra)
    {
        final Map<String, String> cfg = new HashMap<>(Map.of(
            "lmb.s3.endpoint", ENDPOINT,
            "lmb.s3.accessKey", "lmb-it",
            "lmb.s3.secretKey", "lmb-it-secret-key",
            "lmb.s3.partSizeMb", "5",
            "lmb.s3.connectTimeoutMs", "2000",
            "lmb.s3.readTimeoutMs", "10000",
            "lmb.s3.maxAttempts", "2"));
        for (int i = 0; i < extra.length; i += 2)
        {
            cfg.put(extra[i], extra[i + 1]);
        }
        return cfg;
    }

    @BeforeAll
    static void createBucket() throws IOException
    {
        plain = (S3ObjectStore)ObjectStores.open(config()::get, BUCKET);
        plain.client().createBucket(b -> b.bucket(BUCKET).objectLockEnabledForBucket(true));
        locked = (S3ObjectStore)ObjectStores.open(
            config("lmb.s3.lockMode", "GOVERNANCE", "lmb.s3.lockDays", "1")::get, BUCKET);
    }

    @AfterAll
    static void close()
    {
        plain.close();
        locked.close();
    }

    private Path random(final String name, final int size) throws IOException
    {
        final byte[] bytes = new byte[size];
        new Random(size).nextBytes(bytes);
        return Files.write(dir.resolve(name), bytes);
    }

    @Test
    void smallUploadRoundTripAlreadyPresentAndConflict() throws IOException
    {
        final Path src = random("small.bin", 10_000);
        final String sha = ObjectStores.sha256(src);
        final String key = "events/shard-0/2026-12-01/small.bin";
        assertTrue(plain.head(key).isEmpty());
        assertEquals(PutOutcome.UPLOADED, plain.putIfAbsent(key, src, sha, Map.of("trading-date", "2026-12-01")));

        final ObjectInfo info = plain.head(key).orElseThrow();
        assertEquals(10_000, info.size());
        assertEquals(sha, info.contentSha256());
        assertEquals(Map.of("trading-date", "2026-12-01"), info.metadata());

        assertEquals(PutOutcome.ALREADY_PRESENT, plain.putIfAbsent(key, src, sha, Map.of()));
        final Path other = random("other.bin", 1_000);
        assertEquals(PutOutcome.CONFLICT, plain.putIfAbsent(key, other, ObjectStores.sha256(other), Map.of()));
        assertEquals(10_000, plain.head(key).orElseThrow().size(), "original kept");

        final Path back = dir.resolve("back.bin");
        plain.get(key, back);
        assertEquals(sha, ObjectStores.sha256(back));
        assertThrows(java.nio.file.NoSuchFileException.class, () -> plain.get("events/missing", back));

        final List<ObjectInfo> listed = plain.list("events/shard-0/2026-12-01/");
        assertEquals(List.of(key), listed.stream().map(ObjectInfo::key).toList());
        assertEquals(10_000, listed.get(0).size());
    }

    @Test
    void multipartUploadWithRetention() throws IOException
    {
        final Path src = random("big.bin", 12 * 1024 * 1024 + 123);
        final String sha = ObjectStores.sha256(src);
        final String key = "raft/member-0/2026-12-01/log.bin";
        assertEquals(PutOutcome.UPLOADED, locked.putIfAbsent(key, src, sha, Map.of("parts", "3")));
        assertEquals(Files.size(src), locked.head(key).orElseThrow().size());
        assertRetention(key);

        final Path back = dir.resolve("big.back");
        locked.get(key, back);
        assertEquals(sha, ObjectStores.sha256(back));
        assertEquals(PutOutcome.ALREADY_PRESENT, locked.putIfAbsent(key, src, sha, Map.of()));
        assertTrue(plain.client().listMultipartUploads(b -> b.bucket(BUCKET)).uploads().isEmpty(), "no upload left open");
    }

    @Test
    void singleUploadWithRetention() throws IOException
    {
        final Path src = random("lock.bin", 2_000);
        final String key = "events/shard-1/2026-12-01/locked.bin";
        assertEquals(PutOutcome.UPLOADED, locked.putIfAbsent(key, src, ObjectStores.sha256(src), Map.of()));
        assertRetention(key);
    }

    private static void assertRetention(final String key)
    {
        final GetObjectRetentionResponse r = plain.client().getObjectRetention(b -> b.bucket(BUCKET).key(key));
        assertEquals(ObjectLockRetentionMode.GOVERNANCE, r.retention().mode());
        assertTrue(r.retention().retainUntilDate().isAfter(Instant.now().plus(Duration.ofHours(23))),
            r.retention().toString());
    }

    /** Bonus: MinIO honours If-None-Match: * on PUT (412), so a racing writer cannot overwrite. */
    @Test
    void conditionalWriteIsHonoured() throws IOException
    {
        final Path src = random("cond.bin", 100);
        final String key = "cond/once.bin";
        assertEquals(PutOutcome.UPLOADED, plain.putIfAbsent(key, src, ObjectStores.sha256(src), Map.of()));
        final S3Exception ex = assertThrows(S3Exception.class, () -> plain.client().putObject(
            b -> b.bucket(BUCKET).key(key).ifNoneMatch("*"), RequestBody.fromFile(src)));
        assertEquals(412, ex.statusCode());
    }

    @Test
    void wrongCredentialsFailWithAClearIOException() throws IOException
    {
        try (ObjectStore bad = ObjectStores.open(config("lmb.s3.secretKey", "wrong-secret")::get, BUCKET))
        {
            final Path src = random("x.bin", 10);
            final IOException ex = assertThrows(IOException.class,
                () -> bad.putIfAbsent("events/denied", src, ObjectStores.sha256(src), Map.of()));
            assertTrue(ex.getMessage().contains("access denied") && ex.getMessage().contains("events/denied"),
                ex.getMessage());
        }
    }

    @Test
    void unreachableEndpointFailsWithinTheTimeout() throws IOException
    {
        // non-routable address: the connect either times out (500 ms) or is refused at once
        try (ObjectStore down = ObjectStores.open(config("lmb.s3.endpoint", "http://10.255.255.1:9000",
            "lmb.s3.connectTimeoutMs", "500")::get, BUCKET))
        {
            final long start = System.nanoTime();
            final IOException ex = assertThrows(IOException.class, () -> down.list("events/"));
            final long ms = (System.nanoTime() - start) / 1_000_000;
            assertTrue(ms < 5_000, "took " + ms + " ms");
            assertTrue(ex.getMessage().contains("s3://" + BUCKET + "/events/"), ex.getMessage());
        }
    }
}
