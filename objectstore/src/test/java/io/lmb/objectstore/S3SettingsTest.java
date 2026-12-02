package io.lmb.objectstore;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3SettingsTest
{
    @Test
    void defaultsWithoutEndpoint()
    {
        final S3Settings s = S3Settings.from(Map.<String, String>of()::get);
        assertNull(s.endpoint());
        assertEquals("eu-west-3", s.region());
        assertFalse(s.pathStyle());
        assertEquals(64L << 20, s.partSizeBytes());
        assertNull(s.lockMode());
        assertEquals(0, s.lockDays());
        assertEquals(Duration.ofSeconds(5), s.connectTimeout());
        assertEquals(Duration.ofSeconds(60), s.readTimeout());
        assertEquals(Duration.ofSeconds(900), s.attemptTimeout());
        assertEquals(4, s.maxAttempts());
    }

    @Test
    void minioStyleConfig()
    {
        final S3Settings s = S3Settings.from(Map.of(
            "lmb.s3.endpoint", "http://127.0.0.1:9002",
            "lmb.s3.accessKey", "lmb-local",
            "lmb.s3.secretKey", "lmb-local-secret",
            "lmb.s3.partSizeMb", "8",
            "lmb.s3.lockMode", "governance",
            "lmb.s3.lockDays", "2",
            "lmb.s3.region", " ",
            "lmb.s3.maxAttempts", "2")::get);
        assertEquals("http://127.0.0.1:9002", s.endpoint());
        assertTrue(s.pathStyle(), "path style by default with an endpoint");
        assertEquals("eu-west-3", s.region(), "blank = unset");
        assertEquals(8L << 20, s.partSizeBytes());
        assertEquals("GOVERNANCE", s.lockMode());
        assertEquals(2, s.lockDays());
        assertEquals(2, s.maxAttempts());
        assertFalse(s.toString().contains("lmb-local-secret"));
        assertFalse(S3Settings.from(Map.of("lmb.s3.endpoint", "http://x", "lmb.s3.pathStyle", "false")::get).pathStyle());
    }

    @Test
    void rejectsBadValues()
    {
        for (final Map<String, String> bad : List.of(
            Map.of("lmb.s3.partSizeMb", "4"),
            Map.of("lmb.s3.partSizeMb", "lots"),
            Map.of("lmb.s3.lockMode", "LEGAL"),
            Map.of("lmb.s3.lockDays", "3"),
            Map.of("lmb.s3.accessKey", "only-one"),
            Map.of("lmb.s3.maxAttempts", "0"),
            Map.of("lmb.s3.connectTimeoutMs", "0"),
            Map.of("lmb.s3.readTimeoutMs", "-1"),
            Map.of("lmb.s3.attemptTimeoutSec", "0")))
        {
            assertThrows(IllegalArgumentException.class, () -> S3Settings.from(bad::get), bad.toString());
        }
        final S3Settings alt = S3Settings.from(Map.of("lmb.s3.access-key", "ak", "lmb.s3.secret-key", "sk")::get);
        assertEquals("ak", alt.accessKey());
        assertEquals("sk", alt.secretKey());
    }

    @Test
    void systemConfigFollowsTheCommonLookup()
    {
        System.setProperty("lmb.s3.test.only", "from-sys");
        try
        {
            assertEquals("from-sys", ObjectStores.systemConfig().apply("lmb.s3.test.only"));
            assertNull(ObjectStores.systemConfig().apply("lmb.s3.test.unset.key"));
        }
        finally
        {
            System.clearProperty("lmb.s3.test.only");
        }
    }

    /** A server that accepts and never answers: every call must fail within the configured timeouts. */
    @Test
    void silentServerFailsWithinTheTimeout() throws Exception
    {
        final List<Socket> accepted = new ArrayList<>();
        try (ServerSocket server = new ServerSocket(0))
        {
            final Thread acceptor = Thread.ofVirtual().start(() ->
            {
                try
                {
                    while (true)
                    {
                        accepted.add(server.accept());
                    }
                }
                catch (final IOException ignored)
                {
                    // closed
                }
            });
            final Map<String, String> cfg = Map.of(
                "lmb.s3.endpoint", "http://127.0.0.1:" + server.getLocalPort(),
                "lmb.s3.accessKey", "a", "lmb.s3.secretKey", "b",
                "lmb.s3.readTimeoutMs", "300", "lmb.s3.connectTimeoutMs", "300", "lmb.s3.maxAttempts", "2");
            try (ObjectStore store = ObjectStores.open(cfg::get, "lmb-worm"))
            {
                final long start = System.nanoTime();
                final IOException ex = assertThrows(IOException.class, () -> store.head("events/x"));
                final long ms = (System.nanoTime() - start) / 1_000_000;
                assertTrue(ms < 5_000, "took " + ms + " ms");
                assertTrue(ex.getMessage().contains("s3://lmb-worm/events/x"), ex.getMessage());
            }
            server.close();
            acceptor.join();
        }
        finally
        {
            for (final Socket s : accepted)
            {
                s.close();
            }
        }
    }
}
