package io.lmb.posttrade.surveillance;

import io.lmb.common.Topology;
import io.lmb.posttrade.PostTradeConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SurveillanceRetentionTest
{
    @TempDir
    Path dir;

    @Test
    void configDefaultsToDisabledAndReadsKeys()
    {
        final PostTradeConfig def = PostTradeConfig.load(Topology.of(new Properties()), 0);
        assertEquals(0, def.surveillanceGzipDays);
        assertEquals(0, def.surveillanceKeepDays);

        final Properties p = new Properties();
        p.setProperty("lmb.posttrade.surveillance.gzipDays", "2");
        p.setProperty("lmb.posttrade.surveillance.keepDays", "60");
        final PostTradeConfig set = PostTradeConfig.load(Topology.of(p), 0);
        assertEquals(2, set.surveillanceGzipDays);
        assertEquals(60, set.surveillanceKeepDays);
    }

    @Test
    void disabledRetentionLeavesOldFilesAlone() throws IOException
    {
        final Path file = dir.resolve("surveillance.jsonl");
        final Path old = dir.resolve("surveillance-20260101.jsonl");
        final Path olderGz = dir.resolve("surveillance-20250101.jsonl.gz");
        final Path current = dir.resolve("surveillance-20261210.jsonl");
        Files.writeString(old, "{\"shard\":0,\"eventSeq\":1,\"type\":\"Trade\"}\n", StandardCharsets.US_ASCII);
        Files.writeString(olderGz, "gz", StandardCharsets.US_ASCII);
        Files.writeString(current, "{\"shard\":0,\"eventSeq\":2,\"type\":\"Trade\"}\n", StandardCharsets.US_ASCII);

        final JsonLinesOutput out = new JsonLinesOutput(file, 0, 0, () -> LocalDate.of(2026, 12, 10));
        try
        {
            out.open(1);
            assertTrue(Files.exists(old));
            assertTrue(Files.exists(olderGz));
            assertTrue(Files.exists(current));
        }
        finally
        {
            out.close(true);
        }
    }

    @Test
    void prunesOnStartupAndDayRotationWithoutTouchingOpenOrTmpFiles() throws IOException
    {
        final Path file = dir.resolve("surveillance.jsonl");
        final LocalDate initialToday = LocalDate.of(2026, 12, 10);
        final AtomicReference<LocalDate> today = new AtomicReference<>(initialToday);

        final String sample = "{\"shard\":0,\"eventSeq\":5,\"type\":\"Trade\"}\n";
        Files.writeString(dir.resolve("surveillance-20261207.jsonl"), sample, StandardCharsets.US_ASCII);     // 3d -> gzip
        Files.writeString(dir.resolve("surveillance-20261208.jsonl"), sample, StandardCharsets.US_ASCII);     // 2d -> keep raw
        Files.writeString(dir.resolve("surveillance-20261210.jsonl"),
            "{\"shard\":0,\"eventSeq\":10,\"type\":\"Trade\"}\n", StandardCharsets.US_ASCII);              // open newest
        Files.writeString(dir.resolve("surveillance-20261011.jsonl.gz"), "at-limit", StandardCharsets.US_ASCII); // 60d -> keep
        Files.writeString(dir.resolve("surveillance-20261010.jsonl.gz"), "expired", StandardCharsets.US_ASCII);  // 61d -> delete
        Files.writeString(dir.resolve("surveillance-20261209.jsonl.gz.tmp"), "stale-tmp", StandardCharsets.US_ASCII);
        Files.writeString(dir.resolve("other.tmp"), "unrelated", StandardCharsets.US_ASCII);

        final JsonLinesOutput out = new JsonLinesOutput(file, 2, 60, today::get);
        try
        {
            out.open(1);

            assertFalse(Files.exists(dir.resolve("surveillance-20261207.jsonl")));
            final Path gz07 = dir.resolve("surveillance-20261207.jsonl.gz");
            assertTrue(Files.exists(gz07));
            try (GZIPInputStream gis = new GZIPInputStream(Files.newInputStream(gz07)))
            {
                assertEquals(sample, new String(gis.readAllBytes(), StandardCharsets.US_ASCII));
            }
            assertTrue(Files.exists(dir.resolve("surveillance-20261208.jsonl")));
            assertTrue(Files.exists(dir.resolve("surveillance-20261210.jsonl")));
            assertTrue(Files.exists(dir.resolve("surveillance-20261011.jsonl.gz")));
            assertFalse(Files.exists(dir.resolve("surveillance-20261010.jsonl.gz")));
            assertFalse(Files.exists(dir.resolve("surveillance-20261209.jsonl.gz.tmp")));
            assertTrue(Files.exists(dir.resolve("other.tmp")));

            // Advance clock by 3 days and trigger day rotation: closed 20261208 and 20261210 are now >2d old -> gzipped
            today.set(LocalDate.of(2026, 12, 13));
            out.dayRolled(0, 11, 20261213);
            assertTrue(Files.exists(dir.resolve("surveillance-20261213.jsonl")));
            assertFalse(Files.exists(dir.resolve("surveillance-20261210.jsonl")));
            assertTrue(Files.exists(dir.resolve("surveillance-20261210.jsonl.gz")));
            assertFalse(Files.exists(dir.resolve("surveillance-20261208.jsonl")));
            assertTrue(Files.exists(dir.resolve("surveillance-20261208.jsonl.gz")));
        }
        finally
        {
            out.close(true);
        }
    }

    @Test
    void openNewestFileIsNeverTouchedEvenWhenOlderThanRetention() throws IOException
    {
        final Path file = dir.resolve("surveillance.jsonl");
        final Path only = dir.resolve("surveillance-00000000.jsonl");
        Files.writeString(only, "{\"shard\":0,\"eventSeq\":1,\"type\":\"Trade\"}\n", StandardCharsets.US_ASCII);

        final JsonLinesOutput out = new JsonLinesOutput(file, 2, 60, () -> LocalDate.of(2026, 12, 10));
        try
        {
            out.open(1);
            assertTrue(Files.exists(only), "open newest file 00000000 must never be gzipped or deleted");
            assertFalse(Files.exists(dir.resolve("surveillance-00000000.jsonl.gz")));

            // Once a day roll closes 00000000 and starts 20261210, 00000000 is pruned.
            out.dayRolled(0, 2, 20261210);
            assertFalse(Files.exists(only));
            assertFalse(Files.exists(dir.resolve("surveillance-00000000.jsonl.gz")));
            assertTrue(Files.exists(dir.resolve("surveillance-20261210.jsonl")));
        }
        finally
        {
            out.close(true);
        }
    }
}
