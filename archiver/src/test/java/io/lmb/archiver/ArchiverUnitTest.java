package io.lmb.archiver;

import io.lmb.cluster.ArchiveLedger;
import io.lmb.objectstore.FileObjectStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ArchiverUnitTest
{
    @Test
    void windowCrossingMidnightAndAlways()
    {
        final ZoneId paris = ZoneId.of("Europe/Paris");
        final ArchiveWindow w = ArchiveWindow.parse("22:30-05:00", paris);
        assertTrue(w.isOpen(Instant.parse("2026-12-02T22:00:00Z"))); // 23:00 Paris
        assertTrue(w.isOpen(Instant.parse("2026-12-03T03:59:00Z"))); // 04:59 Paris
        assertFalse(w.isOpen(Instant.parse("2026-12-03T04:00:00Z"))); // 05:00 Paris
        assertFalse(w.isOpen(Instant.parse("2026-12-02T12:00:00Z")));
        final ArchiveWindow day = ArchiveWindow.parse("01:00-02:00", ZoneOffset.UTC);
        assertTrue(day.isOpen(Instant.parse("2026-12-02T01:30:00Z")));
        assertFalse(day.isOpen(Instant.parse("2026-12-02T02:00:00Z")));
        assertTrue(ArchiveWindow.parse("", paris).isOpen(Instant.EPOCH));
        assertThrows(IllegalArgumentException.class, () -> ArchiveWindow.parse("10:00", paris));
        assertThrows(IllegalArgumentException.class, () -> ArchiveWindow.parse("10:00-10:00", paris));
    }

    @Test
    void eventFormatRoundTrip() throws Exception
    {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        EventDayFormat.writeHeader(out, new EventDayFormat.Header(2, 20260102, 11, 12));
        EventDayFormat.writeEvent(out, new byte[] { 1, 2, 3 }, 3);
        EventDayFormat.writeEvent(out, new byte[] { 4, 5, 6, 7 }, 2);
        final byte[] bytes = out.toByteArray();
        assertEquals("LMBEV001", new String(bytes, 0, 8, "US-ASCII"));
        assertEquals(2, ByteBuffer.wrap(bytes, 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt());
        final EventDayFormat.Reader r = new EventDayFormat.Reader(new ByteArrayInputStream(bytes));
        assertEquals(new EventDayFormat.Header(2, 20260102, 11, 12), r.header());
        assertArrayEquals(new byte[] { 1, 2, 3 }, r.next());
        assertArrayEquals(new byte[] { 4, 5 }, r.next());
        assertNull(r.next());
        assertEquals("events/shard-2/00000000/1-90.events.gz", EventDays.key(2, 0, 1, 90));
    }

    @Test
    void memberDirsFromNamesAndScan(@TempDir final Path dir) throws Exception
    {
        final MemberDir m = MemberDir.of(dir.resolve("shard-3-member-1"));
        assertEquals(3, m.shardId());
        assertEquals(1, m.memberId());
        assertThrows(IllegalArgumentException.class, () -> MemberDir.of(dir.resolve("node-1")));
        Files.createDirectories(dir.resolve("cluster-node/shard-0-member-2"));
        Files.createDirectories(dir.resolve("cluster-node/shard-0-member-0"));
        Files.createDirectories(dir.resolve("cluster-node/other"));
        assertEquals(2, ArchiverConfig.scan(dir.resolve("cluster-node")).size());
        assertEquals(0, ArchiverConfig.scan(dir.resolve("missing")).size());
    }

    @Test
    void metricsPortZeroStaysDisabledForNonZeroInstance(@TempDir final Path dir) throws Exception
    {
        final Path topoFile = dir.resolve("topo.properties");
        Files.writeString(topoFile, "lmb.data.dir=" + dir + "\nlmb.archiver.metricsPort=0\n");
        final ArchiverConfig c = ArchiverConfig.load(io.lmb.common.Topology.load(topoFile), 3);
        assertEquals(0, c.metricsPort);
        assertEquals(dir.resolve("cluster-node").toAbsolutePath(), c.scanDir);
    }

    @Test
    void seedsLastArchivedMetricsFromExistingLedger(@TempDir final Path dir) throws Exception
    {
        final MemberDir member = MemberDir.of(dir.resolve("cluster-node/shard-0-member-0"));
        Files.createDirectories(member.path());
        ArchiveLedger.appendEvents(member.path(), 1, 10, "events/shard-0/20260105/1-10.events.gz", "ab".repeat(32));
        final ArchiverConfig c = new ArchiverConfig();
        c.scanDir = dir.resolve("cluster-node");
        c.tmpDir = dir.resolve("tmp");
        final ArchiverMetrics metrics = new ArchiverMetrics();
        try (FileObjectStore store = new FileObjectStore(dir.resolve("store"), "lmb-worm"))
        {
            final Archiver a = new Archiver(c, store, List.of((m, l, s) -> List.of()), metrics, Clock.systemUTC());
            a.runOnce();
            assertEquals(20260105, metrics.member(member).lastArchivedDate.get());
            assertTrue(metrics.member(member).lastSuccessMs.get() > 0);
        }
    }

    @Test
    void raftLogFormatRejectsTruncatedTrailingBytesAndBadLengths() throws Exception
    {
        final ByteArrayOutputStream range = new ByteArrayOutputStream();
        RaftLogFormat.writeRangeHeader(range, new RaftLogFormat.RangeHeader(0, 20260105, 0, 64, List.of()));
        range.write(new byte[] { 1, 2, 3 }); // truncated 8-byte position
        assertThrows(IOException.class,
            () -> RaftLogFormat.readRange(new ByteArrayInputStream(range.toByteArray()), new java.util.ArrayList<>()));

        final ByteArrayOutputStream snap = new ByteArrayOutputStream();
        RaftLogFormat.writeSnapshotHeader(snap, new RaftLogFormat.SnapshotHeader(0, 20260105, 64, 0, 1));
        snap.write(RaftLogFormat.le(0)); // serviceId
        snap.write(RaftLogFormat.le(-2)); // invalid negative length (only -1 terminates)
        assertThrows(IOException.class,
            () -> RaftLogFormat.readSnapshot(new ByteArrayInputStream(snap.toByteArray()), new java.util.ArrayList<>()));
    }

    @Test
    void missingOrTornMemberFilesNeverCrash(@TempDir final Path dir) throws Exception
    {
        final MemberDir missing = MemberDir.of(dir.resolve("shard-0-member-0"));
        final MemberDir torn = MemberDir.of(dir.resolve("shard-0-member-1"));
        Files.createDirectories(torn.path().resolve("events"));
        final ByteBuffer seg = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN).putLong(5).putLong(1).putLong(6)
            .putLong(40);
        Files.write(torn.path().resolve("events/segments.dat"), seg.array());
        Files.write(torn.path().resolve("events/days.dat"), new byte[10]); // partial record
        final ArchiverConfig c = new ArchiverConfig();
        c.memberDirs.add(missing);
        c.memberDirs.add(torn);
        c.tmpDir = dir.resolve("tmp");
        Files.createDirectories(c.tmpDir);
        Files.writeString(c.tmpDir.resolve("unit-1.tmp"), "left by a crash");
        final ArchiverMetrics metrics = new ArchiverMetrics();
        try (FileObjectStore store = new FileObjectStore(dir.resolve("store"), "lmb-worm"))
        {
            final Archiver a = new Archiver(c, store, Archiver.defaultSources(), metrics, Clock.systemUTC());
            assertFalse(Files.exists(c.tmpDir.resolve("unit-1.tmp")));
            final Archiver.Round r = a.runOnce();
            assertFalse(r.storeError());
            assertEquals(0, r.uploaded());
            assertEquals(1, metrics.member(torn).sourceChanged.get());

            // a valid index whose recordings are missing: the member is skipped this round, nothing confirmed
            final ByteBuffer days = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putInt(20260102).putInt(0)
                .putLong(39);
            Files.write(torn.path().resolve("events/days.dat"), days.array());
            final Archiver.Round r2 = a.runOnce();
            assertFalse(r2.storeError());
            assertEquals(0, r2.uploaded());
            assertEquals(2, metrics.member(torn).sourceChanged.get());
            assertEquals(0, ArchiveLedger.read(torn.path()).lines());
            assertEquals(0, store.list("events/").size());
        }
    }

    @Test
    void stopAbandonsTheUnitBeingBuiltAndRemovesTheTmpFile(@TempDir final Path dir) throws Exception
    {
        final MemberDir member = MemberDir.of(dir.resolve("shard-0-member-0"));
        final ArchiveUnit endless = new ArchiveUnit()
        {
            public MemberDir member()
            {
                return member;
            }

            public String kind()
            {
                return "events";
            }

            public int tradingDate()
            {
                return 0;
            }

            public String key()
            {
                return "events/shard-0/00000000/1-1.events.gz";
            }

            public Map<String, String> metadata()
            {
                return Map.of();
            }

            public void writeContent(final OutputStream out) throws IOException
            {
                final byte[] chunk = new byte[4096];
                new Random(1).nextBytes(chunk);
                while (true)
                {
                    out.write(chunk); // a huge day: only stop() ends it
                }
            }

            public void confirm(final String contentSha256)
            {
                throw new AssertionError("confirmed an abandoned unit");
            }
        };
        final ArchiverConfig c = new ArchiverConfig();
        c.memberDirs.add(member);
        c.tmpDir = dir.resolve("tmp");
        try (FileObjectStore store = new FileObjectStore(dir.resolve("store"), "lmb-worm"))
        {
            final Archiver a = new Archiver(c, store, List.of((m, l, s) -> List.of(endless)), new ArchiverMetrics(),
                Clock.systemUTC());
            final Thread t = new Thread(a, "archiver-test");
            t.start();
            ArchiverShard.await("a tmp file being written", 10_000, () -> tmpFiles(c.tmpDir) > 0);
            a.stop();
            assertTrue(a.awaitStopped(10_000));
            assertEquals(0, tmpFiles(c.tmpDir));
            assertEquals(0, store.list("events/").size());
        }
    }

    @Test
    void archiveVerifyCliSelectionAndEmptyHandling(@TempDir final Path dir)
    {
        final java.util.TreeSet<Long> snaps = new java.util.TreeSet<>(List.of(100L, 200L, 300L, 400L, 500L));
        assertEquals(-1L, ArchiveVerifyMain.chooseStart(snaps, -1, -1));
        assertEquals(-1L, ArchiveVerifyMain.chooseStart(snaps, -1, 4));
        assertEquals(200L, ArchiveVerifyMain.chooseStart(snaps, -1, 3));
        assertEquals(400L, ArchiveVerifyMain.chooseStart(snaps, -1, 1));
        assertEquals(300L, ArchiveVerifyMain.chooseStart(snaps, 300L, -1));

        System.setProperty("lmb.s3.localDir", dir.toString());
        System.setProperty("lmb.data.dir", dir.resolve("data").toString());
        try
        {
            assertEquals(0, ArchiveVerifyMain.run(new String[]{ "--shard", "0", "--bucket", "lmb-worm", "--allow-empty" }));
            assertEquals(1, ArchiveVerifyMain.run(new String[]{ "--shard", "0", "--bucket", "lmb-worm" }));
            assertEquals(1, ArchiveVerifyMain.run(new String[]{ "--from-snapshot", "100", "--recent-days", "2" }));
        }
        finally
        {
            System.clearProperty("lmb.s3.localDir");
            System.clearProperty("lmb.data.dir");
        }
    }

    private static long tmpFiles(final Path dir)
    {
        try (Stream<Path> s = Files.list(dir))
        {
            return s.count();
        }
        catch (final IOException e)
        {
            return 0;
        }
    }
}
