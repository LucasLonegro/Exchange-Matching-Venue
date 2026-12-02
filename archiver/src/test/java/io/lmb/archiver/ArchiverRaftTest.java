package io.lmb.archiver;

import io.lmb.cluster.ArchiveLedger;
import io.lmb.cluster.ClusterNode;
import io.lmb.cluster.RaftLogDecoder;
import io.lmb.cluster.RaftLogReader;
import io.lmb.objectstore.FileObjectStore;
import io.lmb.objectstore.ObjectStore;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Raft log ranges and day snapshots: three members, a leader change and a restarted member in the first day, log
 * retention 1 day under the purge gate, then a member away long enough to be re-seeded. Ports 33600-33639.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(600)
class ArchiverRaftTest
{
    private static final int ORDERS_PER_DAY = 600; // > one 64 KiB log segment: the purge moves the log start
    private ArchiverShard shard;
    private ObjectStore store;
    private Path tmpDir;
    private Archiver archiver;
    private final ArchiverMetrics metrics = new ArchiverMetrics();
    private int day = 20260101;
    private long clOrdId = 1000;

    @BeforeAll
    void startShard() throws IOException
    {
        shard = new ArchiverShard("archiver-raft", 3, 33600);
        shard.tweak = c ->
        {
            c.logTermLength = 64 * 1024;
            c.archiveSegmentLength = 64 * 1024;
            c.eventsTermLength = 64 * 1024;
            c.snapshotTermLength = 64 * 1024; // the segment is the largest term length: 64 KiB
            c.logRetainDays = 1;
            c.logPurgeIntervalNs = TimeUnit.MILLISECONDS.toNanos(500);
            c.daySnapshotTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        };
        for (int m = 0; m < 3; m++)
        {
            shard.start(m);
        }
        final int leader = shard.awaitLeader();
        shard.send("SymbolDefinition correlationId=1 symbolId=1 ticker=ACME tickSize=1 lotSize=1 referencePrice=10000 " +
            "maxOrderQty=100000 priceBandBps=1000 initialState=CONTINUOUS");
        shard.send("RiskLimitUpdate correlationId=2 firmId=1 creditBudget=1000000000000 maxPositionPerSymbol=100000000 enabled=TRUE");
        shard.send("RiskLimitUpdate correlationId=3 firmId=2 creditBudget=1000000000000 maxPositionPerSymbol=100000000 enabled=TRUE");
        roll(); // day snapshot 1
        shard.orders(clOrdId, ORDERS_PER_DAY / 2);
        clOrdId += ORDERS_PER_DAY;
        // a leader change and a restarted member inside the day: two terms in the range
        shard.stop(leader);
        shard.awaitLeader();
        shard.start(leader);
        shard.send("SymbolStateCommand correlationId=4 symbolId=1 targetState=CONTINUOUS");
        dayOfOrders();
        roll(); // 2
        dayOfOrders();
        roll(); // 3
        shard.orders(clOrdId, 20); // the live day
        clOrdId += 20;
        awaitDaySnapshots(new int[] { 0, 1, 2 });
        tmpDir = new File(ArchiverShard.ROOT, "raft-tmp").toPath();
        final File storeDir = new File(ArchiverShard.ROOT, "raft-store");
        IoUtil.delete(storeDir, true);
        store = new FileObjectStore(storeDir.toPath(), "lmb-worm");
        final ArchiverConfig c = new ArchiverConfig();
        for (int m = 0; m < 3; m++)
        {
            c.memberDirs.add(MemberDir.of(shard.memberDir(m).toPath()));
        }
        c.tmpDir = tmpDir;
        archiver = new Archiver(c, store, Archiver.defaultSources(), metrics, Clock.systemUTC());
    }

    @AfterAll
    void stopShard() throws Exception
    {
        if (store != null)
        {
            store.close();
        }
        if (shard != null)
        {
            shard.close();
        }
    }

    @Test
    @Order(1)
    void logPurgeHeldBeforeTheArchive()
    {
        for (int m = 0; m < 3; m++)
        {
            final ClusterNode node = shard.nodes[m];
            ArchiverShard.await("member " + m + " held", 10_000, () -> node.logPurgeHeldBytes() > 0);
            assertEquals(0, node.logStartPosition());
        }
    }

    @Test
    @Order(2)
    void rangesAndSnapshotsAreIdenticalOnEveryMember() throws Exception
    {
        final Archiver.Round r = archiver.runOnce();
        assertEquals(0, r.conflicts(), r.toString());
        assertEquals(0, r.skipped(), r.toString());
        // per member: 3 event days, ranges [0, P1) [P1, P2) [P2, P3), snapshots P1 P2 P3; one object each
        assertEquals(9, r.uploaded(), r.toString());
        assertEquals(18, r.alreadyPresent(), r.toString());
        final Map<String, String> m0 = ledgerLines(0);
        assertEquals(6, m0.size(), m0.keySet().toString());
        for (int m = 1; m < 3; m++)
        {
            assertEquals(m0, ledgerLines(m), "member " + m + " archived the same keys with the same content-sha256");
        }
        final long[] p = dayPositions(0);
        assertEquals(3, p.length);
        assertTrue(m0.containsKey(RaftLogs.rangeKey(0, 0, 0, p[0])));
        assertTrue(m0.containsKey(RaftLogs.rangeKey(0, 20260101, p[0], p[1])));
        assertTrue(m0.containsKey(RaftLogs.rangeKey(0, 20260102, p[1], p[2])));
        for (int i = 0; i < 3; i++)
        {
            assertTrue(m0.containsKey(RaftLogs.snapshotKey(0, 20260101 + i, p[i])));
        }
        final Archiver.Round again = archiver.runOnce();
        assertEquals(0, again.uploaded() + again.alreadyPresent(), "nothing left");
    }

    @Test
    @Order(3)
    void aRangeHoldsExactlyTheLogEntries() throws Exception
    {
        final long[] p = dayPositions(0);
        final List<RaftLogFormat.Entry> entries = new ArrayList<>();
        final RaftLogFormat.RangeHeader h;
        try (InputStream in = open(RaftLogs.rangeKey(0, 20260101, p[0], p[1])))
        {
            h = RaftLogFormat.readRange(in, entries);
        }
        assertEquals(new RaftLogFormat.RangeHeader(0, 20260101, p[0], p[1], h.terms()), h);
        assertTrue(h.terms().size() >= 2, "the leader change is in the header: " + h.terms());
        assertEquals(p[1], entries.get(entries.size() - 1).endPosition());
        // compared with the members' logs on the next day: [p0, p1) may already be purged
        entries.clear();
        try (InputStream in = open(RaftLogs.rangeKey(0, 20260102, p[1], p[2])))
        {
            RaftLogFormat.readRange(in, entries);
        }
        assertEquals(p[2], entries.get(entries.size() - 1).endPosition());
        final List<String> fromObject = new ArrayList<>();
        final RaftLogDecoder decoder = new RaftLogDecoder(collector(fromObject));
        long last = p[1];
        for (final RaftLogFormat.Entry e : entries)
        {
            assertTrue(e.endPosition() > last);
            last = e.endPosition();
            decoder.decode(new UnsafeBuffer(e.message()), 0, e.message().length, e.endPosition());
        }
        for (int m = 0; m < 3; m++)
        {
            final List<String> fromLog = new ArrayList<>();
            try (RaftLogReader log = RaftLogReader.open(shard.memberDir(m)))
            {
                assertEquals(p[2], log.read(p[1], p[2], collector(fromLog)));
            }
            assertEquals(fromLog, fromObject, "member " + m);
        }
        assertTrue(fromObject.size() > ORDERS_PER_DAY);

        final List<RaftLogFormat.Section> sections = new ArrayList<>();
        try (InputStream in = open(RaftLogs.snapshotKey(0, 20260102, p[1])))
        {
            final RaftLogFormat.SnapshotHeader s = RaftLogFormat.readSnapshot(in, sections);
            assertEquals(p[1], s.logPosition());
            assertEquals(2, s.sections());
        }
        assertEquals(-1, sections.get(0).serviceId());
        assertEquals(0, sections.get(1).serviceId());
        assertFalse(sections.get(0).messages().isEmpty());
        assertTrue(sections.get(1).messages().size() >= 2, "service HEADER, CHUNK(s), END");
    }

    @Test
    @Order(4)
    void theGateReleasesTheArchivedLog()
    {
        final long[] p = dayPositions(0);
        for (int m = 0; m < 3; m++)
        {
            final ClusterNode node = shard.nodes[m];
            final long deadline = System.currentTimeMillis() + 10_000;
            while (!(node.logStartPosition() > 0 && node.logPurgeHeldBytes() == 0 && !hasSnapshot(node, p[0])))
            {
                assertTrue(System.currentTimeMillis() < deadline, "member " + m + " not purged: start " +
                    node.logStartPosition() + " held " + node.logPurgeHeldBytes() + " keep " + node.logKeepPosition() +
                    " snapshot " + hasSnapshot(node, p[0]) + " positions " + java.util.Arrays.toString(p));
                Thread.yield();
            }
            assertTrue(node.logStartPosition() <= p[1]);
            assertEquals(0, node.logPurgeFailures());
        }
    }

    @Test
    @Order(5)
    void aReseededMemberArchivesFromItsLogStart() throws Exception
    {
        final int away = (shard.awaitLeader() + 1) % 3;
        final int[] others = { (away + 1) % 3, (away + 2) % 3 };
        final long awayEnd;
        shard.stop(away);
        try (RaftLogReader log = RaftLogReader.open(shard.memberDir(away)))
        {
            awayEnd = log.recordedPosition();
        }
        for (int i = 0; i < 3; i++)
        {
            dayOfOrders();
            roll();
            awaitDaySnapshots(others);
            assertEquals(0, archiver.runOnce().conflicts());
        }
        for (final int m : others)
        {
            final ClusterNode node = shard.nodes[m];
            ArchiverShard.await("member " + m + " purged past the away member", 10_000, () ->
                node.logStartPosition() > awayEnd && node.logPurgeHeldBytes() == 0);
        }
        shard.start(away);
        final ClusterNode back = shard.nodes[away];
        assertTrue(back.reseeded());
        final ClusterNode peer = shard.nodes[others[0]];
        ArchiverShard.await("re-seeded member caught up", 30_000, () ->
            back.service().lastEventSeq() == peer.service().lastEventSeq());
        final long seededStart;
        try (RaftLogReader log = RaftLogReader.open(shard.memberDir(away)))
        {
            seededStart = log.startPosition();
        }
        for (int i = 0; i < 2; i++)
        {
            dayOfOrders();
            roll();
            awaitDaySnapshots(new int[] { 0, 1, 2 });
            assertEquals(0, archiver.runOnce().conflicts());
        }
        final ArchiveLedger ledger = ArchiveLedger.read(shard.memberDir(away).toPath());
        final long[] p = dayPositions(away);
        assertTrue(seededStart < p[p.length - 2], seededStart + " below the snapshot to keep");
        assertTrue(ledger.raftCoveredUpTo(seededStart) >= p[p.length - 1], "covered from the re-seeded log start");
        ArchiverShard.await("re-seeded member purged", 10_000, () ->
            back.logStartPosition() > seededStart && back.logPurgeHeldBytes() == 0);
        // the seeded snapshot and the later ranges are the peers' objects
        final Map<String, String> mine = ledgerLines(away);
        final Map<String, String> peers = ledgerLines(others[0]);
        int shared = 0;
        for (final Map.Entry<String, String> e : mine.entrySet())
        {
            if (peers.containsKey(e.getKey()))
            {
                assertEquals(peers.get(e.getKey()), e.getValue(), e.getKey());
                shared++;
            }
        }
        assertTrue(shared >= 3, "shared objects " + mine.keySet());
        assertTrue(mine.keySet().stream().anyMatch(k -> k.contains("/" + seededStart + "-") && k.endsWith(".raft.gz")),
            "the re-seeded member's first range starts at its log start: " + mine.keySet());
    }

    // ---- helpers ----

    /** Rolls and waits for the leader's day snapshot (a roll before the previous snapshot would miss one). */
    private void roll()
    {
        final ClusterNode leader = shard.nodes[shard.awaitLeader()];
        final long before = leader.service().daySnapshotsTaken();
        shard.send("DayRollover correlationId=" + (clOrdId++) + " tradingDate=" + (day++));
        ArchiverShard.await("day snapshot of " + (day - 1), 30_000, () -> leader.service().daySnapshotsTaken() > before);
    }

    private void dayOfOrders()
    {
        shard.orders(clOrdId, ORDERS_PER_DAY);
        clOrdId += ORDERS_PER_DAY;
    }

    /** Waits until every member has the leader's latest day snapshot, confirmed by its recording.log. */
    private void awaitDaySnapshots(final int[] members)
    {
        final long[] leaderDays = dayPositions(shard.awaitLeader());
        final long latest = leaderDays[leaderDays.length - 1];
        for (final int m : members)
        {
            ArchiverShard.await("member " + m + ": day snapshot " + latest, 60_000, () -> confirmed(m, latest));
        }
    }

    /** In day-snapshots.txt and confirmed by recording.log (the archiver's and the purger's rule). */
    private boolean confirmed(final int m, final long position)
    {
        final Path dir = shard.memberDir(m).toPath();
        try (RaftLogReader log = RaftLogReader.open(dir.toFile()))
        {
            return RaftLogs.readDaySnapshots(dir).containsKey(position) &&
                log.snapshots().stream().filter(s -> s.logPosition() == position).count() >= 2;
        }
        catch (final IOException | RuntimeException e)
        {
            return false;
        }
    }

    private long[] dayPositions(final int m)
    {
        try
        {
            final Path dir = shard.memberDir(m).toPath();
            return RaftLogs.readDaySnapshots(dir).keySet().stream().mapToLong(Long::longValue).toArray();
        }
        catch (final IOException e)
        {
            throw new IllegalStateException(e);
        }
    }

    private static boolean hasSnapshot(final ClusterNode node, final long position)
    {
        try (RaftLogReader log = RaftLogReader.open(node.config().memberDir()))
        {
            return log.snapshots().stream().anyMatch(s -> s.logPosition() == position);
        }
    }

    /** raft and snapshot lines of a member's ledger: key -> content-sha256. */
    private Map<String, String> ledgerLines(final int m) throws IOException
    {
        final Map<String, String> out = new TreeMap<>();
        for (final String line : Files.readAllLines(
            shard.memberDir(m).toPath().resolve(ArchiveLedger.FILE_NAME), StandardCharsets.US_ASCII))
        {
            final String[] f = line.split(" ");
            if (f[0].equals("raft") || f[0].equals("snapshot"))
            {
                out.put(f[f.length - 2], f[f.length - 1]);
            }
        }
        return out;
    }

    private InputStream open(final String key) throws IOException
    {
        final Path target = Files.createTempFile(tmpDir, "read-", ".gz");
        store.get(key, target);
        final byte[] bytes;
        try (InputStream in = new GZIPInputStream(Files.newInputStream(target)))
        {
            bytes = in.readAllBytes();
        }
        Files.delete(target);
        return new java.io.ByteArrayInputStream(bytes);
    }

    private static RaftLogReader.Handler collector(final List<String> out)
    {
        return new RaftLogReader.Handler()
        {
            @Override
            public void onCommand(final long logPosition, final long timestampNs, final long clusterSessionId,
                final DirectBuffer buffer, final int offset, final int length)
            {
                final byte[] b = new byte[length];
                buffer.getBytes(offset, b);
                out.add("cmd " + logPosition + " " + timestampNs + " " + java.util.Arrays.toString(b));
            }

            @Override
            public void onTimer(final long logPosition, final long timestampNs, final long correlationId)
            {
                out.add("timer " + logPosition + " " + correlationId);
            }

            @Override
            public void onClusterMessage(final int templateId, final long logPosition, final DirectBuffer buffer,
                final int offset, final int length)
            {
                out.add("cluster " + templateId + " " + logPosition);
            }
        };
    }
}
