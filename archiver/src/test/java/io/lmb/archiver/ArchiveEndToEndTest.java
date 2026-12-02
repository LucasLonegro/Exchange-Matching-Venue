package io.lmb.archiver;

import io.lmb.api.ShardStateMachineFactory;
import io.lmb.cluster.ClusterNode;
import io.lmb.cluster.RaftLogReader;
import io.lmb.common.Events;
import io.lmb.common.HashChain;
import io.lmb.objectstore.FileObjectStore;
import io.lmb.objectstore.ObjectStore;
import io.lmb.replayer.EventFiles;
import io.lmb.sbe.CommandAppliedDecoder;
import io.lmb.sbe.MessageHeaderDecoder;
import org.agrona.IoUtil;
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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The archive end to end: three members, event retention and Raft log retention of one day behind the purge gate,
 * the archiver (every source, {@link FileObjectStore}) running after each roll. Nothing is purged before the
 * archive; then every member's first event seq and log start move with each day and the member directories stop
 * growing; a member away long enough to be re-seeded purges too; finally the archive alone replays the shard
 * ({@link ArchiveReplay}) to the members' state. Ports 33700-33739.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(900)
class ArchiveEndToEndTest
{
    private static final int ORDERS_PER_DAY = 600; // > one 64 KiB log segment
    private ArchiverShard shard;
    private ObjectStore store;
    private Path tmpDir;
    private Archiver archiver;
    private int day = 20260101;
    private long clOrdId = 1000;

    @BeforeAll
    void startShard() throws IOException
    {
        shard = new ArchiverShard("archiver-e2e", 3, 33700);
        shard.tweak = c ->
        {
            c.logTermLength = 64 * 1024;
            c.archiveSegmentLength = 64 * 1024;
            c.eventsTermLength = 64 * 1024;
            c.snapshotTermLength = 64 * 1024;
            c.logRetainDays = 1;
            c.logPurgeIntervalNs = TimeUnit.MILLISECONDS.toNanos(500);
            c.daySnapshotTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        };
        for (int m = 0; m < 3; m++)
        {
            shard.start(m);
        }
        shard.awaitLeader();
        shard.send("SymbolDefinition correlationId=1 symbolId=1 ticker=ACME tickSize=1 lotSize=1 referencePrice=10000 " +
            "maxOrderQty=100000 priceBandBps=1000 initialState=CONTINUOUS");
        shard.send("RiskLimitUpdate correlationId=2 firmId=1 creditBudget=1000000000000 maxPositionPerSymbol=100000000 enabled=TRUE");
        shard.send("RiskLimitUpdate correlationId=3 firmId=2 creditBudget=1000000000000 maxPositionPerSymbol=100000000 enabled=TRUE");
        tmpDir = new File(ArchiverShard.ROOT, "e2e-tmp").toPath();
        final File storeDir = new File(ArchiverShard.ROOT, "e2e-store");
        IoUtil.delete(storeDir, true);
        store = new FileObjectStore(storeDir.toPath(), "lmb-worm");
        final ArchiverConfig c = new ArchiverConfig();
        for (int m = 0; m < 3; m++)
        {
            c.memberDirs.add(MemberDir.of(shard.memberDir(m).toPath()));
        }
        c.tmpDir = tmpDir;
        archiver = new Archiver(c, store, Archiver.defaultSources(), new ArchiverMetrics(), Clock.systemUTC());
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
    void nothingIsPurgedBeforeTheArchive()
    {
        for (int i = 0; i < 3; i++)
        {
            dayOfOrders();
            roll();
        }
        awaitDaySnapshots(new int[] { 0, 1, 2 });
        for (int m = 0; m < 3; m++)
        {
            final ClusterNode node = shard.nodes[m];
            ArchiverShard.await("member " + m + " held", 10_000, () -> node.logPurgeHeldBytes() > 0 && node.purgeHeldSegments() > 0);
            assertEquals(0, node.logStartPosition());
            assertEquals(1, firstSeq(m));
        }
    }

    @Test
    @Order(2)
    void purgesFollowTheArchiveAndDiskStopsGrowing()
    {
        final long[] start = new long[3];
        final long[] first = new long[3];
        final List<long[]> sizes = new ArrayList<>();
        for (int i = 0; i < 5; i++)
        {
            if (i > 0)
            {
                dayOfOrders();
                roll();
                awaitDaySnapshots(new int[] { 0, 1, 2 });
            }
            final Archiver.Round r = archiver.runOnce();
            assertEquals(0, r.conflicts());
            for (int m = 0; m < 3; m++)
            {
                final ClusterNode node = shard.nodes[m];
                final int member = m;
                final long s0 = start[m];
                final long f0 = first[m];
                ArchiverShard.await("member " + m + " purged day " + i, 20_000, () ->
                    node.logStartPosition() > s0 && firstSeq(member) > f0 &&
                    node.logPurgeHeldBytes() == 0 && node.purgeHeldSegments() == 0);
                start[m] = node.logStartPosition();
                first[m] = firstSeq(m);
            }
            sizes.add(new long[] { du(0), du(1), du(2) });
        }
        for (int m = 0; m < 3; m++)
        {
            // steady state from the second purged day: the same daily load leaves the same footprint
            final long base = sizes.get(1)[m];
            for (int i = 2; i < sizes.size(); i++)
            {
                assertTrue(sizes.get(i)[m] <= base + base / 4, "member " + m + " grows: " + sizesText(sizes));
            }
        }
    }

    @Test
    @Order(3)
    void anArchiverTwoRollsBehindDatesEveryRange() throws IOException
    {
        // the archived day snapshot p0 is purged and the log start moves to a segment boundary before it, while
        // the range [p0, s1) is not archived yet: that range still starts at p0 and carries p0's date
        // (retainDays = 1 keeps the day snapshot before the newest: p0 goes at the second roll)
        final long p0 = newestDaySnapshot(0);
        final int p0Date = daySnapshots(0).get(p0);
        for (int i = 0; i < 2; i++)
        {
            dayOfOrders();
            roll();
            awaitDaySnapshots(new int[] { 0, 1, 2 });
        }
        final long s1 = daySnapshots(0).higherKey(p0);
        for (int m = 0; m < 3; m++)
        {
            final int member = m;
            ArchiverShard.await("member " + m + " purged the day snapshot at " + p0, 20_000, () -> !confirmed(member, p0));
        }
        assertEquals(0, archiver.runOnce().conflicts());
        final List<String> keys = store.list("raftlog/shard-0/").stream().map(o -> o.key()).toList();
        assertTrue(keys.contains(RaftLogs.rangeKey(0, p0Date, p0, s1)), keys.toString());
        assertTrue(keys.stream().noneMatch(k -> k.startsWith("raftlog/shard-0/00000000/") && !k.contains("/0-")),
            keys.toString());
    }

    @Test
    @Order(4)
    void aReseededMemberPurgesToo()
    {
        final int away = (shard.awaitLeader() + 1) % 3;
        final int[] others = { (away + 1) % 3, (away + 2) % 3 };
        shard.stop(away);
        for (int i = 0; i < 3; i++)
        {
            dayOfOrders();
            roll();
            awaitDaySnapshots(others);
            assertEquals(0, archiver.runOnce().conflicts());
        }
        shard.start(away);
        final ClusterNode back = shard.nodes[away];
        assertTrue(back.reseeded());
        final ClusterNode peer = shard.nodes[others[0]];
        ArchiverShard.await("re-seeded member caught up", 30_000, () -> back.service().lastEventSeq() == peer.service().lastEventSeq());
        final long seededStart;
        try (RaftLogReader log = RaftLogReader.open(shard.memberDir(away)))
        {
            seededStart = log.startPosition();
        }
        final long seededFirst = firstSeq(away);
        for (int i = 0; i < 2; i++)
        {
            dayOfOrders();
            roll();
            awaitDaySnapshots(new int[] { 0, 1, 2 });
            assertEquals(0, archiver.runOnce().conflicts());
        }
        try
        {
            // the segment recorded before the outage ends without its day's DayRolled and the next one starts after
            // a gap (one past the snapshot the member was seeded from): each part is archived on its own, so the
            // event purge is not held
            ArchiverShard.await("re-seeded member purged", 20_000, () -> back.logStartPosition() > seededStart &&
                back.logPurgeHeldBytes() == 0 && firstSeq(away) > seededFirst && back.purgeHeldSegments() == 0);
        }
        catch (final AssertionError e)
        {
            throw new AssertionError("log start " + seededStart + " -> " + back.logStartPosition() + " held " +
                back.logPurgeHeldBytes() + "; first seq " + seededFirst + " -> " + firstSeq(away) + " held segments " +
                back.purgeHeldSegments() + " segments " + EventFiles.readSegments(new File(shard.memberDir(away), "events")) +
                " days " + java.util.Arrays.toString(back.eventIndex().days()), e);
        }
    }

    @Test
    @Order(5)
    void theArchiveAloneReplaysToTheMembersState() throws IOException
    {
        final ArchiveReplay.Result all = ArchiveReplay.verify(store, 0, -1, ShardStateMachineFactory.load(), tmpDir);
        assertTrue(all.ok(), all.toString());
        assertTrue(all.ranges() >= 11 && all.snapshotsMatched() >= 11 && all.eventsCompared() > 10 * ORDERS_PER_DAY, all.toString());
        final long newest = newestDaySnapshot(0);
        assertEquals(newest, all.endPosition(), "replayed up to the newest archived day snapshot");
        // the member's own CommandApplied at that position carries the same chain hash
        assertEquals(memberChainHash(0, all.verifiedSeq(), all.commandPosition()), all.lastChainHash());
        // from a later snapshot: the same end
        final ArchiveReplay.Result later = ArchiveReplay.verify(store, 0, newestDaySnapshotBefore(0, newest), ShardStateMachineFactory.load(), tmpDir);
        assertTrue(later.ok() && later.ranges() == 1, later.toString());
        assertEquals(all.lastChainHash(), later.lastChainHash());
        assertEquals(all.endPosition(), later.endPosition());
        try (Stream<Path> left = Files.list(tmpDir))
        {
            assertEquals(0, left.count(), "downloads removed");
        }
    }

    // ---- helpers ----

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

    private void awaitDaySnapshots(final int[] members)
    {
        final long latest = newestDaySnapshot(shard.awaitLeader());
        for (final int m : members)
        {
            ArchiverShard.await("member " + m + ": day snapshot " + latest, 60_000, () -> confirmed(m, latest));
        }
    }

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

    private TreeMap<Long, Integer> daySnapshots(final int m)
    {
        try
        {
            return (RaftLogs.readDaySnapshots(shard.memberDir(m).toPath()));
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private long newestDaySnapshot(final int m)
    {
        return daySnapshots(m).lastKey();
    }

    private long newestDaySnapshotBefore(final int m, final long position)
    {
        return daySnapshots(m).lowerKey(position);
    }

    private long firstSeq(final int m)
    {
        final List<EventFiles.Segment> segs = EventFiles.readSegments(new File(shard.memberDir(m), "events"));
        return segs.isEmpty() ? -1 : segs.get(0).firstSeq();
    }

    /** Bytes under a member directory. */
    private long du(final int m)
    {
        try (Stream<Path> files = Files.walk(shard.memberDir(m).toPath()))
        {
            return files.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum();
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static String sizesText(final List<long[]> sizes)
    {
        final StringBuilder sb = new StringBuilder();
        for (final long[] s : sizes)
        {
            sb.append(java.util.Arrays.toString(s)).append(' ');
        }
        return sb.toString();
    }

    /** Hex chain hash of the member's first CommandApplied after {@code afterSeq}, which must be at {@code position}. */
    private String memberChainHash(final int m, final long afterSeq, final long position)
    {
        final String[] hash = new String[1];
        try (EventFiles events = new EventFiles(shard.memberDir(m), afterSeq))
        {
            final long deadline = System.currentTimeMillis() + 10_000;
            while (hash[0] == null && System.currentTimeMillis() < deadline)
            {
                events.poll((b, o, l) ->
                {
                    if (hash[0] == null && Events.templateId(b, o) == CommandAppliedDecoder.TEMPLATE_ID)
                    {
                        assertEquals(position, Events.logPosition(b, o));
                        final byte[] h = new byte[HashChain.HASH_LENGTH];
                        b.getBytes(o + MessageHeaderDecoder.ENCODED_LENGTH + CommandAppliedDecoder.chainHashEncodingOffset(), h);
                        hash[0] = HexFormat.of().formatHex(h);
                    }
                }, 100);
            }
        }
        assertNotNull(hash[0], "no CommandApplied after " + afterSeq + " on member " + m);
        return hash[0];
    }
}
