package io.lmb.cluster;

import io.lmb.api.CommandClient;
import io.lmb.cluster.client.ClusterVenueClients;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code lmb.cluster.purge.requireArchived}: event retention and the Raft log purge delete only what
 * {@code archived.log} covers; a ledger that grows releases the purge without a restart. Ports 32300-32309, 32340-32349.
 */
@Timeout(300)
class PurgeGateTest
{
    private static final String SHA = "cd".repeat(32);

    @Test
    void purgesFollowTheLedger()
    {
        try (TestCluster cluster = new TestCluster("purge-gate", 1, 32300))
        {
            final NodeConfig config = LogRetentionTest.small(cluster, 0, 1);
            config.purgeRequireArchived = true;
            config.eventRetention = new EventRetention(0, 0, 1, TimeUnit.MILLISECONDS.toNanos(50));
            final ClusterNode node = cluster.start(config);
            cluster.awaitLeader();
            final ClusterVenueClients clients = cluster.clients("gate");
            final CommandClient cmd = clients.commandClient(0);
            final TestMachine m0 = cluster.factory.created.get(0);
            long expected = 0;
            for (int day = 1; day <= 3; day++)
            {
                LogRetentionTest.sendBulk(cmd, day * 1000L, 200);
                LogRetentionTest.roll(cmd, 20260100 + day);
                expected += 201;
                final long e = expected;
                final int d = day;
                TestCluster.await("day " + day, 20_000, () -> m0.commands() == e && node.service().daySnapshotsTaken() == d);
            }
            final EventStore store = node.service().store();
            final EventIndex.Segment[] segs = node.eventIndex().segments();
            assertEquals(4, segs.length, "three closed days and the live segment");
            final Path memberDir = config.memberDir().toPath();
            final long[] snaps = DaySnapshots.read(memberDir.resolve(DaySnapshots.FILE_NAME).toFile()).stream()
                .mapToLong(DaySnapshots.Entry::snapshotPosition).distinct().sorted().toArray();
            assertEquals(3, snaps.length);

            // no ledger: retention selects two segments and the log purge wants [0, snap2), nothing goes
            TestCluster.await("held", 10_000, () -> store.heldSegments() == 2 && node.logPurgeHeldBytes() > 0 &&
                node.logKeepPosition() == snaps[1]);
            assertEquals(0, store.purgedCount());
            assertEquals(segs[0].firstSeq(), node.eventIndex().firstSeq());
            assertEquals(0, node.logStartPosition());
            assertEquals(0, node.logBytesPurged());
            final long heldAll = node.logPurgeHeldBytes();

            // the archiver confirms the oldest day (no snapshot line): exactly that prefix goes, the snapshot stays
            ArchiveLedger.appendEvents(memberDir, segs[0].firstSeq(), segs[0].lastSeq(), "e1", SHA);
            ArchiveLedger.appendRaft(memberDir, 0, snaps[0], "r1", SHA);
            TestCluster.await("oldest day purged", 10_000, () -> store.purgedCount() == 1 && node.logStartPosition() > 0);
            assertEquals(1, store.heldSegments());
            assertEquals(segs[1].firstSeq(), node.eventIndex().firstSeq());
            final long start1 = node.logStartPosition();
            assertTrue(start1 <= snaps[0], start1 + " <= " + snaps[0]);
            assertTrue(hasSnapshot(memberDir, snaps[0]), "a snapshot without a snapshot line stays");
            TestCluster.await("held shrinks", 10_000, () -> node.logPurgeHeldBytes() < heldAll);

            // a gap in raft coverage stops the log purge at the gap
            final long mid = snaps[0] + (snaps[1] - snaps[0]) / 2;
            ArchiveLedger.appendRaft(memberDir, mid, snaps[1], "r2b", SHA);
            sleep(1500);
            assertEquals(start1, node.logStartPosition());
            assertTrue(node.logPurgeHeldBytes() > 0);

            // the archiver catches up: same result as without the gate
            ArchiveLedger.appendRaft(memberDir, snaps[0], mid, "r2a", SHA);
            ArchiveLedger.appendSnapshot(memberDir, snaps[0], "s1", SHA);
            ArchiveLedger.appendEvents(memberDir, segs[1].firstSeq(), segs[1].lastSeq(), "e2", SHA);
            TestCluster.await("released", 10_000, () -> store.purgedCount() == 2 && store.heldSegments() == 0 &&
                node.logPurgeHeldBytes() == 0 && node.logStartPosition() > snaps[0]);
            assertEquals(segs[2].firstSeq(), node.eventIndex().firstSeq());
            assertTrue(node.logStartPosition() <= snaps[1]);
            assertTrue(!hasSnapshot(memberDir, snaps[0]), "an archived old snapshot goes");
            assertTrue(hasSnapshot(memberDir, snaps[1]));
            assertEquals(0, node.logPurgeFailures());
            cmd.close();
            clients.close();
        }
    }

    @Test
    void aManualSnapshotNeedsOnlyTheRaftLogUpToKeep()
    {
        try (TestCluster cluster = new TestCluster("purge-gate-manual", 1, 32340))
        {
            final NodeConfig config = LogRetentionTest.small(cluster, 0, 1);
            config.purgeRequireArchived = true;
            final ClusterNode node = cluster.start(config);
            cluster.awaitLeader();
            final ClusterVenueClients clients = cluster.clients("gate-manual");
            final CommandClient cmd = clients.commandClient(0);
            final Path memberDir = config.memberDir().toPath();
            LogRetentionTest.sendBulk(cmd, 1000L, 100);
            LogRetentionTest.roll(cmd, 20260101);
            TestCluster.await("day 1", 20_000, () -> node.service().daySnapshotsTaken() == 1);
            LogRetentionTest.sendBulk(cmd, 2000L, 100);
            final long before = node.snapshotCount();
            TestCluster.await("snapshot requested", 10_000, node::triggerSnapshot);
            TestCluster.await("manual snapshot", 20_000, () -> node.snapshotCount() > before);
            for (int day = 2; day <= 3; day++)
            {
                LogRetentionTest.sendBulk(cmd, day * 10_000L, 100);
                LogRetentionTest.roll(cmd, 20260100 + day);
                final int d = day;
                TestCluster.await("day " + day, 20_000, () -> node.service().daySnapshotsTaken() == d);
            }
            final long[] snaps = DaySnapshots.read(memberDir.resolve(DaySnapshots.FILE_NAME).toFile()).stream()
                .mapToLong(DaySnapshots.Entry::snapshotPosition).distinct().sorted().toArray();
            assertEquals(3, snaps.length);
            final long manual;
            try (RaftLogReader log = RaftLogReader.open(memberDir.toFile()))
            {
                manual = log.snapshots().stream().mapToLong(RaftLogReader.Snapshot::logPosition)
                    .filter(p -> p > snaps[0] && p < snaps[1]).findFirst().orElseThrow();
            }
            TestCluster.await("held", 10_000, () -> node.logKeepPosition() == snaps[1] && node.logPurgeHeldBytes() > 0);

            // the oldest day and its snapshot archived: that snapshot goes, the manual one (log not archived) stays
            ArchiveLedger.appendRaft(memberDir, 0, snaps[0], "r1", SHA);
            ArchiveLedger.appendSnapshot(memberDir, snaps[0], "s1", SHA);
            TestCluster.await("day snapshot 1 purged", 10_000, () -> !hasSnapshot(memberDir, snaps[0]));
            sleep(1500);
            assertTrue(hasSnapshot(memberDir, manual), "a manual snapshot stays while the log up to keep is not archived");
            assertTrue(node.logPurgeHeldBytes() > 0);

            // the log up to keep archived: the manual snapshot goes without a snapshot line of its own
            ArchiveLedger.appendRaft(memberDir, snaps[0], snaps[1], "r2", SHA);
            TestCluster.await("released", 10_000, () -> !hasSnapshot(memberDir, manual) && node.logPurgeHeldBytes() == 0);
            assertTrue(hasSnapshot(memberDir, snaps[1]));
            assertTrue(hasSnapshot(memberDir, snaps[2]));
            assertEquals(0, node.logPurgeFailures());
            cmd.close();
            clients.close();
        }
    }

    private static boolean hasSnapshot(final Path memberDir, final long position)
    {
        try (RaftLogReader log = RaftLogReader.open(memberDir.toFile()))
        {
            return log.snapshots().stream().anyMatch(s -> s.logPosition() == position);
        }
    }

    private static void sleep(final long ms)
    {
        try
        {
            Thread.sleep(ms);
        }
        catch (final InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }
}
