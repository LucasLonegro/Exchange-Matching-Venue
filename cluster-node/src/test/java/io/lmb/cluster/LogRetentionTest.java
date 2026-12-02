package io.lmb.cluster;

import io.lmb.api.CommandClient;
import io.lmb.api.VenueClients;
import io.lmb.cluster.client.ClusterEventStreamClient;
import io.lmb.cluster.client.ClusterVenueClients;
import io.lmb.cluster.client.EventProtocol;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Snapshot at each day roll and Raft log purging ({@code lmb.cluster.log.retainDays}). Ports 31500-31549, 32200-32229. */
@Timeout(300)
class LogRetentionTest
{
    private static final int COMMAND_BYTES = 4096;

    /** Small segments so that a test "day" spans several of them. */
    static NodeConfig small(final TestCluster cluster, final int member, final int retainDays)
    {
        final NodeConfig c = cluster.config(member);
        c.snapshotTermLength = 512 * 1024;
        c.archiveSegmentLength = 512 * 1024;
        c.logRetainDays = retainDays;
        c.purgeRequireArchived = false; // no archiver here: purge as configured (PurgeGateTest covers the gate)
        c.logPurgeIntervalNs = TimeUnit.MILLISECONDS.toNanos(500);
        c.daySnapshotTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        return c;
    }

    @Test
    void snapshotOncePerRollNotOnARejectedRollNotAgainAfterRestart()
    {
        try (TestCluster cluster = new TestCluster("dayroll-snapshot", 1, 31500))
        {
            cluster.start(small(cluster, 0, 0));
            cluster.awaitLeader();
            ClusterVenueClients clients = cluster.clients("dr1");
            CommandClient cmd = clients.commandClient(0);
            sendOrders(cmd, 1, 5);
            roll(cmd, 20260105);
            final ClusterNode node = cluster.nodes[0];
            TestCluster.await("day snapshot", 10_000, () -> node.snapshotCount() == 1 && node.service().daySnapshotsTaken() == 1);
            assertEquals(20260105, node.service().daySnapshotDate());
            assertEquals(1, node.daySnapshotRequests());

            roll(cmd, 20260105); // same date: no DayRolled, no snapshot
            sendOrders(cmd, 10, 5);
            final TestMachine m0 = cluster.factory.created.get(0);
            TestCluster.await("commands", 10_000, () -> m0.commands() == 12);
            sleep(1500);
            assertEquals(1, node.snapshotCount());
            assertEquals(1, node.daySnapshotRequests());
            cmd.close();
            clients.close();

            // restart: recovers from the day snapshot, the covered roll is not replayed, no new snapshot
            cluster.stop(0);
            final ClusterNode restarted = cluster.start(small(cluster, 0, 0));
            cluster.awaitLeader();
            final TestMachine m1 = cluster.factory.created.get(1);
            TestCluster.await("replay", 10_000, () -> m1.commands() == 12);
            sleep(1500);
            assertEquals(0, restarted.snapshotCount());
            assertEquals(0, restarted.daySnapshotRequests());
            assertEquals(20260105, m1.tradingDate());

            // a roll made with the trigger off is caught up after a restart with it on (stands for a leader
            // lost between the roll and its snapshot)
            cluster.stop(0);
            final NodeConfig off = small(cluster, 0, 0);
            off.snapshotOnDayRoll = false;
            final ClusterNode noTrigger = cluster.start(off);
            cluster.awaitLeader();
            clients = cluster.clients("dr2");
            cmd = clients.commandClient(0);
            roll(cmd, 20260106);
            final TestMachine m2 = cluster.factory.created.get(2);
            TestCluster.await("roll applied", 10_000, () -> m2.tradingDate() == 20260106);
            sleep(500);
            assertEquals(0, noTrigger.snapshotCount());
            cmd.close();
            clients.close();
            cluster.stop(0);
            final ClusterNode caughtUp = cluster.start(small(cluster, 0, 0));
            cluster.awaitLeader();
            TestCluster.await("catch-up snapshot", 15_000, () -> caughtUp.snapshotCount() == 1 &&
                caughtUp.service().daySnapshotDate() == 20260106);
            sleep(1500);
            assertEquals(1, caughtUp.snapshotCount());
            assertEquals(1, caughtUp.daySnapshotRequests());
            assertEquals(0, caughtUp.service().daySnapshotsMissed());
        }
    }

    @Test
    void retainOneDayMovesTheLogStartAndTheNodeRestartsAndServes()
    {
        try (TestCluster cluster = new TestCluster("retain-single", 1, 31510))
        {
            cluster.start(small(cluster, 0, 1));
            cluster.awaitLeader();
            final ClusterVenueClients clients = cluster.clients("rs");
            final CommandClient cmd = clients.commandClient(0);
            final ClusterNode node = cluster.nodes[0];
            final TestMachine m0 = cluster.factory.created.get(0);
            long expected = 0;
            final long[] rollAt = new long[4];
            for (int day = 1; day <= 3; day++)
            {
                sendBulk(cmd, day * 1000L, 200);
                roll(cmd, 20260100 + day);
                expected += 201;
                final long e = expected;
                final int d = day;
                TestCluster.await("day " + day, 20_000, () -> m0.commands() == e && node.service().daySnapshotsTaken() == d);
                rollAt[day] = node.service().dayRollPosition();
            }
            TestCluster.await("purge", 10_000, () -> node.logKeepPosition() > rollAt[1]);
            final long keep = node.logKeepPosition();
            assertTrue(keep >= rollAt[2], "kept from the day-2 snapshot");
            TestCluster.await("log start moved", 10_000, () -> node.logStartPosition() > rollAt[1]);
            assertTrue(node.logStartPosition() <= keep);
            assertTrue(node.logBytesPurged() > 0);
            assertEquals(0, node.logPurgeFailures());

            final File memberDir = node.config().memberDir();
            try (RaftLogReader log = RaftLogReader.open(memberDir))
            {
                assertTrue(log.startPosition() > 0);
                assertTrue(log.snapshots().stream().allMatch(s -> s.logPosition() >= keep), log.snapshots().toString());
                final long[] entries = { 0 };
                final long reached = log.read(keep, log.recordedPosition(), (p, t, s, b, o, l) -> entries[0]++);
                assertEquals(log.recordedPosition(), reached);
                assertTrue(entries[0] >= 201);
            }

            final long seq = m0.lastEventSeq();
            cmd.close();
            cluster.stop(0);
            cluster.start(small(cluster, 0, 1));
            cluster.awaitLeader();
            final TestMachine m1 = cluster.factory.created.get(1);
            TestCluster.await("recovered", 10_000, () -> m1.lastEventSeq() == seq);
            assertTrue(m1.restoredFromSnapshot);
            final CommandClient cmd2 = cluster.clients("rs2").commandClient(0);
            sendOrders(cmd2, 9000, 3);
            final long total = expected + 3;
            TestCluster.await("serves", 10_000, () -> m1.commands() == total);
        }
    }

    @Test
    void followerAwayAcrossTwoRollsAndAnEmptyDiskMemberCatchUpFromTheSnapshot()
    {
        try (TestCluster cluster = new TestCluster("retain-three", 3, 32200))
        {
            long awayEnd = 0;
            for (int m = 0; m < 3; m++)
            {
                cluster.start(small(cluster, m, 1));
            }
            final int leader = cluster.awaitLeader();
            final int away = (leader + 1) % 3;
            final int other = (leader + 2) % 3;
            final ClusterVenueClients clients = cluster.clients("r3");
            final CommandClient cmd = clients.commandClient(0);
            final TestMachine lm = cluster.factory.created.get(leader);
            long expected = 0;
            for (int day = 1; day <= 3; day++)
            {
                if (day == 2)
                {
                    // Under the day-1 burst one follower may lose its log image (the log publication runs at the
                    // fastest follower's pace) and catch up through the leader's archive some seconds later.
                    // Stopping the other follower before that would leave no quorum: the shard would hold an
                    // election and drop what the client offers meanwhile.
                    final long e = expected;
                    TestCluster.await("all members at day 1", 30_000, () -> cluster.nodes[away].service().commandsApplied() == e &&
                        cluster.nodes[other].service().commandsApplied() == e);
                    awayEnd = cluster.nodes[away].commitPosition();
                    cluster.stop(away);
                }
                sendBulk(cmd, day * 1000L, 200);
                roll(cmd, 20260100 + day);
                expected += 201;
                final long e = expected;
                final int d = day;
                TestCluster.await("day " + day, 20_000, () -> lm.commands() == e &&
                    cluster.nodes[leader].service().daySnapshotsTaken() == d);
            }
            final ClusterNode ln = cluster.nodes[leader];
            // past the end of the away member's log: an earlier purge (one roll back) leaves it able to catch up
            final long end = awayEnd;
            assertTrue(end > 0);
            TestCluster.await("leader purged", 10_000, () -> ln.logKeepPosition() > end && ln.logStartPosition() > end);
            TestCluster.await("other purged", 10_000, () -> cluster.nodes[other].logStartPosition() > end);

            // started without the re-seed (stands for a member that ran partitioned while the peers purged): it
            // cannot catch up; the watchdog sees it and calls the handler (the main exits to be restarted)
            final NodeConfig stuckConfig = small(cluster, away, 1);
            stuckConfig.logSeedFromPeers = false;
            stuckConfig.logBehindCheckNs = TimeUnit.MILLISECONDS.toNanos(500);
            final java.util.concurrent.atomic.AtomicBoolean behind = new java.util.concurrent.atomic.AtomicBoolean();
            stuckConfig.onLogBehindPeers = () -> behind.set(true);
            final ClusterNode stuck = cluster.start(stuckConfig);
            assertFalse(stuck.reseeded());
            TestCluster.await("behind detected", 20_000, behind::get);
            assertTrue(stuck.logBehindPeers());
            cluster.stop(away);

            // the member away for two rolls: its log ends before the peers' logs start
            final ClusterNode back = cluster.start(small(cluster, away, 1));
            assertTrue(back.reseeded());
            final long seq = lm.lastEventSeq();
            TestCluster.await("caught up", 30_000, () -> back.service().lastEventSeq() == seq);
            sendOrders(cmd, 7000, 3);
            TestCluster.await("follows", 10_000, () -> lm.commands() == 201 * 3 + 3);
            assertTrue(lm.lastEventSeq() > seq);
            TestCluster.await("follows live", 10_000, () -> back.service().lastEventSeq() == lm.lastEventSeq());

            // right after the re-seed: the DayRolled of the latest roll lies in the events this member never
            // recorded; the seeded snapshot carries that day start, so its day index, its DAY_START and its
            // day-roll state equal the leader's (it answers GAP for the day's events: the client asks a peer)
            assertSameDay("after re-seed", ln, back);
            assertEquals(ln.eventIndex().latestDayStart(), resolveDayStartThroughClient(clients));
            // and after one more roll
            roll(cmd, 20260104);
            TestCluster.await("day 4", 20_000, () -> ln.service().daySnapshotsTaken() == 4);
            TestCluster.await("member rolled", 10_000, () -> back.service().lastEventSeq() == lm.lastEventSeq());
            assertSameDay("after the next roll", ln, back);
            assertEquals(20260104, back.eventIndex().latestTradingDate());
            assertEquals(ln.eventIndex().latestDayStart(), resolveDayStartThroughClient(clients));

            // an empty-disk member
            final File otherDir = cluster.nodes[other].config().memberDir();
            cluster.stop(other);
            IoUtil.delete(otherDir, false);
            assertFalse(otherDir.exists());
            final ClusterNode fresh = cluster.start(small(cluster, other, 1));
            assertTrue(fresh.reseeded());
            TestCluster.await("empty member caught up", 30_000, () -> fresh.service().lastEventSeq() == lm.lastEventSeq());

            // quorum without the old leader: the two re-seeded members carry the shard
            cluster.stop(leader);
            final int newLeader = cluster.awaitLeaderOtherThan(leader);
            final CommandClient cmd2 = cluster.clients("r3b").commandClient(0);
            sendOrders(cmd2, 8000, 3);
            final ClusterNode nl = cluster.nodes[newLeader];
            TestCluster.await("serves without the old leader", 20_000, () -> nl.service().commandsApplied() >= 3 &&
                cluster.nodes[away].service().lastEventSeq() == cluster.nodes[other].service().lastEventSeq() &&
                nl.service().lastEventSeq() > lm.lastEventSeq());
        }
    }

    @Test
    void backupDownWhileTheLogWasPurgedRestartsOnFreshDirectories()
    {
        try (TestCluster cluster = new TestCluster("retain-backup", 1, 31520))
        {
            cluster.start(small(cluster, 0, 1));
            cluster.awaitLeader();
            final CommandClient cmd = cluster.clients("rb").commandClient(0);
            final ClusterNode node = cluster.nodes[0];
            final TestMachine m0 = cluster.factory.created.get(0);
            final java.util.function.Consumer<io.aeron.cluster.ClusterBackup.Context> fast = ctx -> ctx
                .sourceType(io.aeron.cluster.ClusterBackup.SourceType.ANY)
                .clusterBackupCoolDownIntervalNs(TimeUnit.MILLISECONDS.toNanos(200))
                .clusterBackupResponseTimeoutNs(TimeUnit.SECONDS.toNanos(1));
            sendOrders(cmd, 1, 5);
            TestCluster.await("applied", 10_000, () -> m0.commands() == 5);
            try (ClusterBackupNode backup = ClusterBackupNode.launch(small(cluster, 0, 1), "127.0.0.1", 31540, fast))
            {
                TestCluster.await("backup following", 20_000, () -> backup.state() ==
                    io.aeron.cluster.ClusterBackup.State.BACKING_UP && backup.liveLogPosition() >= node.commitPosition());
            }
            // the backup is down for three rolls; the member purges what the backup would replay from
            long expected = 5;
            for (int day = 1; day <= 3; day++)
            {
                sendBulk(cmd, day * 1000L, 200);
                roll(cmd, 20260100 + day);
                expected += 201;
                final long e = expected;
                final int d = day;
                TestCluster.await("day " + day, 20_000, () -> m0.commands() == e && node.service().daySnapshotsTaken() == d);
            }
            TestCluster.await("purged", 10_000, () -> node.logStartPosition() > 0);
            try (ClusterBackupNode backup = ClusterBackupNode.launch(small(cluster, 0, 1), "127.0.0.1", 31540, fast))
            {
                TestCluster.await("backup restarted on fresh dirs, resets=" + backup.resets(), 30_000, () ->
                    backup.resets() >= 1 && backup.state() == io.aeron.cluster.ClusterBackup.State.BACKING_UP &&
                    backup.liveLogPosition() >= node.commitPosition());
                final File backupDir = new File(cluster.config(0).dataDir, "cluster-backup/shard-0");
                assertTrue(new File(backupDir, "cluster.replaced").isDirectory());
                sendOrders(cmd, 9000, 3);
                final long total = expected + 3;
                TestCluster.await("applied", 10_000, () -> m0.commands() == total);
                TestCluster.await("backup keeps up", 10_000, () -> backup.liveLogPosition() >= node.commitPosition());
            }
        }
    }

    private static void assertSameDay(final String when, final ClusterNode leader, final ClusterNode member)
    {
        TestCluster.await(when + ": index ready", 10_000, () -> member.eventIndex().isReady());
        final EventIndex li = leader.eventIndex();
        final EventIndex mi = member.eventIndex();
        assertTrue(li.latestDayStart() > 0, when);
        assertEquals(li.latestDayStart(), mi.latestDayStart(), when + ": day start");
        assertEquals(li.latestTradingDate(), mi.latestTradingDate(), when + ": trading date");
        assertEquals(li.latestDayStart(), EventStreamServer.resolveAfter(EventProtocol.DAY_START, mi), when + ": DAY_START");
        assertEquals(leader.service().dayRollDate(), member.service().dayRollDate(), when + ": day roll date");
        assertEquals(li.latestTradingDate(), member.service().dayRollDate(), when + ": day roll date");
    }

    /** DAY_START as a consumer sees it (any member; a member that lacks the day answers GAP and the next is asked). */
    private static long resolveDayStartThroughClient(final ClusterVenueClients clients)
    {
        final ClusterEventStreamClient s = (ClusterEventStreamClient)clients.eventStream(0, VenueClients.DAY_START);
        try
        {
            TestCluster.await("DAY_START resolved", 20_000, () ->
            {
                s.poll((b, o, l) -> { }, 10);
                return s.resolvedStart() >= 0 && s.lastEventSeq() > s.resolvedStart();
            });
            return s.resolvedStart();
        }
        finally
        {
            s.close();
        }
    }

    static void roll(final CommandClient cmd, final int tradingDate)
    {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[64]);
        final int len = TestMachine.dayRollover(b, tradingDate, tradingDate);
        offer(cmd, b, len);
    }

    private static void sendOrders(final CommandClient cmd, final long firstId, final int count)
    {
        for (long id = firstId; id < firstId + count; id++)
        {
            TestCluster.send(cmd, id, 10_000);
        }
    }

    /** Large commands (NewOrder plus padding) so that a day fills more than one archive segment. */
    static void sendBulk(final CommandClient cmd, final long firstId, final int count)
    {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[COMMAND_BYTES]);
        for (long id = firstId; id < firstId + count; id++)
        {
            TestMachine.newOrder(b, id);
            offer(cmd, b, COMMAND_BYTES);
        }
    }

    private static void offer(final CommandClient cmd, final UnsafeBuffer b, final int len)
    {
        TestCluster.await("offer", 30_000, () ->
        {
            cmd.poll();
            return cmd.offer(b, 0, len);
        });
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
