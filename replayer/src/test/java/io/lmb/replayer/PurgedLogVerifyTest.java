package io.lmb.replayer;

import io.lmb.api.ShardStateMachineFactory;
import io.lmb.cluster.ClusterNode;
import io.lmb.cluster.RaftLogReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A member whose Raft log was purged by {@code lmb.cluster.log.retainDays} verifies from its earliest snapshot. */
@Timeout(180)
class PurgedLogVerifyTest
{
    @Test
    void purgedMemberDirVerifiesFromTheSnapshot()
    {
        try (TestShard shard = new TestShard("purged", 1, 28250))
        {
            shard.logRetainDays = 1;
            shard.segmentLength = 512 * 1024;
            shard.startAll();
            shard.awaitLeader();
            shard.send("SymbolDefinition correlationId=1 symbolId=1 ticker=ACME tickSize=1 lotSize=1 referencePrice=10000 " +
                "maxOrderQty=100000 priceBandBps=1000 initialState=CONTINUOUS");
            shard.send("RiskLimitUpdate correlationId=2 firmId=1 creditBudget=1000000000000 maxPositionPerSymbol=1000000 enabled=TRUE");
            shard.send("RiskLimitUpdate correlationId=3 firmId=2 creditBudget=1000000000000 maxPositionPerSymbol=1000000 enabled=TRUE");
            long commands = 3;
            // day 1 spans more than one archive segment, so the purge can move the log start
            commands += orders(shard, 0, 4000); // about 640 KiB of log
            shard.send("DayRollover correlationId=10 tradingDate=20260102");
            commands++;
            shard.awaitEntries(commands);
            commands += orders(shard, 5000, 10);
            shard.send("DayRollover correlationId=11 tradingDate=20260103");
            commands++;
            shard.awaitEntries(commands);
            final ClusterNode node = shard.nodes[0];
            try
            {
                TestShard.await("purge", 20_000, () -> node.logStartPosition() > 0 && node.logKeepPosition() > 0);
            }
            catch (final AssertionError e)
            {
                throw new AssertionError(e.getMessage() + ": rolls=" + node.service().dayRolls() + " daySnapshots=" +
                    node.service().daySnapshotsTaken() + " rollAt=" + node.service().dayRollPosition() + " start=" +
                    node.logStartPosition() + " keep=" + node.logKeepPosition() + " commit=" + node.commitPosition(), e);
            }
            commands += orders(shard, 6000, 10);
            shard.awaitEntries(commands);
            shard.awaitCommitSettles();
            final long keep = node.logKeepPosition();
            final File dir = shard.memberDir(0);
            shard.nodes[0].close();
            shard.nodes[0] = null;

            try (RaftLogReader log = RaftLogReader.open(dir))
            {
                assertTrue(log.startPosition() > 0, "log purged");
                // retainDays=1: the day snapshots of the last two rolls (CM + service each) stay, from keep on
                assertEquals(4, log.snapshots().size(), log.snapshots().toString());
                assertTrue(log.snapshots().stream().allMatch(s -> s.logPosition() >= keep), log.snapshots().toString());
                assertTrue(log.startPosition() <= keep);
            }
            final OfflineVerifier.Report report = OfflineVerifier.verify(
                dir, ShardStateMachineFactory.load(), new OfflineVerifier.Options(-1, false, -1));
            assertNull(report.divergence(), report.toString());
            assertTrue(report.snapshotPosition() > 0, report.toString());
            assertTrue(report.eventsCompared() > 0, report.toString());
            assertEquals(0, VerifyMain.run(new String[] { dir.getPath() }));
        }
    }

    private static int orders(final TestShard shard, final int first, final int count)
    {
        for (int i = first; i < first + count; i++)
        {
            final boolean buy = (i & 1) == 0;
            shard.send("NewOrder sessionId=1 clOrdId=" + (100 + i) + " firmId=" + (buy ? 1 : 2) + " accountId=1 symbolId=1 side=" +
                (buy ? "BUY" : "SELL") + " ordType=LIMIT timeInForce=DAY price=" + (buy ? 9000 : 11000) +
                " quantity=100 possResend=FALSE");
        }
        return count;
    }
}
