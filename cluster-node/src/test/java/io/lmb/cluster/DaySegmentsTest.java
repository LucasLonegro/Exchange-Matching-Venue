package io.lmb.cluster;

import io.lmb.api.CommandClient;
import io.lmb.api.VenueClients;
import io.lmb.cluster.client.ClientConfig;
import io.lmb.cluster.client.ClusterEventStreamClient;
import io.lmb.cluster.client.ClusterVenueClients;
import io.lmb.common.Events;
import io.lmb.sbe.DayRolledDecoder;
import io.lmb.sbe.SymbolStateChangedDecoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Day segments: roll at DayRolled, day index, DAY_START / EARLIEST, retention by days, TOO_OLD surfaced. */
@Timeout(180)
class DaySegmentsTest
{
    private static final int DAY1 = 20260105;
    private static final int DAY2 = 20260106;
    private static final int DAY3 = 20260107;
    private static final int DAY4 = 20260108;

    @Test
    void threeMembersRollAtTheDayBoundaryAndALiveFollowerCrossesBothRolls() throws Exception
    {
        try (TestCluster cluster = new TestCluster("days", 3, 31250).startAll())
        {
            final int leader = cluster.awaitLeader();
            final int pinned = (leader + 1) % 3;
            final int restartee = (leader + 2) % 3;
            final ClusterVenueClients clients = cluster.clients("days");
            final ClusterVenueClients[] perMember = new ClusterVenueClients[3];
            for (int m = 0; m < 3; m++)
            {
                perMember[m] = pinnedClients(cluster, m);
                final EventIndex index = cluster.nodes[m].eventIndex();
                TestCluster.await("member " + m + " ready", 10_000, index::isReady);
            }

            // never rolled: DAY_START resolves to 0
            final ClusterEventStreamClient early = (ClusterEventStreamClient)clients.eventStream(0, VenueClients.DAY_START);
            final TestCluster.Collector fromDayStart = new TestCluster.Collector(early);
            final TestCluster.Collector follower = new TestCluster.Collector(perMember[pinned].eventStream(0, 0));
            final ClusterEventStreamClient followerStream = (ClusterEventStreamClient)follower.stream;

            long id = 0;
            long commands = 0;
            try (CommandClient cmd = clients.commandClient(0))
            {
                for (int i = 0; i < 5; i++)
                {
                    TestCluster.send(cmd, ++id, 10_000);
                }
                commands += 5;
                follower.awaitCommandApplied(commands, 10_000);
                fromDayStart.awaitCommandApplied(commands, 10_000);
                assertEquals(0, early.resolvedStart());
                assertEquals(1L, fromDayStart.seqs.get(0));

                TestCluster.sendDayRollover(cmd, DAY1, 10_000);
                follower.awaitCommandApplied(++commands, 10_000);
                final long d1 = dayRolledSeqs(follower).get(0);

                for (int i = 0; i < 3; i++)
                {
                    TestCluster.send(cmd, ++id, 10_000);
                }
                commands += 3;
                follower.awaitCommandApplied(commands, 10_000);

                // a member restarted mid-day after the roll keeps its day index
                cluster.stop(restartee);
                for (int i = 0; i < 3; i++)
                {
                    TestCluster.send(cmd, ++id, 10_000);
                }
                commands += 3;
                follower.awaitCommandApplied(commands, 10_000);
                cluster.start(restartee);
                final long midDay = follower.stream.lastEventSeq();
                TestCluster.await("restarted member caught up", 30_000, () -> cluster.nodes[restartee].eventIndex().isReady() &&
                    cluster.nodes[restartee].eventIndex().lastSeq() == midDay);
                assertEquals(d1, cluster.nodes[restartee].eventIndex().latestDayStart());
                final ClusterEventStreamClient restarteeDayStart =
                    (ClusterEventStreamClient)perMember[restartee].eventStream(0, VenueClients.DAY_START);
                final TestCluster.Collector rd = new TestCluster.Collector(restarteeDayStart);
                rd.awaitSeq(d1 + 1, 10_000);
                assertEquals(d1, restarteeDayStart.resolvedStart());
                restarteeDayStart.close();

                TestCluster.sendDayRollover(cmd, DAY2, 10_000);
                follower.awaitCommandApplied(++commands, 10_000);
                for (int i = 0; i < 3; i++)
                {
                    TestCluster.send(cmd, ++id, 10_000);
                }
                commands += 3;
                follower.awaitCommandApplied(commands, 10_000);
                final List<Long> rolled = dayRolledSeqs(follower);
                assertEquals(2, rolled.size());
                final long d2 = rolled.get(1);
                final long last = follower.stream.lastEventSeq();
                for (int m = 0; m < 3; m++)
                {
                    final EventIndex index = cluster.nodes[m].eventIndex();
                    TestCluster.await("member " + m + " at " + last, 20_000, () -> index.lastSeq() == last);
                }

                // the follower crossed both rolls on its member, re-asking only once per roll
                assertEquals(pinned, followerStream.connectedMemberId());
                assertEquals(0, followerStream.unavailableResponses());
                assertEquals(3, followerStream.reconnects(), "one request per segment");
                fromDayStart.awaitSeq(last, 10_000);

                for (int m = 0; m < 3; m++)
                {
                    final EventIndex index = cluster.nodes[m].eventIndex();
                    assertArrayEquals(new EventIndex.Day[]{ new EventIndex.Day(DAY1, d1), new EventIndex.Day(DAY2, d2) },
                        index.days(), "member " + m);
                    assertEquals(d2, index.latestDayStart());
                    assertEquals(DAY2, index.latestTradingDate());
                    for (final long d : new long[]{ d1, d2 })
                    {
                        assertBoundary(index, d, "member " + m);
                    }
                    final EventIndex.Segment[] segs = index.segments();
                    assertEquals(m == restartee ? 4 : 3, segs.length, "member " + m + " " + Arrays.toString(segs));
                    final long rollNs = cluster.nodes[m].service().store().lastRollNs();
                    assertTrue(rollNs > 0 && rollNs < TimeUnit.SECONDS.toNanos(1), "roll took " + rollNs + " ns");
                }

                // byte-identical streams on every member
                for (int m = 0; m < 3; m++)
                {
                    final TestCluster.Collector all = new TestCluster.Collector(perMember[m].eventStream(0, 0));
                    all.awaitSeq(last, 20_000);
                    assertEquals(follower.events.size(), all.events.size());
                    for (int i = 0; i < all.events.size(); i++)
                    {
                        assertArrayEquals(follower.events.get(i), all.events.get(i), "member " + m + " event " + (i + 1));
                    }
                    all.stream.close();
                }

                // DAY_START: the header of the latest day first; EARLIEST: everything
                for (int m = 0; m < 3; m++)
                {
                    final ClusterEventStreamClient ds =
                        (ClusterEventStreamClient)perMember[m].eventStream(0, VenueClients.DAY_START);
                    final TestCluster.Collector c = new TestCluster.Collector(ds);
                    c.awaitSeq(last, 10_000);
                    assertEquals(d2, ds.resolvedStart());
                    assertEquals(d2 + 1, c.seqs.get(0));
                    assertEquals(SymbolStateChangedDecoder.TEMPLATE_ID,
                        Events.templateId(new UnsafeBuffer(c.events.get(0)), 0), "header first");
                    ds.close();
                }
                final ClusterEventStreamClient earliest = (ClusterEventStreamClient)clients.eventStream(0, VenueClients.EARLIEST);
                final TestCluster.Collector e = new TestCluster.Collector(earliest);
                e.awaitSeq(last, 10_000);
                assertEquals(0, earliest.resolvedStart());
                assertEquals(1L, e.seqs.get(0));
            }
        }
    }

    @Test
    void dayIndexSurvivesRestartAndALostOrTornFile() throws Exception
    {
        try (TestCluster cluster = new TestCluster("dayindex", 1, 31350))
        {
            final NodeConfig config = cluster.config(0);
            final ClusterVenueClients clients = cluster.clients("dayindex");
            ClusterNode node = cluster.start(config);
            cluster.awaitLeader();
            try (CommandClient cmd = clients.commandClient(0))
            {
                orders(cmd, 2, 0);
                TestCluster.sendDayRollover(cmd, DAY1, 10_000);
                orders(cmd, 2, 10);
                TestCluster.sendDayRollover(cmd, DAY2, 10_000);
                orders(cmd, 2, 20);
                awaitApplied(cluster, node, 8);
            }
            final EventIndex.Day[] days = node.eventIndex().days();
            assertEquals(2, days.length);
            assertEquals(DAY2, days[1].tradingDate());
            final File daysFile = new File(config.memberDir(), "events/days.dat");
            assertEquals(32, daysFile.length());
            final byte[] good = Files.readAllBytes(daysFile.toPath());

            final String[] cases = { "restart", "deleted", "torn", "stale" };
            for (final String what : cases)
            {
                cluster.stop(0);
                switch (what)
                {
                    case "deleted" -> Files.delete(daysFile.toPath());
                    case "torn" -> Files.write(daysFile.toPath(), Arrays.copyOf(good, 20));
                    case "stale" -> Files.write(daysFile.toPath(), Arrays.copyOf(good, 16)); // crash before D2 was written
                    default ->
                    {
                    }
                }
                node = cluster.start(config);
                cluster.awaitLeader();
                final EventIndex index = node.eventIndex();
                TestCluster.await("ready", 10_000, index::isReady);
                awaitApplied(cluster, node, 8);
                assertArrayEquals(days, index.days(), what);
                assertArrayEquals(good, Files.readAllBytes(daysFile.toPath()), what);
                for (final EventIndex.Day d : days)
                {
                    assertBoundary(index, d.dayRolledSeq(), what);
                }
            }
            final ClusterEventStreamClient ds = (ClusterEventStreamClient)clients.eventStream(0, VenueClients.DAY_START);
            final TestCluster.Collector c = new TestCluster.Collector(ds);
            c.awaitSeq(days[1].dayRolledSeq() + 1, 10_000);
            assertEquals(days[1].dayRolledSeq(), ds.resolvedStart());
        }
    }

    @Test
    void retentionKeepsTheLastDaysAndTooOldIsSurfaced() throws Exception
    {
        try (TestCluster cluster = new TestCluster("dayretention", 1, 31450))
        {
            final NodeConfig config = cluster.config(0);
            config.eventRetention = new EventRetention(0, 0, 1, TimeUnit.MILLISECONDS.toNanos(50));
            config.purgeRequireArchived = false; // no archiver here: retention as configured
            final ClusterVenueClients clients = cluster.clients("dayretention");
            final ClusterNode node = cluster.start(config);
            cluster.awaitLeader();
            try (CommandClient cmd = clients.commandClient(0))
            {
                orders(cmd, 2, 0);
                TestCluster.sendDayRollover(cmd, DAY1, 10_000);
                orders(cmd, 2, 10);
                TestCluster.sendDayRollover(cmd, DAY2, 10_000);
                orders(cmd, 2, 20);
                TestCluster.sendDayRollover(cmd, DAY3, 10_000);
                orders(cmd, 2, 30);
                awaitApplied(cluster, node, 11);
            }
            final EventStore store = node.service().store();
            final EventIndex index = node.eventIndex();
            // segments [1..D1] [D1+1..D2] [D2+1..D3] live: one closed day (D2+1..D3) stays besides the live one
            TestCluster.await("two segments purged", 10_000, () -> store.purgedCount() == 2);
            final EventIndex.Day[] days = index.days();
            assertEquals(2, days.length, Arrays.toString(days));
            final long d2 = days[0].dayRolledSeq();
            final long d3 = days[1].dayRolledSeq();
            assertEquals(DAY2, days[0].tradingDate());
            assertEquals(d2 + 1, index.firstSeq());
            assertEquals(2, index.segments().length);
            assertEquals(32, new File(config.memberDir(), "events/days.dat").length());
            assertEquals(d3, resolve(clients, VenueClients.DAY_START));
            assertEquals(d2, resolve(clients, VenueClients.EARLIEST));

            // a consumer positioned before the retained range: TOO_OLD from every member is surfaced, not skipped
            final ClusterEventStreamClient old = (ClusterEventStreamClient)clients.eventStream(0, 0);
            TestCluster.await("TOO_OLD surfaced", 10_000, () ->
            {
                old.poll((b, o, l) -> { throw new AssertionError("no event expected"); }, 10);
                return old.isTooOld();
            });
            assertEquals(d2 + 1, old.firstRetainedSeq());
            assertEquals(1, old.tooOldEvents());
            assertEquals(0, old.lastEventSeq(), "the client does not jump by itself");
            old.close();

            // the age rule purges every closed segment: DAY_START never resolves before the first retained seq
            final long last = index.lastSeq();
            cluster.stop(0);
            final NodeConfig byAge = cluster.config(0);
            byAge.eventRetention = new EventRetention(0, 300, 1, TimeUnit.MILLISECONDS.toNanos(50));
            byAge.purgeRequireArchived = false;
            final ClusterNode aged = cluster.start(byAge);
            cluster.awaitLeader();
            final EventStore agedStore = aged.service().store();
            TestCluster.await("closed segments purged", 10_000, () -> agedStore.purgedCount() == 2);
            assertEquals(last + 1, aged.eventIndex().firstSeq());
            assertEquals(0, aged.eventIndex().days().length);
            assertEquals(last, resolve(clients, VenueClients.DAY_START));
            assertEquals(last, resolve(clients, VenueClients.EARLIEST));

            // the next day rolls again and DAY_START follows it
            try (CommandClient cmd = clients.commandClient(0))
            {
                TestCluster.sendDayRollover(cmd, DAY4, 10_000);
                awaitApplied(cluster, aged, 12);
            }
            final long d4 = aged.eventIndex().latestDayStart();
            assertEquals(last + 1, d4);
            assertEquals(DAY4, aged.eventIndex().latestTradingDate());
            assertEquals(d4, resolve(clients, VenueClients.DAY_START));
        }
    }

    /** A segment starts at D+1 and the one before it ends at D. */
    private static void assertBoundary(final EventIndex index, final long d, final String what)
    {
        final EventIndex.Segment[] segs = index.segments();
        for (int i = 1; i < segs.length; i++)
        {
            if (segs[i].firstSeq() == d + 1)
            {
                assertEquals(d, segs[i - 1].lastSeq(), what);
                return;
            }
        }
        throw new AssertionError(what + ": no segment starts at " + (d + 1) + " " + Arrays.toString(segs));
    }

    private static long resolve(final ClusterVenueClients clients, final long start)
    {
        final ClusterEventStreamClient s = (ClusterEventStreamClient)clients.eventStream(0, start);
        try
        {
            TestCluster.await("start " + start + " resolved", 10_000, () ->
            {
                s.poll((b, o, l) -> { }, 10);
                return s.resolvedStart() >= 0;
            });
            return s.resolvedStart();
        }
        finally
        {
            s.close();
        }
    }

    private static void orders(final CommandClient cmd, final int n, final long firstId)
    {
        for (int i = 1; i <= n; i++)
        {
            TestCluster.send(cmd, firstId + i, 10_000);
        }
    }

    /**
     * Counts on the machine (its count is in its snapshot): after a restart the node may recover from the
     * day-roll snapshot and replay only what follows it.
     */
    private static void awaitApplied(final TestCluster cluster, final ClusterNode node, final long commands)
    {
        final TestMachine m = cluster.factory.created.get(cluster.factory.created.size() - 1);
        TestCluster.await(commands + " commands applied", 10_000, () -> m.commands() == commands &&
            node.eventIndex().lastSeq() == node.service().lastEventSeq());
    }

    private static ClusterVenueClients pinnedClients(final TestCluster cluster, final int member)
    {
        final ClientConfig c = cluster.clientConfig();
        c.eventPreferredMember = member;
        return cluster.clients("days-member-" + member, c);
    }

    private static List<Long> dayRolledSeqs(final TestCluster.Collector c)
    {
        final List<Long> result = new ArrayList<>();
        final UnsafeBuffer b = new UnsafeBuffer(0, 0);
        for (final byte[] e : c.events)
        {
            b.wrap(e);
            if (Events.templateId(b, 0) == DayRolledDecoder.TEMPLATE_ID)
            {
                result.add(Events.eventSeq(b, 0));
            }
        }
        return result;
    }
}
