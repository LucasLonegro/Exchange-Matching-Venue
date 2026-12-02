package io.lmb.archiver;

import io.aeron.cluster.service.Cluster;
import io.lmb.api.CommandClient;
import io.lmb.api.EventStreamClient;
import io.lmb.api.ShardStateMachineFactory;
import io.lmb.cluster.ClusterNode;
import io.lmb.cluster.EventRetention;
import io.lmb.cluster.NodeConfig;
import io.lmb.cluster.client.ClientConfig;
import io.lmb.cluster.client.ClusterVenueClients;
import io.lmb.common.Events;
import io.lmb.common.Topology;
import io.lmb.replayer.CommandText;
import io.lmb.sbe.CommandAppliedDecoder;
import org.agrona.IoUtil;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * In-process shard running the real matcher, event retention of one day and the purge gate on (a copy of the
 * replayer's TestShard: cluster-node publishes no test-jar). Everything under target/archiver-tests.
 */
final class ArchiverShard implements AutoCloseable
{
    static final File ROOT = new File("target/archiver-tests");

    final String name;
    final int members;
    final Topology topology;
    final ClusterNode[] nodes;
    private final CommandText text = new CommandText();
    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[1024]);
    private ClusterVenueClients clients;
    private CommandClient commands;
    long commandsSent;
    /** Applied to every member's configuration (tests change retention etc.). */
    java.util.function.Consumer<NodeConfig> tweak = c -> { };

    ArchiverShard(final String name, final int members, final int basePort)
    {
        this.name = name;
        this.members = members;
        this.nodes = new ClusterNode[members];
        final Properties p = new Properties();
        p.setProperty("lmb.shards", "1");
        p.setProperty("lmb.members", Integer.toString(members));
        for (int m = 0; m < members; m++)
        {
            p.setProperty("lmb.shard.0.member." + m + ".basePort", Integer.toString(basePort + 10 * m));
        }
        topology = Topology.of(p);
        IoUtil.delete(dir(), true);
    }

    File dir()
    {
        return new File(ROOT, name);
    }

    NodeConfig config(final int member)
    {
        final NodeConfig c = NodeConfig.from(topology, 0, member);
        c.dataDir = new File(dir(), "data");
        c.aeronDir = new File(dir(), "aeron-node-" + member).getAbsolutePath();
        c.driverTermLength = 64 * 1024;
        c.logTermLength = 256 * 1024;
        c.eventsTermLength = 256 * 1024;
        c.snapshotTermLength = 1024 * 1024;
        c.archiveSegmentLength = 1024 * 1024;
        c.eventRetention = new EventRetention(0, 0, 1, TimeUnit.MILLISECONDS.toNanos(300));
        c.purgeRequireArchived = true;
        c.leaderHeartbeatIntervalNs = TimeUnit.MILLISECONDS.toNanos(100);
        c.leaderHeartbeatTimeoutNs = TimeUnit.MILLISECONDS.toNanos(1500);
        c.electionTimeoutNs = TimeUnit.MILLISECONDS.toNanos(500);
        c.startupCanvassTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        c.sessionTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        c.eventIndexInterval = 8;
        c.eventHeartbeatIntervalNs = TimeUnit.MILLISECONDS.toNanos(100);
        c.eventSessionTimeoutNs = TimeUnit.SECONDS.toNanos(5);
        c.metricsEnabled = false;
        tweak.accept(c);
        return c;
    }

    File memberDir(final int member)
    {
        return config(member).memberDir();
    }

    void start(final int member)
    {
        nodes[member] = ClusterNode.launch(config(member), ShardStateMachineFactory.load());
    }

    void stop(final int member)
    {
        nodes[member].close();
        nodes[member] = null;
    }

    int awaitLeader()
    {
        final int[] leader = { -1 };
        await("a leader", 20_000, () ->
        {
            for (int m = 0; m < members; m++)
            {
                if (nodes[m] != null && nodes[m].role() == Cluster.Role.LEADER)
                {
                    leader[0] = m;
                    return true;
                }
            }
            return false;
        });
        return leader[0];
    }

    ClusterVenueClients clients()
    {
        if (clients == null)
        {
            final ClientConfig c = new ClientConfig();
            c.embeddedDirBase = dir().getAbsolutePath();
            c.termLength = 64 * 1024;
            c.messageTimeoutNs = TimeUnit.SECONDS.toNanos(3);
            c.eventConnectTimeoutNs = TimeUnit.SECONDS.toNanos(1);
            c.eventHeartbeatTimeoutNs = TimeUnit.SECONDS.toNanos(1);
            c.eventStallTimeoutNs = TimeUnit.SECONDS.toNanos(3);
            c.eventMemberCooldownNs = TimeUnit.MILLISECONDS.toNanos(500);
            clients = new ClusterVenueClients(topology, name + "-client", c);
        }
        return clients;
    }

    /** Sends one command written as {@link CommandText}. */
    void send(final String command)
    {
        if (commands == null)
        {
            commands = clients().commandClient(0);
        }
        final int length = text.encode(command, buffer);
        await("offer of " + command, 10_000, () ->
        {
            commands.poll();
            return commands.offer(buffer, 0, length);
        });
        commandsSent++;
    }

    /** {@code count} crossing orders from clOrdId {@code from}. */
    void orders(final long from, final int count)
    {
        for (int i = 0; i < count; i++)
        {
            final boolean buy = i % 2 == 0;
            send("NewOrder sessionId=1 clOrdId=" + (from + i) + " firmId=" + (buy ? 1 : 2) + " accountId=1 symbolId=1 " +
                "side=" + (buy ? "BUY" : "SELL") + " ordType=LIMIT timeInForce=DAY price=10000 quantity=10");
        }
    }

    /** Waits until the event stream holds a CommandApplied per command sent; returns the last eventSeq. */
    long awaitApplied()
    {
        final long[] seen = { 0, 0 };
        try (EventStreamClient stream = clients().eventStream(0, 0))
        {
            await(commandsSent + " entries in the event stream", 20_000, () ->
            {
                stream.poll((b, o, l) ->
                {
                    seen[1] = Events.eventSeq(b, o);
                    if (Events.templateId(b, o) == CommandAppliedDecoder.TEMPLATE_ID)
                    {
                        seen[0]++;
                    }
                }, 256);
                if (commands != null)
                {
                    commands.poll();
                }
                return seen[0] >= commandsSent;
            });
        }
        return seen[1];
    }

    static void await(final String what, final long timeoutMs, final BooleanSupplier condition)
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean())
        {
            if (System.nanoTime() > deadline)
            {
                throw new AssertionError("timed out waiting for " + what);
            }
            try
            {
                Thread.sleep(20);
            }
            catch (final InterruptedException e)
            {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    @Override
    public void close()
    {
        if (clients != null)
        {
            clients.close();
            clients = null;
        }
        for (int m = 0; m < members; m++)
        {
            if (nodes[m] != null)
            {
                stop(m);
            }
        }
    }
}
