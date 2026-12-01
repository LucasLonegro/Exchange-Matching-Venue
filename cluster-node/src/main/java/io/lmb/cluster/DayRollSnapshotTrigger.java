package io.lmb.cluster;

import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.service.Cluster;
import org.agrona.concurrent.Agent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.TimeUnit;

/**
 * {@code lmb.cluster.snapshotOnDayRoll}: the leader requests a cluster snapshot (ClusterControl SNAPSHOT toggle)
 * once the service has applied a day roll ({@link ShardClusteredService#dayRollPosition()}) that no snapshot in
 * the recording log covers yet (a valid service SNAPSHOT entry at or after the roll's log position).
 *
 * <p>Coverage, not "a roll happened", drives it, so: a restarted member recovers from the latest snapshot and
 * only replays rolls after it (an already covered roll is never replayed); a leader elected between the roll and
 * the snapshot sees the roll uncovered and requests it; a periodic or manual snapshot after the roll covers it
 * too. A request that is not recorded within {@code timeoutNs} (leader lost it, snapshot failed) is counted as a
 * failure, logged, and retried while this member leads and the roll is still the latest. If the next roll
 * arrives first, the service counts the missed day ({@link ShardClusteredService#daySnapshotsMissed()}).
 */
final class DayRollSnapshotTrigger implements Agent
{
    private static final Logger LOG = LoggerFactory.getLogger(DayRollSnapshotTrigger.class);
    private static final long CHECK_INTERVAL_NS = TimeUnit.MILLISECONDS.toNanos(100);

    private final ClusterNode node;
    private final File clusterDir;
    private final long timeoutNs;
    private long coveredRoll = -1;
    private long requestedRoll = -1;
    private long requestDeadlineNs;
    private long nextCheckNs;
    private volatile long requests;
    private volatile long failures;

    DayRollSnapshotTrigger(final ClusterNode node, final File clusterDir, final long timeoutNs)
    {
        this.node = node;
        this.clusterDir = clusterDir;
        this.timeoutNs = timeoutNs;
    }

    @Override
    public int doWork()
    {
        final long now = System.nanoTime();
        if (now - nextCheckNs < 0)
        {
            return 0;
        }
        nextCheckNs = now + CHECK_INTERVAL_NS;
        final ShardClusteredService service = node.service();
        final long roll = service.dayRollPosition();
        if (roll < 0 || roll <= coveredRoll)
        {
            return 0;
        }
        if (service.snapshotPosition() >= roll && latestRecordedSnapshot() >= roll)
        {
            coveredRoll = roll;
            requestedRoll = -1;
            return 1;
        }
        if (node.role() != Cluster.Role.LEADER || node.moduleState() != ConsensusModule.State.ACTIVE.code())
        {
            return 0;
        }
        if (requestedRoll == roll)
        {
            if (now - requestDeadlineNs < 0)
            {
                return 0;
            }
            failures++;
            LOG.warn("day-roll snapshot for {} (rolled at log position {}) not recorded after {} ms; requesting again",
                service.dayRollDate(), roll, TimeUnit.NANOSECONDS.toMillis(timeoutNs));
        }
        if (node.triggerSnapshot())
        {
            requests++;
            requestedRoll = roll;
            requestDeadlineNs = now + timeoutNs;
            LOG.info("day rolled to {} at log position {}: snapshot requested", service.dayRollDate(), roll);
            return 1;
        }
        return 0;
    }

    /** Highest valid service snapshot position in the recording log, -1 if none or unreadable. */
    private long latestRecordedSnapshot()
    {
        long p = -1;
        try (RecordingLog log = new RecordingLog(clusterDir, false))
        {
            for (final RecordingLog.Entry e : log.entries())
            {
                if (e.isValid && e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.serviceId == 0)
                {
                    p = Math.max(p, e.logPosition);
                }
            }
        }
        catch (final RuntimeException e)
        {
            LOG.debug("recording log not readable: {}", e.toString());
        }
        return p;
    }

    long requests()
    {
        return requests;
    }

    long failures()
    {
        return failures;
    }

    @Override
    public String roleName()
    {
        return "lmb-day-roll-snapshot";
    }
}
