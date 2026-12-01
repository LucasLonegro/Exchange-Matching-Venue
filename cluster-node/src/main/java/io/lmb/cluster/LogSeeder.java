package io.lmb.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import io.lmb.cluster.client.SharedSecret;
import io.lmb.common.Topology;
import org.agrona.CloseHelper;
import org.agrona.IoUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Start-up step of a member (Archive running, consensus module not yet): if its Raft log ends before the point
 * where the peers' logs now start (they purged it, {@link LogPurger}), Aeron's catch-up cannot work (it replays
 * or replicates the leader's log from this member's end) and the member would retry forever. Then the member
 * re-seeds itself the way a DR backup does: it moves {@code cluster/} to {@code cluster.replaced/}, purges its
 * old log and snapshot recordings, and runs an Aeron {@link ClusterBackup} into its own cluster dir and Archive
 * until it holds the cluster's latest snapshots plus the live log from them (state BACKING_UP). The consensus
 * module then starts from that like from a restored backup and catches up normally. An empty member whose peers
 * have purged is the same case (log end 0). Event recordings in the Archive are kept; the event stream of the
 * member resumes after the snapshot (older events TOO_OLD here, served by peers that have them).
 *
 * <p>Peers are probed through their Archive control endpoints (the log recording's start position); the probe
 * waits up to {@code logSeedProbeTimeoutNs} for at least one answer and does nothing if none answers (the whole
 * shard is starting: logs are then alike).
 */
final class LogSeeder
{
    private static final Logger LOG = LoggerFactory.getLogger(LogSeeder.class);

    private LogSeeder()
    {
    }

    /** Returns true if the member was re-seeded. */
    static boolean seedIfBehind(
        final NodeConfig config, final String aeronDir, final AeronArchive.Context localArchive, final File clusterDir,
        final BooleanSupplier closed)
    {
        if (!config.logSeedFromPeers || config.topology.membersPerShard() < 2)
        {
            return false;
        }
        final int logStreamId = ConsensusModule.Configuration.logStreamId();
        final List<Long> oldRecordings = new ArrayList<>();
        final long localEnd;
        try (AeronArchive archive = AeronArchive.connect(localArchive.clone()))
        {
            localEnd = localLogEnd(clusterDir, archive, oldRecordings);
        }
        final long peerStart = probePeers(config, aeronDir, logStreamId, closed);
        if (peerStart <= localEnd)
        {
            if (peerStart > 0)
            {
                LOG.info("log ends at {}, peers' logs start at {}: no re-seed needed", localEnd, peerStart);
            }
            return false;
        }
        LOG.warn("this member's log ends at {} but the peers' logs start at {} (purged while it was away); " +
            "re-seeding from the cluster's latest snapshot", localEnd, peerStart);
        final File replaced = new File(clusterDir.getParentFile(), clusterDir.getName() + ".replaced");
        IoUtil.delete(replaced, true);
        if (clusterDir.exists() && !clusterDir.renameTo(replaced))
        {
            throw new IllegalStateException("cannot move " + clusterDir + " to " + replaced);
        }
        try (AeronArchive archive = AeronArchive.connect(localArchive.clone()))
        {
            for (final long id : oldRecordings)
            {
                try
                {
                    archive.purgeRecording(id);
                }
                catch (final RuntimeException e)
                {
                    LOG.warn("cannot purge old recording {}: {}", id, e.toString());
                }
            }
        }
        while (!closed.getAsBoolean())
        {
            if (runBackup(config, aeronDir, localArchive, clusterDir, logStreamId, closed))
            {
                return true;
            }
            IoUtil.delete(clusterDir, true);
            LOG.warn("re-seed attempt failed; retrying");
        }
        return false;
    }

    /**
     * Check for a running member (see {@link ClusterNode}'s watchdog): true if its log ends before the point where
     * the peers' logs now start, so that the consensus module's catch-up can never succeed. False if no peer
     * answers. One probe of each peer's archive, waiting up to {@code logSeedProbeTimeoutNs}.
     */
    static boolean behindPeers(
        final NodeConfig config, final String aeronDir, final AeronArchive.Context localArchive, final File clusterDir,
        final BooleanSupplier closed)
    {
        final long localEnd;
        try (AeronArchive archive = AeronArchive.connect(localArchive.clone()))
        {
            localEnd = localLogEnd(clusterDir, archive, new ArrayList<>());
        }
        final long peerStart = probePeers(config, aeronDir, ConsensusModule.Configuration.logStreamId(), closed);
        if (peerStart > localEnd)
        {
            LOG.error("this running member's log ends at {} but the peers' logs start at {}: it cannot catch up " +
                "(a restart re-seeds it from the latest snapshot)", localEnd, peerStart);
            return true;
        }
        return false;
    }

    /** End of the local log: recorded end of the term recordings and the latest snapshot position; 0 if none. */
    private static long localLogEnd(final File clusterDir, final AeronArchive archive, final List<Long> recordings)
    {
        if (!new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).isFile())
        {
            return 0;
        }
        long end = 0;
        try (RecordingLog log = new RecordingLog(clusterDir, false))
        {
            for (final RecordingLog.Entry e : log.entries())
            {
                if (!e.isValid || e.recordingId == io.aeron.Aeron.NULL_VALUE)
                {
                    continue;
                }
                if (!recordings.contains(e.recordingId))
                {
                    recordings.add(e.recordingId);
                }
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT)
                {
                    end = Math.max(end, e.logPosition);
                }
                else if (e.type == RecordingLog.ENTRY_TYPE_TERM)
                {
                    final long[] stop = { AeronArchive.NULL_POSITION };
                    archive.listRecording(e.recordingId, (cs, c, id, st, sp, startPosition, stopPosition, it, sl, tl, ml,
                        si, sid, ch, och, src) -> stop[0] = stopPosition);
                    if (stop[0] == AeronArchive.NULL_POSITION)
                    {
                        stop[0] = archive.getRecordingPosition(e.recordingId); // still recording (running member)
                    }
                    end = Math.max(end, stop[0]);
                }
            }
        }
        return end;
    }

    /** Highest log start position among the peers that answer; 0 if none answered (or none purged). */
    private static long probePeers(
        final NodeConfig config, final String aeronDir, final int logStreamId, final BooleanSupplier closed)
    {
        final Topology t = config.topology;
        final int members = t.membersPerShard();
        final boolean[] answered = new boolean[members];
        answered[config.memberId] = true;
        int answers = 0;
        long start = 0;
        final long deadline = System.nanoTime() + config.logSeedProbeTimeoutNs;
        while (answers < members - 1 && !closed.getAsBoolean())
        {
            for (int m = 0; m < members; m++)
            {
                if (answered[m])
                {
                    continue;
                }
                final long s = peerLogStart(t.memberEndpoint(config.shardId, m, Topology.ARCHIVE_CONTROL_OFFSET),
                    config.host(), aeronDir, logStreamId);
                if (s >= 0)
                {
                    answered[m] = true;
                    answers++;
                    start = Math.max(start, s);
                }
            }
            if (answers > 0 || System.nanoTime() - deadline > 0)
            {
                break;
            }
            sleep(200);
        }
        if (answers == 0)
        {
            LOG.info("no peer archive answered within {} ms; starting without the purge check",
                TimeUnit.NANOSECONDS.toMillis(config.logSeedProbeTimeoutNs));
        }
        return start;
    }

    /** Start position of the peer's newest log recording; 0 if it has none; -1 if it does not answer. */
    private static long peerLogStart(final String endpoint, final String host, final String aeronDir, final int logStreamId)
    {
        final AeronArchive.Context ctx = new AeronArchive.Context()
            .aeronDirectoryName(aeronDir)
            .controlRequestChannel("aeron:udp?endpoint=" + endpoint + "|term-length=64k")
            .controlResponseChannel("aeron:udp?endpoint=" + host + ":0|term-length=64k")
            .messageTimeoutNs(TimeUnit.SECONDS.toNanos(1));
        try (AeronArchive archive = AeronArchive.connect(ctx))
        {
            final long[] newest = { -1, 0 };
            archive.listRecordingsForUri(0, Integer.MAX_VALUE, "", logStreamId,
                (cs, c, id, st, sp, startPosition, stopPosition, it, sl, tl, ml, si, sid, ch, och, src) ->
                {
                    if (id > newest[0])
                    {
                        newest[0] = id;
                        newest[1] = startPosition;
                    }
                });
            return newest[1];
        }
        catch (final RuntimeException e)
        {
            LOG.debug("peer archive {} did not answer: {}", endpoint, e.toString());
            return -1;
        }
    }

    private static boolean runBackup(
        final NodeConfig config, final String aeronDir, final AeronArchive.Context localArchive, final File clusterDir,
        final int logStreamId, final BooleanSupplier closed)
    {
        final Topology t = config.topology;
        final StringBuilder consensus = new StringBuilder();
        for (int m = 0; m < t.membersPerShard(); m++)
        {
            if (m != config.memberId)
            {
                consensus.append(consensus.isEmpty() ? "" : ",").append(t.memberEndpoint(config.shardId, m, Topology.CONSENSUS_OFFSET));
            }
        }
        final ClusterBackup.Context ctx = new ClusterBackup.Context()
            .aeronDirectoryName(aeronDir)
            .clusterId(config.clusterId())
            .clusterDir(clusterDir)
            .logStreamId(logStreamId)
            .clusterConsensusEndpoints(consensus.toString())
            // member ports the consensus module does not use; it is not running yet anyway
            .consensusChannel("aeron:udp?endpoint=" + config.endpoint(Topology.ARCHIVE_RESPONSE_OFFSET))
            .catchupEndpoint(config.endpoint(Topology.BACKUP_OFFSET))
            .clusterArchiveContext(new AeronArchive.Context()
                .controlRequestChannel("aeron:udp?term-length=64k")
                .controlResponseChannel("aeron:udp?endpoint=" + config.host() + ":0"))
            .archiveContext(localArchive.clone())
            .credentialsSupplier(SharedSecret.credentials(config.clusterSecret))
            .sourceType(ClusterBackup.SourceType.ANY)
            .initialReplayStart(ClusterBackup.Configuration.ReplayStart.LATEST_SNAPSHOT)
            .clusterBackupCoolDownIntervalNs(TimeUnit.SECONDS.toNanos(1))
            .clusterBackupProgressTimeoutNs(TimeUnit.SECONDS.toNanos(10))
            .idleStrategySupplier(Idle.supplier(config.idleStrategy))
            .errorHandler(e -> LOG.warn("re-seed: {}", e.toString()));
        ClusterBackup backup = null;
        try
        {
            backup = ClusterBackup.launch(ctx);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
            ClusterBackup.State last = null;
            while (!closed.getAsBoolean() && System.nanoTime() - deadline < 0)
            {
                final ClusterBackup.State state = ctx.stateCounter() == null || ctx.stateCounter().isClosed() ?
                    null : ClusterBackup.State.get(ctx.stateCounter());
                if (state != last)
                {
                    LOG.info("re-seed: {}", state);
                    last = state;
                }
                if (state == ClusterBackup.State.BACKING_UP)
                {
                    LOG.info("re-seed done: latest snapshots retrieved, live log recorded from them");
                    return true;
                }
                sleep(50);
            }
            return false;
        }
        catch (final RuntimeException e)
        {
            LOG.warn("re-seed failed: {}", e.toString());
            return false;
        }
        finally
        {
            CloseHelper.quietClose(backup);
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
            throw new IllegalStateException("interrupted", e);
        }
    }
}
