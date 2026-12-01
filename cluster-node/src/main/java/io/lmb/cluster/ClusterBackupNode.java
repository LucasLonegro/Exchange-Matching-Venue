package io.lmb.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterBackup;
import io.aeron.cluster.ClusterBackupMediaDriver;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.lmb.cluster.client.SharedSecret;
import io.lmb.common.Topology;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.IoUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Aeron {@link ClusterBackup} for one shard, with its own embedded driver and Archive. It periodically
 * queries the cluster, copies the latest snapshots and records the live log into its local Archive,
 * producing a cluster directory + archive from which a replacement cluster can be started in another
 * region. It is asynchronous (RPO of seconds on region loss) and does not run the state machine or
 * materialise the event stream.
 *
 * <p>If the backup was down while the members purged their logs ({@code lmb.cluster.log.retainDays}), its live
 * log replay starts before the source's log start and the Archive answers INVALID_POSITION on every retry. The
 * node then restarts the backup on fresh directories (the old ones are kept once as {@code cluster.replaced}
 * and {@code archive.replaced}): it retrieves the latest snapshots and records the log from there.
 */
public final class ClusterBackupNode implements AutoCloseable
{
    private static final Logger LOG = LoggerFactory.getLogger(ClusterBackupNode.class);

    private final Supplier<ClusterBackupMediaDriver> launcher;
    private final File dir;
    private final int shardId;
    private final Thread supervisor;
    private volatile ClusterBackupMediaDriver backup;
    private volatile boolean behindSource;
    private volatile boolean closed;
    private volatile long resets;

    private ClusterBackupNode(final File dir, final int shardId, final Function<ClusterBackupNode, Supplier<ClusterBackupMediaDriver>> launcher)
    {
        this.dir = dir;
        this.shardId = shardId;
        this.launcher = launcher.apply(this);
        this.backup = this.launcher.get();
        this.supervisor = new Thread(this::supervise, "lmb-backup-supervisor-" + shardId);
        this.supervisor.setDaemon(true);
        this.supervisor.start();
    }

    /** Restarts the backup on fresh directories once it reported that it is behind the source's log start. */
    private void supervise()
    {
        while (!closed)
        {
            try
            {
                Thread.sleep(200);
            }
            catch (final InterruptedException e)
            {
                return;
            }
            if (!behindSource)
            {
                continue;
            }
            synchronized (this)
            {
                if (closed)
                {
                    return;
                }
                LOG.warn("backup shard {}: its log ends before the cluster's (purged) log starts; restarting it " +
                    "from the latest snapshot on fresh directories", shardId);
                CloseHelper.quietClose(backup);
                for (final String name : new String[] { "cluster", "archive" })
                {
                    final File from = new File(dir, name);
                    final File to = new File(dir, name + ".replaced");
                    IoUtil.delete(to, true);
                    if (from.exists() && !from.renameTo(to))
                    {
                        IoUtil.delete(from, true);
                    }
                }
                behindSource = false;
                resets++;
                backup = launcher.get();
            }
        }
    }

    /** Backup ports: base = {@code lmb.backup.basePort} (default 20000 + 1000*shard + 900). */
    public static int basePort(final Topology t, final int shardId)
    {
        return t.getInt("lmb.backup." + shardId + ".basePort", 20000 + 1000 * shardId + 900);
    }

    public static ClusterBackupNode launch(final NodeConfig config, final String host, final int basePort)
    {
        return launch(config, host, basePort, ctx -> {});
    }

    /**
     * Launches with {@code customizer} applied to the ClusterBackup context last (tests shorten timings).
     * Keys: {@code lmb.backup.coolDownMs} (default 5000; Aeron's 30 s would idle that long after every
     * reset, e.g. each time the leader answers a FOLLOWER-sourced query), {@code lmb.backup.queryIntervalSec}
     * (default 3600; how often new snapshots are fetched, the live log is followed continuously),
     * {@code lmb.backup.progressTimeoutMs} (default 10000).
     */
    public static ClusterBackupNode launch(
        final NodeConfig config, final String host, final int basePort,
        final java.util.function.Consumer<ClusterBackup.Context> customizer)
    {
        final Topology t = config.topology;
        final int shard = config.shardId;
        final File dir = new File(new File(config.dataDir, "cluster-backup"), "shard-" + shard);
        final ErrorHandler errorHandler = ClusterNode.aeronErrorHandler(LOG, "backup shard " + shard);
        // never the member's own driver directory: the embedded driver deletes its directory on start
        final String aeronDir = t.get("lmb.backup.aeron.dir",
            new File(new File(config.resolvedAeronDir()).getAbsoluteFile().getParentFile(), "lmb-backup-" + shard).getPath());

        final StringBuilder consensus = new StringBuilder();
        for (int m = 0; m < t.membersPerShard(); m++)
        {
            consensus.append(m == 0 ? "" : ",").append(t.memberEndpoint(shard, m, Topology.CONSENSUS_OFFSET));
        }
        final String localControl = "aeron:ipc?term-length=64k";
        final MediaDriver.Context driverCtx = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .threadingMode(ThreadingMode.SHARED)
            .termBufferSparseFile(true)
            .publicationTermBufferLength(config.driverTermLength)
            .ipcTermBufferLength(config.driverTermLength)
            .sharedIdleStrategy(Idle.of(config.idleStrategy))
            .errorHandler(errorHandler);
        final Archive.Context archiveCtx = new Archive.Context()
            .aeronDirectoryName(aeronDir)
            .archiveDir(new File(dir, "archive"))
            .controlChannel("aeron:udp?endpoint=" + host + ":" + (basePort + Topology.ARCHIVE_CONTROL_OFFSET))
            .localControlChannel(localControl)
            .replicationChannel("aeron:udp?endpoint=" + host + ":0")
            .recordingEventsEnabled(false)
            .threadingMode(ArchiveThreadingMode.SHARED)
            .idleStrategySupplier(Idle.supplier(config.idleStrategy))
            .segmentFileLength(Math.max(config.archiveSegmentLength, config.logTermLength))
            .fileSyncLevel(config.archiveFileSyncLevel)
            .catalogFileSyncLevel(config.archiveFileSyncLevel)
            .errorHandler(errorHandler);
        final ClusterBackup.Context backupCtx = new ClusterBackup.Context()
            .aeronDirectoryName(aeronDir)
            .clusterDir(new File(dir, "cluster"))
            .clusterConsensusEndpoints(consensus.toString())
            .consensusChannel("aeron:udp?endpoint=" + host + ":" + (basePort + Topology.CONSENSUS_OFFSET))
            .catchupEndpoint(host + ":" + (basePort + Topology.BACKUP_OFFSET))
            .clusterArchiveContext(new AeronArchive.Context()
                .controlRequestChannel("aeron:udp?term-length=64k")
                .controlResponseChannel("aeron:udp?endpoint=" + host + ":0"))
            .archiveContext(new AeronArchive.Context()
                .controlRequestChannel(localControl)
                .controlRequestStreamId(archiveCtx.localControlStreamId())
                .controlResponseChannel(localControl))
            .credentialsSupplier(SharedSecret.credentials(config.clusterSecret))
            .sourceType(ClusterBackup.SourceType.valueOf(t.get("lmb.backup.sourceType", "FOLLOWER").trim().toUpperCase()))
            .clusterBackupCoolDownIntervalNs(TimeUnit.MILLISECONDS.toNanos(t.getLong("lmb.backup.coolDownMs", 5000)))
            .clusterBackupIntervalNs(TimeUnit.SECONDS.toNanos(t.getLong("lmb.backup.queryIntervalSec", 3600)))
            .clusterBackupProgressTimeoutNs(TimeUnit.MILLISECONDS.toNanos(t.getLong("lmb.backup.progressTimeoutMs", 10000)))
            .errorHandler(errorHandler);
        customizer.accept(backupCtx);
        // contexts are concluded by launch: every (re)launch works on fresh clones
        return new ClusterBackupNode(dir, shard, node -> () ->
        {
            final ClusterBackupMediaDriver b = ClusterBackupMediaDriver.launch(
                driverCtx.clone(), archiveCtx.clone(), backupCtx.clone().eventsListener(new LoggingListener(shard, node)));
            LOG.info("cluster backup for shard {} started: consensus={} dir={}", shard, consensus, dir);
            return b;
        });
    }

    /** Times the backup was restarted on fresh directories because it was behind the source's log start. */
    public long resets()
    {
        return resets;
    }

    /** Logs the backup's progress; failures at WARN (the agent resets and retries after them). */
    private record LoggingListener(int shard, ClusterBackupNode node) implements io.aeron.cluster.ClusterBackupEventsListener
    {
        @Override
        public void onBackupQuery()
        {
            LOG.debug("backup shard {}: query", shard);
        }

        @Override
        public void onPossibleFailure(final Exception ex)
        {
            LOG.warn("backup shard {}: possible failure, resetting: {}", shard, ex.toString());
            if (String.valueOf(ex.getMessage()).contains("errorCode=INVALID_POSITION"))
            {
                node.behindSource = true;
            }
        }

        @Override
        public void onBackupResponse(
            final io.aeron.cluster.ClusterMember[] members, final io.aeron.cluster.ClusterMember logSource,
            final java.util.List<io.aeron.cluster.RecordingLog.Snapshot> snapshotsToRetrieve)
        {
            LOG.info("backup shard {}: response, log source member {} archive {}, {} snapshot(s) to retrieve",
                shard, logSource.id(), logSource.archiveEndpoint(), snapshotsToRetrieve.size());
        }

        @Override
        public void onUpdatedRecordingLog(
            final io.aeron.cluster.RecordingLog recordingLog,
            final java.util.List<io.aeron.cluster.RecordingLog.Snapshot> snapshotsRetrieved)
        {
            LOG.info("backup shard {}: recording log updated, {} snapshot(s) retrieved", shard, snapshotsRetrieved.size());
        }

        @Override
        public void onLiveLogProgress(final long recordingId, final long recordingPosCounterId, final long logPosition)
        {
            LOG.debug("backup shard {}: live log recording {} at {}", shard, recordingId, logPosition);
        }
    }

    public int shardId()
    {
        return shardId;
    }

    /** Current ClusterBackup state (BACKUP_QUERY, SNAPSHOT_RETRIEVE, ..., BACKING_UP), or null when closed. */
    public ClusterBackup.State state()
    {
        final var counter = backup.clusterBackup().context().stateCounter();
        return counter == null || counter.isClosed() ? null : ClusterBackup.State.get(counter);
    }

    /** Log position the backup has recorded from the live log, or -1. */
    public long liveLogPosition()
    {
        final var counter = backup.clusterBackup().context().liveLogPositionCounter();
        return counter == null || counter.isClosed() ? -1 : counter.get();
    }

    /** Snapshots retrieved from the cluster so far. */
    public long snapshotsRetrieved()
    {
        final var counter = backup.clusterBackup().context().snapshotRetrieveCounter();
        return counter == null || counter.isClosed() ? -1 : counter.get();
    }

    @Override
    public void close()
    {
        synchronized (this)
        {
            closed = true;
            CloseHelper.quietClose(backup);
        }
        supervisor.interrupt();
    }
}
