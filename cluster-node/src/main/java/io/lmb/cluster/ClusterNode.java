package io.lmb.cluster;

import io.aeron.Aeron;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.NanosecondClusterClock;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.lmb.api.ShardStateMachine;
import io.lmb.api.ShardStateMachineFactory;
import io.lmb.common.Topology;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.CompositeAgent;
import io.aeron.exceptions.AeronEvent;
import io.aeron.exceptions.AeronException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

/**
 * One member of a shard's Aeron Cluster, fully assembled in this JVM: media driver (embedded unless
 * configured otherwise), Archive, ConsensusModule, ClusteredServiceContainer hosting a
 * {@link ShardClusteredService}, the event stream server, the periodic and day-roll snapshot triggers and the
 * Raft log purger. Before the consensus module starts, {@link LogSeeder} re-seeds a member whose log ends
 * before the peers' (purged) logs begin.
 */
public final class ClusterNode implements AutoCloseable
{
    private static final Logger LOG = LoggerFactory.getLogger(ClusterNode.class);

    private final NodeConfig config;
    private final EventIndex index = new EventIndex();
    private MediaDriver driver;
    private Archive archive;
    private ConsensusModule consensusModule;
    private ClusteredServiceContainer container;
    private Aeron aeron;
    private EventStore store;
    private ShardClusteredService service;
    private EventStreamServer server;
    private AgentRunner serverRunner;
    private ConsensusModule.Context cmCtx;
    private DayRollSnapshotTrigger dayRollTrigger;
    private LogPurger purger;
    private volatile boolean reseeded;
    private Thread behindWatchdog;
    private volatile boolean logBehindPeers;
    private volatile boolean closed;

    private ClusterNode(final NodeConfig config)
    {
        this.config = config;
    }

    public static ClusterNode launch(final NodeConfig config, final ShardStateMachineFactory factory)
    {
        final ClusterNode node = new ClusterNode(config);
        try
        {
            node.start(factory.create(config.shardId));
            return node;
        }
        catch (final RuntimeException e)
        {
            node.close();
            throw e;
        }
    }

    private void start(final ShardStateMachine machine)
    {
        if (machine.shardId() != config.shardId)
        {
            throw new IllegalArgumentException("machine reports shard " + machine.shardId() + ", node is " + config.shardId);
        }
        final File memberDir = config.memberDir();
        final File archiveDir = new File(memberDir, "archive");
        final File clusterDir = new File(memberDir, "cluster");
        final File eventsDir = new File(memberDir, "events");
        if (!memberDir.isDirectory() && !memberDir.mkdirs())
        {
            throw new IllegalStateException("cannot create " + memberDir);
        }
        final String host = config.host();
        final String name = "shard-" + config.shardId + "-member-" + config.memberId;
        final ErrorHandler errorHandler = aeronErrorHandler(LOG, name);

        final String aeronDir;
        if (config.embeddedDriver)
        {
            aeronDir = config.resolvedAeronDir();
            final MediaDriver.Context driverCtx = new MediaDriver.Context()
                .aeronDirectoryName(aeronDir)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .threadingMode(ThreadingMode.valueOf(config.driverThreading.trim().toUpperCase()))
                .termBufferSparseFile(true)
                .publicationTermBufferLength(config.driverTermLength)
                .ipcTermBufferLength(config.driverTermLength)
                .sharedIdleStrategy(Idle.of(config.idleStrategy))
                .sharedNetworkIdleStrategy(Idle.of(config.idleStrategy))
                .conductorIdleStrategy(Idle.of(config.idleStrategy))
                .senderIdleStrategy(Idle.of(config.idleStrategy))
                .receiverIdleStrategy(Idle.of(config.idleStrategy))
                .errorHandler(errorHandler);
            driver = MediaDriver.launch(driverCtx);
        }
        else
        {
            aeronDir = config.aeronDir;
            if (aeronDir == null)
            {
                throw new IllegalStateException("lmb.driver.embedded=false requires lmb.aeron.dir");
            }
        }

        final String localControl = "aeron:ipc?term-length=64k";
        final Archive.Context archiveCtx = new Archive.Context()
            .aeronDirectoryName(aeronDir)
            .archiveDir(archiveDir)
            .controlChannel("aeron:udp?endpoint=" + config.endpoint(Topology.ARCHIVE_CONTROL_OFFSET) + "|term-length=64k")
            .localControlChannel(localControl)
            .replicationChannel("aeron:udp?endpoint=" + host + ":0")
            .archiveClientContext(new AeronArchive.Context()
                .controlResponseChannel("aeron:udp?endpoint=" + host + ":0"))
            .recordingEventsEnabled(false)
            .threadingMode(ArchiveThreadingMode.valueOf(config.archiveThreading.trim().toUpperCase()))
            .idleStrategySupplier(Idle.supplier(config.idleStrategy))
            .segmentFileLength(Math.max(config.archiveSegmentLength,
                Math.max(config.logTermLength, Math.max(config.eventsTermLength, config.snapshotTermLength))))
            .fileSyncLevel(config.archiveFileSyncLevel)
            .catalogFileSyncLevel(config.archiveFileSyncLevel)
            .deleteArchiveOnStart(false)
            .errorHandler(errorHandler);
        archive = Archive.launch(archiveCtx);

        final AeronArchive.Context localArchive = new AeronArchive.Context()
            .aeronDirectoryName(aeronDir)
            .controlRequestChannel(localControl)
            .controlRequestStreamId(archiveCtx.localControlStreamId())
            .controlResponseChannel(localControl);

        reseeded = LogSeeder.seedIfBehind(config, aeronDir, localArchive, clusterDir, () -> closed);

        final String snapshotChannel = "aeron:ipc?alias=snapshot|term-length=" + config.snapshotTermLength;
        cmCtx = new ConsensusModule.Context()
            .aeronDirectoryName(aeronDir)
            .clusterId(config.clusterId())
            .clusterMemberId(config.memberId)
            .clusterMembers(config.topology.clusterMembers(config.shardId))
            .clusterDir(clusterDir)
            .clusterClock(new NanosecondClusterClock())
            .ingressChannel("aeron:udp?term-length=" + config.driverTermLength)
            .logChannel("aeron:udp?term-length=" + config.logTermLength)
            .consensusChannel("aeron:udp?term-length=64k")
            .replicationChannel("aeron:udp?endpoint=" + host + ":0")
            .snapshotChannel(snapshotChannel)
            .archiveContext(localArchive.clone())
            .leaderHeartbeatIntervalNs(config.leaderHeartbeatIntervalNs)
            .leaderHeartbeatTimeoutNs(config.leaderHeartbeatTimeoutNs)
            .electionTimeoutNs(config.electionTimeoutNs)
            .startupCanvassTimeoutNs(config.startupCanvassTimeoutNs)
            .sessionTimeoutNs(config.sessionTimeoutNs)
            .maxConcurrentSessions(config.maxClusterSessions)
            .fileSyncLevel(config.clusterFileSyncLevel)
            .idleStrategySupplier(Idle.supplier(config.idleStrategy))
            .deleteDirOnStart(false)
            .errorHandler(errorHandler);
        if (config.clusterSecret != null && !config.clusterSecret.isEmpty())
        {
            final String secret = config.clusterSecret;
            cmCtx.authenticatorSupplier(() -> new SharedSecretAuthenticator(secret));
        }
        consensusModule = ConsensusModule.launch(cmCtx);

        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir).clientName("lmb-node-" + name)
            .errorHandler(errorHandler));
        store = new EventStore(aeron, localArchive.clone().aeron(aeron).ownsAeronClient(false), eventsDir.toPath(),
            config.eventsTermLength, config.eventIndexInterval, index, Idle.of(config.idleStrategy), config.eventRetention);
        if (config.purgeRequireArchived)
        {
            store.requireArchived(memberDir.toPath());
        }
        service = new ShardClusteredService(machine, store, index, config.memberId);
        service.daySnapshotFile(new File(memberDir, DaySnapshots.FILE_NAME));

        container = ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context()
            .aeronDirectoryName(aeronDir)
            .clusterId(config.clusterId())
            .clusterDir(clusterDir)
            .archiveContext(localArchive.clone())
            .snapshotChannel(snapshotChannel)
            .clusteredService(service)
            .idleStrategySupplier(Idle.supplier(config.idleStrategy))
            .errorHandler(errorHandler));

        server = new EventStreamServer(aeron, localArchive.clone().aeron(aeron).ownsAeronClient(false), index, config);
        final java.util.List<Agent> agents = new java.util.ArrayList<>();
        agents.add(server);
        if (config.snapshotIntervalNs > 0)
        {
            agents.add(new SnapshotTrigger(config.snapshotIntervalNs));
        }
        if (config.snapshotOnDayRoll)
        {
            dayRollTrigger = new DayRollSnapshotTrigger(this, clusterDir, config.daySnapshotTimeoutNs);
            agents.add(dayRollTrigger);
        }
        purger = new LogPurger(config.logRetainDays, memberDir, localArchive.clone().aeron(aeron).ownsAeronClient(false),
            service, config.logPurgeIntervalNs, config.purgeRequireArchived);
        agents.add(purger);
        final Agent agent = new CompositeAgent(agents);
        serverRunner = new AgentRunner(Idle.of(config.idleStrategy), errorHandler, null, agent);
        AgentRunner.startOnThread(serverRunner);
        if (config.logBehindCheckNs > 0 && config.topology.membersPerShard() > 1)
        {
            behindWatchdog = new Thread(() -> watchBehind(aeronDir, localArchive, clusterDir), "lmb-log-behind-" + name);
            behindWatchdog.setDaemon(true);
            behindWatchdog.start();
        }
        LOG.info("{} started: members={} dir={} aeronDir={} embeddedDriver={}", name,
            config.topology.membersPerShard(), memberDir, aeronDir, config.embeddedDriver);
    }

    /**
     * A member that is running while the peers purge past its log end (partitioned for days, or started while no
     * peer answered the start-up probe) can never catch up and the start-up re-seed does not run again. When its
     * commit position stands still across a check, it compares its log end with the peers' log start; two
     * checks in a row behind raise {@link #logBehindPeers()} and call {@code config.onLogBehindPeers}.
     */
    private void watchBehind(final String aeronDir, final AeronArchive.Context localArchive, final File clusterDir)
    {
        long lastCommit = Long.MIN_VALUE;
        int strikes = 0;
        while (!closed)
        {
            try
            {
                Thread.sleep(java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(config.logBehindCheckNs));
                final long commit = commitPosition();
                if (role() == Cluster.Role.LEADER || commit != lastCommit)
                {
                    lastCommit = commit;
                    strikes = 0;
                    continue;
                }
                strikes = LogSeeder.behindPeers(config, aeronDir, localArchive, clusterDir, () -> closed) ? strikes + 1 : 0;
                if (strikes >= 2 && !closed)
                {
                    logBehindPeers = true;
                    final Runnable handler = config.onLogBehindPeers;
                    if (handler != null)
                    {
                        handler.run();
                    }
                    return;
                }
            }
            catch (final InterruptedException e)
            {
                return;
            }
            catch (final RuntimeException e)
            {
                LOG.debug("log-behind check failed: {}", e.toString());
            }
        }
    }

    /** Leader-only periodic snapshot through the cluster control toggle. */
    private final class SnapshotTrigger implements Agent
    {
        private final long intervalNs;
        private long nextNs;

        SnapshotTrigger(final long intervalNs)
        {
            this.intervalNs = intervalNs;
            this.nextNs = System.nanoTime() + intervalNs;
        }

        @Override
        public int doWork()
        {
            final long now = System.nanoTime();
            if (now - nextNs < 0)
            {
                return 0;
            }
            nextNs = now + intervalNs;
            if (role() == Cluster.Role.LEADER && triggerSnapshot())
            {
                LOG.info("periodic snapshot requested");
                return 1;
            }
            return 0;
        }

        @Override
        public String roleName()
        {
            return "lmb-snapshot-trigger";
        }
    }

    public NodeConfig config()
    {
        return config;
    }

    /**
     * Aeron's error handler: warnings (an {@link AeronException} of category WARN, such as an {@link AeronEvent} or
     * {@code ArchiveEvent} "controlSessionId=... terminated" when an archive client went away) at WARN, the rest
     * (errors and fatal) at ERROR with the stack trace.
     */
    static ErrorHandler aeronErrorHandler(final Logger log, final String name)
    {
        return t ->
        {
            if (t instanceof AeronException e && e.category() == AeronException.Category.WARN)
            {
                if (t instanceof AeronEvent)
                {
                    log.warn("{}: Aeron warning: {}", name, t.toString()); // an event: no stack trace
                }
                else
                {
                    log.warn("{}: Aeron warning", name, t);
                }
            }
            else
            {
                log.error("{}: Aeron error", name, t);
            }
        };
    }

    public EventIndex eventIndex()
    {
        return index;
    }

    public ShardClusteredService service()
    {
        return service;
    }

    public EventStreamServer eventServer()
    {
        return server;
    }

    public Cluster.Role role()
    {
        if (closed || cmCtx == null || cmCtx.clusterNodeRoleCounter() == null || cmCtx.clusterNodeRoleCounter().isClosed())
        {
            return Cluster.Role.FOLLOWER;
        }
        return Cluster.Role.get(cmCtx.clusterNodeRoleCounter().get());
    }

    public boolean isLeader()
    {
        return role() == Cluster.Role.LEADER;
    }

    public long commitPosition()
    {
        return counter(cmCtx == null ? null : cmCtx.commitPositionCounter());
    }

    public long electionCount()
    {
        return counter(cmCtx == null ? null : cmCtx.electionCounter());
    }

    public long snapshotCount()
    {
        return counter(cmCtx == null ? null : cmCtx.snapshotCounter());
    }

    /** Consensus module state code (see ConsensusModule.State). */
    public long moduleState()
    {
        return counter(cmCtx == null ? null : cmCtx.moduleStateCounter());
    }

    private long counter(final io.aeron.Counter c)
    {
        return c == null || c.isClosed() || closed ? -1 : c.get();
    }

    /** Requests a snapshot. Only has an effect on the leader. Returns false if another action is pending. */
    public boolean triggerSnapshot()
    {
        return !closed && ClusterControl.ToggleState.SNAPSHOT.toggle(cmCtx.controlToggleCounter());
    }

    /** True if this start re-seeded the member from the cluster's latest snapshot ({@link LogSeeder}). */
    public boolean reseeded()
    {
        return reseeded;
    }

    /** True once the watchdog found this running member's log ending before the peers' (purged) logs start. */
    public boolean logBehindPeers()
    {
        return logBehindPeers;
    }

    /** Lowest Raft log position still recorded on this member; -1 before the purger's first pass. */
    public long logStartPosition()
    {
        return purger == null ? -1 : purger.logStartPosition();
    }

    /** Position of the day snapshot the log is retained from; -1 if nothing is purged yet. */
    public long logKeepPosition()
    {
        return purger == null ? -1 : purger.keepPosition();
    }

    public long logBytesPurged()
    {
        return purger == null ? 0 : purger.bytesPurged();
    }

    public long logPurgeFailures()
    {
        return purger == null ? 0 : purger.purgeFailures();
    }

    /** Raft log and snapshot bytes the last purge pass wanted to delete but {@code archived.log} does not cover. */
    public long logPurgeHeldBytes()
    {
        return purger == null ? 0 : purger.heldBytes();
    }

    /** Closed event segments retention selected but {@code archived.log} does not cover (last pass). */
    public long purgeHeldSegments()
    {
        return service == null ? 0 : service.store().heldSegments();
    }

    /** Day-roll snapshot requests made by this member as leader since start. */
    public long daySnapshotRequests()
    {
        return dayRollTrigger == null ? 0 : dayRollTrigger.requests();
    }

    /** Day-roll snapshot requests that were not recorded in time (re-requested). */
    public long daySnapshotFailures()
    {
        return dayRollTrigger == null ? 0 : dayRollTrigger.failures();
    }

    public boolean isClosed()
    {
        return closed;
    }

    @Override
    public void close()
    {
        if (closed)
        {
            return;
        }
        closed = true;
        if (behindWatchdog != null)
        {
            behindWatchdog.interrupt();
        }
        CloseHelper.quietClose(serverRunner);
        CloseHelper.quietClose(container);
        if (store != null)
        {
            try
            {
                store.close();
            }
            catch (final RuntimeException e)
            {
                LOG.warn("closing event store: {}", e.toString());
            }
        }
        CloseHelper.quietClose(aeron);
        CloseHelper.quietClose(consensusModule);
        CloseHelper.quietClose(archive);
        CloseHelper.quietClose(driver);
        LOG.info("shard-{}-member-{} closed", config.shardId, config.memberId);
    }
}
