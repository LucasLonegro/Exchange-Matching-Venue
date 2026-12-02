package io.lmb.cluster;

import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.agrona.concurrent.Agent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Raft log retention ({@code lmb.cluster.log.retainDays} = N > 0), on every member (with N = 0 it only
 * reports the log start position). Keeps what is needed to
 * recover from the day snapshot of N day rolls ago and removes the rest through the member's own Archive:
 * {@code purgeSegments} on the log recording(s) up to the segment holding that snapshot's position, and
 * {@code purgeRecording} for snapshot recordings older than it. The latest snapshot always stays, so
 * recovery (which loads the latest snapshot and replays the log after it) is unaffected.
 *
 * <p>Decisions use the day snapshots that exist: lines of {@link DaySnapshots} confirmed by valid recording
 * log SNAPSHOT entries (consensus module and service) whose recordings are still in the archive. A day without
 * one is simply not a purge point; nothing assumes one snapshot per calendar day. The Archive refuses to purge
 * segments or recordings with an active replay (a follower or backup catching up); that counts as a failure
 * and is retried later. Runs on the node's agent thread: after every day snapshot, at start, and every
 * {@code intervalNs}; Archive calls are synchronous and local.
 *
 * <p>With {@code lmb.cluster.purge.requireArchived} the purge is also bounded by {@link ArchiveLedger} (re-read
 * at each pass): a term recording moves its start only up to {@code raftCoveredUpTo(its start)} and a snapshot
 * recording older than keep goes only if {@code snapshotArchived(its log position)} when it is a day snapshot (in
 * {@code day-snapshots.txt}), or, for a periodic or manual snapshot, once {@code raftCoveredUpTo(its position)}
 * reaches keep (the archived day snapshot and log rebuild it). What is held is counted in
 * {@link #heldBytes()} and logged once per day snapshot.
 */
final class LogPurger implements Agent
{
    private static final Logger LOG = LoggerFactory.getLogger(LogPurger.class);
    private static final long AFTER_SNAPSHOT_DELAY_NS = TimeUnit.MILLISECONDS.toNanos(500);

    private final int retainDays;
    private final File clusterDir;
    private final File daySnapshotFile;
    private final AeronArchive.Context archiveContext;
    private final ShardClusteredService service;
    private final long intervalNs;
    private final File memberDir;
    private final boolean requireArchived;
    private final ArchiveLedger.Cache ledgerCache;
    private long heldWarnedAt = Long.MIN_VALUE;
    private volatile long heldBytes;
    private AeronArchive archive;
    private long seenDaySnapshots = -1;
    private long nextNs;

    private volatile long logStartPosition = -1;
    private volatile long bytesPurged;
    private volatile long purgeFailures;
    private volatile long purges;
    private volatile long keepPosition = -1;

    LogPurger(
        final int retainDays, final File memberDir, final AeronArchive.Context archiveContext,
        final ShardClusteredService service, final long intervalNs, final boolean requireArchived)
    {
        this.memberDir = memberDir;
        this.requireArchived = requireArchived;
        this.ledgerCache = requireArchived ? new ArchiveLedger.Cache(memberDir.toPath()) : null;
        this.retainDays = retainDays;
        this.clusterDir = new File(memberDir, "cluster");
        this.daySnapshotFile = new File(memberDir, DaySnapshots.FILE_NAME);
        this.archiveContext = archiveContext;
        this.service = service;
        this.intervalNs = intervalNs;
        this.nextNs = System.nanoTime();
    }

    @Override
    public int doWork()
    {
        final long now = System.nanoTime();
        final long taken = service.daySnapshotsTaken();
        if (taken != seenDaySnapshots)
        {
            // the recording log gets the snapshot entries after the service acknowledged it: look a bit later
            seenDaySnapshots = taken;
            nextNs = Math.min(nextNs, now + AFTER_SNAPSHOT_DELAY_NS);
            return 0;
        }
        if (now - nextNs < 0)
        {
            return 0;
        }
        nextNs = now + intervalNs;
        try
        {
            purge();
            return 1;
        }
        catch (final RuntimeException e)
        {
            purgeFailures++;
            LOG.warn("log purge failed (retrying in {} s): {}", TimeUnit.NANOSECONDS.toSeconds(intervalNs), e.toString());
            if (archive != null && archive.context().aeron().isClosed())
            {
                CloseHelper.quietClose(archive);
                archive = null;
            }
            return 0;
        }
    }

    /** One pass: computes the keep position and purges below it. */
    void purge()
    {
        if (!new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME).isFile())
        {
            return;
        }
        if (archive == null)
        {
            archive = AeronArchive.connect(archiveContext.clone());
        }
        final List<RecordingLog.Entry> entries = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(clusterDir, false))
        {
            for (final RecordingLog.Entry e : log.entries())
            {
                if (e.isValid)
                {
                    entries.add(e);
                }
            }
        }
        final Map<Long, Extent> extents = new HashMap<>();
        final Map<Long, Set<Integer>> snapshotServices = new HashMap<>();
        for (final RecordingLog.Entry e : entries)
        {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && extent(e.recordingId, extents) != null)
            {
                snapshotServices.computeIfAbsent(e.logPosition, k -> new HashSet<>()).add(e.serviceId);
            }
        }
        final List<Long> confirmed = new ArrayList<>();
        final Set<Long> daySnapshots = new HashSet<>();
        for (final DaySnapshots.Entry d : DaySnapshots.read(daySnapshotFile))
        {
            daySnapshots.add(d.snapshotPosition());
            final Set<Integer> services = snapshotServices.get(d.snapshotPosition());
            if (services != null && services.contains(ConsensusModule.Configuration.SERVICE_ID) && services.contains(0))
            {
                confirmed.add(d.snapshotPosition());
            }
        }
        confirmed.sort((a, b) -> Long.compare(b, a));

        final long keep = retainDays > 0 && confirmed.size() > retainDays ? confirmed.get(retainDays) : -1;
        final ArchiveLedger ledger = ledgerCache != null && keep >= 0 ? ledgerCache.read() : null;
        long held = 0;
        final StringBuilder heldWhat = new StringBuilder();
        long start = Long.MAX_VALUE;
        RuntimeException failure = null;
        final Set<Long> logRecordings = new HashSet<>();
        for (final RecordingLog.Entry e : entries)
        {
            if (e.type == RecordingLog.ENTRY_TYPE_TERM && logRecordings.add(e.recordingId))
            {
                final Extent x = extent(e.recordingId, extents);
                if (x == null)
                {
                    continue;
                }
                long xStart = x.start;
                if (keep > xStart)
                {
                    final long end = x.stop == AeronArchive.NULL_POSITION ? archive.getRecordingPosition(e.recordingId) : x.stop;
                    if (end > xStart)
                    {
                        final long lowest = AeronArchive.segmentFileBasePosition(
                            x.start, x.start, x.termLength, x.segmentLength) + x.segmentLength;
                        final long wanted = AeronArchive.segmentFileBasePosition(
                            x.start, Math.min(keep, end), x.termLength, x.segmentLength);
                        long target = wanted;
                        if (ledger != null)
                        {
                            final long covered = ledger.raftCoveredUpTo(x.start);
                            target = AeronArchive.segmentFileBasePosition(
                                x.start, Math.min(Math.min(keep, end), Math.max(x.start, covered)), x.termLength, x.segmentLength);
                            if (wanted >= lowest && target < wanted)
                            {
                                final long from = Math.max(target, x.start);
                                held += wanted - from;
                                heldWhat.append(" log recording ").append(e.recordingId).append(" [").append(from)
                                    .append(", ").append(wanted).append(") (archived.log covers it up to ").append(covered)
                                    .append(");");
                            }
                        }
                        if (target >= lowest)
                        {
                            try
                            {
                                archive.purgeSegments(e.recordingId, target);
                                bytesPurged += target - x.start;
                                purges++;
                                xStart = target;
                                LOG.info("purged log recording {} below {} ({} bytes); keeping from the day snapshot at {} " +
                                    "({} day roll(s) back)", e.recordingId, target, target - x.start, keep, retainDays);
                            }
                            catch (final RuntimeException ex)
                            {
                                if (failure == null)
                                {
                                    failure = ex;
                                }
                            }
                        }
                    }
                }
                start = Math.min(start, xStart);
            }
        }
        final long newStart = start == Long.MAX_VALUE ? -1 : start;
        if (keep < 0)
        {
            heldBytes = 0;
            logStartPosition = newStart;
            keepPosition = keep;
            return;
        }
        for (final RecordingLog.Entry e : entries)
        {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.logPosition < keep)
            {
                final Extent x = extent(e.recordingId, extents);
                final boolean daySnapshot = daySnapshots.contains(e.logPosition);
                // a day snapshot needs its own `snapshot` line; a periodic or manual one only the log up to keep
                if (x != null && ledger != null && (daySnapshot ? !ledger.snapshotArchived(e.logPosition)
                    : ledger.raftCoveredUpTo(e.logPosition) < keep))
                {
                    held += Math.max(0, x.stop - x.start);
                    heldWhat.append(" snapshot recording ").append(e.recordingId).append(" (service ").append(e.serviceId)
                        .append(" at ").append(e.logPosition).append(daySnapshot ? ", no snapshot line);"
                            : ", not a day snapshot, raft log not archived up to " + keep + ");");
                }
                else if (x != null)
                {
                    try
                    {
                        archive.purgeRecording(e.recordingId);
                        extents.put(e.recordingId, null);
                        bytesPurged += Math.max(0, x.stop - x.start);
                        purges++;
                        LOG.info("purged snapshot recording {} (service {} at {})", e.recordingId, e.serviceId, e.logPosition);
                    }
                    catch (final RuntimeException ex)
                    {
                        if (failure == null)
                        {
                            failure = ex;
                        }
                    }
                }
            }
        }
        if (held > 0 && confirmed.get(0) != heldWarnedAt)
        {
            heldWarnedAt = confirmed.get(0);
            LOG.warn("log purge held: {} bytes kept that retention would delete, not in {} " +
                "(archiver behind or down; lmb.cluster.purge.requireArchived):{}",
                held, new File(memberDir, ArchiveLedger.FILE_NAME), heldWhat);
        }
        // published once the whole pass is done (tests and metrics see a finished purge)
        heldBytes = held;
        logStartPosition = newStart;
        keepPosition = keep;
        if (failure != null)
        {
            throw failure;
        }
    }

    /** Bytes the last pass wanted to purge but the ledger does not cover (0 with the gate off). */
    long heldBytes()
    {
        return heldBytes;
    }

    private record Extent(long start, long stop, int termLength, int segmentLength)
    {
    }

    private Extent extent(final long recordingId, final Map<Long, Extent> cache)
    {
        if (cache.containsKey(recordingId))
        {
            return cache.get(recordingId);
        }
        final Extent[] out = { null };
        archive.listRecording(recordingId, (controlSessionId, correlationId, id, startTimestamp, stopTimestamp,
            startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId,
            streamId, strippedChannel, originalChannel, sourceIdentity) ->
            out[0] = new Extent(startPosition, stopPosition, termBufferLength, segmentFileLength));
        cache.put(recordingId, out[0]);
        return out[0];
    }

    /** Lowest log position still recorded on this member (after the last pass); -1 before the first. */
    long logStartPosition()
    {
        return logStartPosition;
    }

    /** Position of the day snapshot the log is kept from; -1 while fewer than N+1 day snapshots exist. */
    long keepPosition()
    {
        return keepPosition;
    }

    long bytesPurged()
    {
        return bytesPurged;
    }

    long purgeFailures()
    {
        return purgeFailures;
    }

    long purges()
    {
        return purges;
    }

    @Override
    public void onClose()
    {
        CloseHelper.quietClose(archive);
        archive = null;
    }

    @Override
    public String roleName()
    {
        return "lmb-log-purger";
    }
}
