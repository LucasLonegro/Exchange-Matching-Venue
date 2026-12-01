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
        final ShardClusteredService service, final long intervalNs)
    {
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
        for (final DaySnapshots.Entry d : DaySnapshots.read(daySnapshotFile))
        {
            final Set<Integer> services = snapshotServices.get(d.snapshotPosition());
            if (services != null && services.contains(ConsensusModule.Configuration.SERVICE_ID) && services.contains(0))
            {
                confirmed.add(d.snapshotPosition());
            }
        }
        confirmed.sort((a, b) -> Long.compare(b, a));

        final long keep = retainDays > 0 && confirmed.size() > retainDays ? confirmed.get(retainDays) : -1;
        long start = Long.MAX_VALUE;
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
                    final long target = AeronArchive.segmentFileBasePosition(
                        x.start, Math.min(keep, end), x.termLength, x.segmentLength);
                    final long lowest = AeronArchive.segmentFileBasePosition(
                        x.start, x.start, x.termLength, x.segmentLength) + x.segmentLength;
                    if (target >= lowest)
                    {
                        archive.purgeSegments(e.recordingId, target);
                        bytesPurged += target - x.start;
                        purges++;
                        xStart = target;
                        LOG.info("purged log recording {} below {} ({} bytes); keeping from the day snapshot at {} " +
                            "({} day roll(s) back)", e.recordingId, target, target - x.start, keep, retainDays);
                    }
                }
                start = Math.min(start, xStart);
            }
        }
        final long newStart = start == Long.MAX_VALUE ? -1 : start;
        if (keep < 0)
        {
            logStartPosition = newStart;
            keepPosition = keep;
            return;
        }
        for (final RecordingLog.Entry e : entries)
        {
            if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.logPosition < keep)
            {
                final Extent x = extent(e.recordingId, extents);
                if (x != null)
                {
                    archive.purgeRecording(e.recordingId);
                    extents.put(e.recordingId, null);
                    bytesPurged += Math.max(0, x.stop - x.start);
                    purges++;
                    LOG.info("purged snapshot recording {} (service {} at {})", e.recordingId, e.serviceId, e.logPosition);
                }
            }
        }
        // published once the whole pass is done (tests and metrics see a finished purge)
        logStartPosition = newStart;
        keepPosition = keep;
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
