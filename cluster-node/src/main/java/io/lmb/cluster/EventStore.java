package io.lmb.cluster;

import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.lmb.common.Events;
import io.lmb.sbe.DayRolledDecoder;
import io.lmb.sbe.EventHeaderDecoder;
import io.lmb.sbe.MessageHeaderDecoder;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.status.CountersReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * Materialises the shard's event stream on this member: appends each event emitted by the state machine
 * to an exclusive IPC publication recorded by the member's Archive, skipping events already recorded
 * before a restart (the log replays them), and maintains the {@link EventIndex}.
 *
 * <p>Each start of the service opens a new recording ("segment") whose first eventSeq is one past what
 * is already recorded, or one past the snapshot the machine was loaded from if that is further (a member
 * whose recordings were lost does not have those events and says so). On disk, under {@code events/}:
 * {@code segments.dat} lists (recordingId, firstSeq) and {@code seg-<recordingId>.idx} holds sparse
 * (eventSeq, position) pairs. Both are validated against the Archive catalog on start, and the last
 * eventSeq of each segment is found by scanning its tail.
 *
 * <p>Day segments: when a {@code DayRolled} event (eventSeq D) is recorded, the day index
 * ({@code days.dat}: tradingDate, D) is rewritten and the recording rolls to a new segment whose first
 * eventSeq is D+1, i.e. right before the day-start header that follows DayRolled in the same log entry.
 * The boundary depends only on eventSeq, so all members (and a member replaying its log after a crash at
 * any point) cut the stream at the same place. {@code days.dat} is validated on start and merged with the
 * DayRolled events the tail scans see; a missing or invalid file is rebuilt by scanning every segment.
 *
 * <p>All methods except construction run on the clustered service thread.
 */
public final class EventStore implements AutoCloseable
{
    private static final Logger LOG = LoggerFactory.getLogger(EventStore.class);
    static final int EVENTS_STREAM_ID = 7010;
    private static final int SCAN_STREAM_ID = 7011;
    private static final int MIN_EVENT_LENGTH = MessageHeaderDecoder.ENCODED_LENGTH + EventHeaderDecoder.ENCODED_LENGTH;
    private static final long WAIT_TIMEOUT_NS = TimeUnit.SECONDS.toNanos(30);
    private static final int TRADING_DATE_OFFSET =
        MessageHeaderDecoder.ENCODED_LENGTH + DayRolledDecoder.tradingDateEncodingOffset();
    private static final int DAY_ROLLED_LENGTH = MessageHeaderDecoder.ENCODED_LENGTH + DayRolledDecoder.BLOCK_LENGTH;
    private static final int DAY_RECORD_LENGTH = 16;

    private final Aeron aeron;
    private final AeronArchive.Context archiveContext;
    private final Path dir;
    private final String channel;
    private final int indexInterval;
    private final EventIndex index;
    private final IdleStrategy idle;
    private final EventRetention retention;
    /** Segments hidden from the index by retention whose recording is not purged yet (oldest first). */
    private final List<EventIndex.Segment> pendingPurge = new ArrayList<>();
    private long nextRetentionNs;
    private volatile long purgedCount;
    /** Member dir holding {@code archived.log} when the purge gate is on; null = purge what retention selects. */
    private Path ledgerDir;
    private ArchiveLedger.Cache ledgerCache;
    private volatile long heldSegments;
    private long heldWarnedDayStart = -1;
    private final ByteBuffer entryBuffer = ByteBuffer.allocateDirect(16).order(ByteOrder.LITTLE_ENDIAN);

    private AeronArchive archive;
    private ExclusivePublication publication;
    private EventIndex.Segment segment;
    private FileChannel indexFile;
    private long skipUpTo;
    private long nextSeq;
    private long appended;
    private long skipped;
    /** A DayRolled was just recorded: the next event starts a new segment. */
    private boolean rollPending;
    private volatile long segmentRolls;
    private volatile long lastRollNs;

    public EventStore(
        final Aeron aeron, final AeronArchive.Context archiveContext, final Path dir, final int termLength,
        final int indexInterval, final EventIndex index, final IdleStrategy idle)
    {
        this(aeron, archiveContext, dir, termLength, indexInterval, index, idle, EventRetention.NONE);
    }

    public EventStore(
        final Aeron aeron, final AeronArchive.Context archiveContext, final Path dir, final int termLength,
        final int indexInterval, final EventIndex index, final IdleStrategy idle, final EventRetention retention)
    {
        this.retention = retention;
        this.aeron = aeron;
        this.archiveContext = archiveContext;
        this.dir = dir;
        this.channel = "aeron:ipc?alias=lmb-events|term-length=" + termLength;
        this.indexInterval = Math.max(1, indexInterval);
        this.index = index;
        this.idle = idle;
    }

    /**
     * Opens the stream after the machine has been restored.
     *
     * @param machineLastSeq lastEventSeq of the machine after loading its snapshot (0 if none)
     * @param snapshotDay the latest day start the loaded snapshot carries (null if none): a member re-seeded from
     *     a peer's snapshot never recorded that DayRolled but must still resolve DAY_START to it
     */
    public void open(final long machineLastSeq, final EventIndex.Day snapshotDay)
    {
        try
        {
            Files.createDirectories(dir);
            archive = AeronArchive.connect(archiveContext.clone());
            final List<EventIndex.Day> fileDays = readDaysFile();
            final List<EventIndex.Day> scannedDays = new ArrayList<>();
            final List<EventIndex.Segment> valid = loadSegments(fileDays == null, scannedDays);
            long recordedLast = 0;
            for (final EventIndex.Segment s : valid)
            {
                recordedLast = Math.max(recordedLast, s.lastSeq());
            }
            if (machineLastSeq > recordedLast)
            {
                LOG.warn("events {}..{} are not recorded on this member (restored from a snapshot at eventSeq {}); " +
                    "consumers needing them will be sent to other members", recordedLast + 1, machineLastSeq, machineLastSeq);
            }
            skipUpTo = recordedLast;
            final long firstSeq = Math.max(recordedLast, machineLastSeq) + 1;
            startSegment(firstSeq, valid);
            loadDays(fileDays, scannedDays, Math.max(recordedLast, machineLastSeq), snapshotDay);
            index.ready(true);
            LOG.info("event store open: recorded up to eventSeq {}, machine at {}, new segment {} from eventSeq {}, " +
                "{} retained day(s), latest day start {} (trading date {})", recordedLast, machineLastSeq,
                segment.recordingId(), firstSeq, index.days().length, index.latestDayStart(), index.latestTradingDate());
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    public long skippedCount()
    {
        return skipped;
    }

    public long appendedCount()
    {
        return appended;
    }

    /** Appends one event (skipping it if already recorded). Allocation-free except at a DayRolled or a new segment. */
    public void append(final DirectBuffer buffer, final int offset, final int length)
    {
        final long seq = Events.eventSeq(buffer, offset);
        if (seq <= skipUpTo)
        {
            skipped++;
            return;
        }
        if (rollPending)
        {
            rollPending = false;
            if (seq == nextSeq)
            {
                rollForDay(seq);
            }
        }
        if (seq != nextSeq)
        {
            if (seq < nextSeq)
            {
                LOG.error("event {} already appended (next expected {}); dropping", seq, nextSeq);
                return;
            }
            LOG.error("event stream gap: expected eventSeq {} got {}; starting a new segment", nextSeq, seq);
            rollSegment(seq);
        }
        final long startPosition = publication.position();
        long result;
        boolean warned = false;
        idle.reset();
        while ((result = publication.offer(buffer, offset, length)) < 0)
        {
            if (result == Publication.CLOSED || result == Publication.MAX_POSITION_EXCEEDED)
            {
                LOG.error("event publication unusable ({}); starting a new segment at eventSeq {}", result, seq);
                rollSegment(seq);
                continue;
            }
            if (!warned && result == Publication.NOT_CONNECTED)
            {
                LOG.warn("event recording not connected; waiting");
                warned = true;
            }
            idle.idle();
        }
        nextSeq = seq + 1;
        appended++;
        if (seq != segment.firstSeq() && (seq - segment.firstSeq()) % indexInterval == 0)
        {
            // startPosition may be a term padding frame, which is still a valid frame boundary to replay from
            segment.add(seq, startPosition);
            writeEntry(seq, startPosition);
        }
        segment.lastSeq(seq);
        if (length >= DAY_ROLLED_LENGTH && Events.templateId(buffer, offset) == DayRolledDecoder.TEMPLATE_ID)
        {
            onDayRolled(buffer.getInt(offset + TRADING_DATE_OFFSET, ByteOrder.LITTLE_ENDIAN), seq);
        }
    }

    /** Segment rolls since start (day boundaries and recoveries from an unusable publication or a gap). */
    public long segmentRolls()
    {
        return segmentRolls;
    }

    /** Duration of the last segment roll on the service thread, ns. */
    public long lastRollNs()
    {
        return lastRollNs;
    }

    private void onDayRolled(final int tradingDate, final long seq)
    {
        final EventIndex.Day[] old = index.days();
        if (old.length > 0 && old[old.length - 1].dayRolledSeq() >= seq)
        {
            return;
        }
        final EventIndex.Day[] next = java.util.Arrays.copyOf(old, old.length + 1);
        next[old.length] = new EventIndex.Day(tradingDate, seq);
        index.days(next);
        writeDaysFile(next);
        rollPending = true;
    }

    private void rollForDay(final long firstSeq)
    {
        final long start = System.nanoTime();
        final long oldRecording = segment.recordingId();
        rollSegment(firstSeq);
        final long took = System.nanoTime() - start;
        lastRollNs = took;
        LOG.info("event segment rolled at the day boundary: recording {} closed, recording {} from eventSeq {} " +
            "(trading date {}) in {} us", oldRecording, segment.recordingId(), firstSeq, index.latestTradingDate(),
            TimeUnit.NANOSECONDS.toMicros(took));
    }

    /**
     * Turns the purge gate on ({@code lmb.cluster.purge.requireArchived}): retention purges only the oldest
     * selected segments whose whole eventSeq range {@code <memberDir>/archived.log} covers.
     */
    public void requireArchived(final Path memberDir)
    {
        this.ledgerDir = memberDir;
        this.ledgerCache = memberDir == null ? null : new ArchiveLedger.Cache(memberDir);
    }

    /** Closed segments retention selected at its last pass that the ledger did not cover (kept). */
    public long heldSegments()
    {
        return heldSegments;
    }

    /** Total segments purged by retention since start (counted once segments.dat no longer lists them). */
    public long purgedCount()
    {
        return purgedCount;
    }

    /** Applies the retention policy every {@code retention.intervalNs()}; called from the service thread. */
    public int maintain(final long nowNs)
    {
        if (archive == null || publication == null || !retention.enabled() || nowNs - nextRetentionNs < 0)
        {
            return 0;
        }
        nextRetentionNs = nowNs + retention.intervalNs();
        return applyRetention(System.currentTimeMillis());
    }

    /** Number of the selected oldest segments the ledger covers (all of them with the gate off). */
    private int gate(final EventIndex.Segment[] all, final int selected)
    {
        if (ledgerCache == null || selected == 0)
        {
            heldSegments = 0;
            return selected;
        }
        final ArchiveLedger ledger = ledgerCache.read();
        int covered = 0;
        while (covered < selected && ledger.eventsCovered(all[covered].firstSeq(), all[covered].lastSeq()))
        {
            covered++;
        }
        heldSegments = selected - covered;
        final long dayStart = index.latestDayStart();
        if (covered < selected && dayStart != heldWarnedDayStart)
        {
            heldWarnedDayStart = dayStart;
            LOG.warn("event retention held: {} closed segment(s) eventSeq {}..{} selected for purge are kept because " +
                "{} does not cover eventSeq {}..{} (archiver behind or down; lmb.cluster.purge.requireArchived)",
                selected - covered, all[covered].firstSeq(), all[selected - 1].lastSeq(),
                ledgerDir.resolve(ArchiveLedger.FILE_NAME), all[covered].firstSeq(), all[covered].lastSeq());
        }
        return covered;
    }

    /**
     * Hides the segments selected by the policy from the index (new requests for their events get TOO_OLD),
     * then purges their recordings. A recording with an active replay cannot be purged; it is retried on
     * the next pass. segments.dat keeps a segment until its recording is purged, so a crash in between
     * only means the segment is selected again after restart.
     */
    int applyRetention(final long nowMs)
    {
        final EventIndex.Segment[] all = index.segments();
        final int closed = all.length > 0 && all[all.length - 1].isLive() ? all.length - 1 : all.length;
        final long[] stops = new long[closed];
        final long[] lastSeqs = new long[closed];
        for (int i = 0; i < closed; i++)
        {
            stops[i] = all[i].stopTimestampMs();
            lastSeqs[i] = all[i].lastSeq();
        }
        final EventIndex.Day[] days = index.days();
        final long[] dayStarts = new long[days.length];
        for (int i = 0; i < days.length; i++)
        {
            dayStarts[i] = days[i].dayRolledSeq();
        }
        final int selected = retention.purgeCount(stops, lastSeqs, closed, nowMs, retention.dayCutoffSeq(dayStarts, days.length));
        final int hide = gate(all, selected);
        if (hide > 0)
        {
            index.removeOldest(hide);
            for (int i = 0; i < hide; i++)
            {
                pendingPurge.add(all[i]);
            }
            pruneDays(index.firstSeq());
            LOG.info("event retention: hiding {} segment(s), first available eventSeq now {}, {} day(s) retained",
                hide, index.firstSeq(), index.days().length);
        }
        int purged = 0;
        while (!pendingPurge.isEmpty())
        {
            final EventIndex.Segment s = pendingPurge.get(0);
            try
            {
                archive.purgeRecording(s.recordingId());
            }
            catch (final io.aeron.archive.client.ArchiveException e)
            {
                if (e.errorCode() != io.aeron.archive.client.ArchiveException.UNKNOWN_RECORDING)
                {
                    LOG.info("event segment recording {} not purged yet ({}); retrying later", s.recordingId(), e.getMessage());
                    break;
                }
            }
            pendingPurge.remove(0);
            purged++;
            try
            {
                Files.deleteIfExists(dir.resolve("seg-" + s.recordingId() + ".idx"));
            }
            catch (final IOException e)
            {
                LOG.warn("cannot delete index of purged segment {}: {}", s.recordingId(), e.toString());
            }
            LOG.info("event retention: purged segment recording {} (eventSeq {}..{})", s.recordingId(), s.firstSeq(), s.lastSeq());
        }
        if (purged > 0)
        {
            final List<long[]> records = new ArrayList<>();
            for (final EventIndex.Segment s : pendingPurge)
            {
                records.add(new long[]{ s.recordingId(), s.firstSeq() });
            }
            for (final EventIndex.Segment s : index.segments())
            {
                records.add(new long[]{ s.recordingId(), s.firstSeq() });
            }
            try
            {
                writeSegmentsFile(records);
            }
            catch (final IOException e)
            {
                LOG.error("cannot rewrite segments.dat after purge (purged segments are dropped on next start)", e);
            }
            purgedCount += purged;
        }
        return hide + purged;
    }

    private void writeEntry(final long seq, final long position)
    {
        try
        {
            entryBuffer.clear();
            entryBuffer.putLong(0, seq).putLong(8, position);
            entryBuffer.limit(16);
            while (entryBuffer.hasRemaining())
            {
                indexFile.write(entryBuffer);
            }
        }
        catch (final IOException e)
        {
            LOG.error("cannot write event index entry (index stays valid in memory)", e);
        }
    }

    /**
     * Closes the current recording and continues in a new one from firstSeq. The new recording is started
     * before the old one is stopped, and the index switches in one step, so a consumer never sees a member
     * without a live segment; a consumer following the old one gets the end of its replay and asks again.
     */
    private void rollSegment(final long firstSeq)
    {
        final ExclusivePublication oldPublication = publication;
        final EventIndex.Segment oldSegment = segment;
        final FileChannel oldIndexFile = indexFile;
        try
        {
            createSegment(firstSeq);
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
        if (oldPublication != null)
        {
            finishRecording(oldPublication, oldSegment.recordingId());
        }
        CloseHelper.quietClose(oldIndexFile);
        try
        {
            publishSegments(List.of(index.segments()));
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
        if (oldSegment != null)
        {
            oldSegment.stop();
        }
        segmentRolls++;
    }

    private void startSegment(final long firstSeq, final List<EventIndex.Segment> existing) throws IOException
    {
        createSegment(firstSeq);
        publishSegments(existing);
    }

    /** Opens a new recorded publication and its index file; the index does not list it yet. */
    private void createSegment(final long firstSeq) throws IOException
    {
        final ExclusivePublication pub = archive.addRecordedExclusivePublication(channel, EVENTS_STREAM_ID);
        final CountersReader counters = aeron.countersReader();
        final long deadline = System.nanoTime() + WAIT_TIMEOUT_NS;
        int counterId;
        idle.reset();
        while ((counterId = RecordingPos.findCounterIdBySession(
            counters, pub.sessionId(), archive.archiveId())) == CountersReader.NULL_COUNTER_ID)
        {
            if (System.nanoTime() > deadline)
            {
                CloseHelper.quietClose(pub);
                throw new IllegalStateException("event recording did not start");
            }
            idle.idle();
        }
        final long recordingId = RecordingPos.getRecordingId(counters, counterId);
        final FileChannel idx = FileChannel.open(dir.resolve("seg-" + recordingId + ".idx"),
            StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
        publication = pub;
        segment = new EventIndex.Segment(recordingId, firstSeq, pub.position(), true);
        indexFile = idx;
        nextSeq = firstSeq;
    }

    /** Writes segments.dat (pending purges, existing, current) and publishes existing + current to the index. */
    private void publishSegments(final List<EventIndex.Segment> existing) throws IOException
    {
        final List<long[]> records = new ArrayList<>();
        for (final EventIndex.Segment s : pendingPurge)
        {
            records.add(new long[]{ s.recordingId(), s.firstSeq() });
        }
        for (final EventIndex.Segment s : existing)
        {
            records.add(new long[]{ s.recordingId(), s.firstSeq() });
        }
        records.add(new long[]{ segment.recordingId(), segment.firstSeq() });
        writeSegmentsFile(records);
        final EventIndex.Segment[] next = existing.toArray(new EventIndex.Segment[existing.size() + 1]);
        next[existing.size()] = segment;
        index.segments(next);
    }

    private void writeSegmentsFile(final List<long[]> records) throws IOException
    {
        final ByteBuffer b = ByteBuffer.allocate(16 * records.size()).order(ByteOrder.LITTLE_ENDIAN);
        for (final long[] r : records)
        {
            b.putLong(r[0]).putLong(r[1]);
        }
        b.flip();
        writeAtomically("segments.dat", b);
    }

    /** tmp + fsync + atomic move. */
    private void writeAtomically(final String name, final ByteBuffer b) throws IOException
    {
        final Path tmp = dir.resolve(name + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING))
        {
            while (b.hasRemaining())
            {
                ch.write(b);
            }
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(name), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    /**
     * @param fullScan     scan every segment from its start (the day index must be rebuilt)
     * @param scannedDays  receives the DayRolled events seen by the scans
     */
    private List<EventIndex.Segment> loadSegments(final boolean fullScan, final List<EventIndex.Day> scannedDays)
        throws IOException
    {
        final List<EventIndex.Segment> result = new ArrayList<>();
        final Path file = dir.resolve("segments.dat");
        if (!Files.exists(file))
        {
            return result;
        }
        final ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(file)).order(ByteOrder.LITTLE_ENDIAN);
        long previousLast = 0;
        while (b.remaining() >= 16)
        {
            final long recordingId = b.getLong();
            final long firstSeq = b.getLong();
            final long[] extent = new long[]{ AeronArchive.NULL_POSITION, AeronArchive.NULL_POSITION, 0 };
            final int found = archive.listRecording(recordingId,
                (controlSessionId, correlationId, rid, startTimestamp, stopTimestamp, startPosition, stopPosition,
                initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId, strippedChannel,
                originalChannel, sourceIdentity) ->
                {
                    extent[0] = startPosition;
                    extent[1] = stopPosition;
                    extent[2] = stopTimestamp;
                });
            if (found == 0 || extent[1] == AeronArchive.NULL_POSITION)
            {
                LOG.warn("event segment recording {} (from eventSeq {}) missing or still active; ignored", recordingId, firstSeq);
                continue;
            }
            final long start = extent[0];
            final long stop = extent[1];
            if (stop <= start)
            {
                continue;
            }
            if (firstSeq <= previousLast)
            {
                LOG.warn("event segment {} overlaps previous segment; ignored", recordingId);
                continue;
            }
            final EventIndex.Segment s = new EventIndex.Segment(recordingId, firstSeq, start, false);
            final Path idx = dir.resolve("seg-" + recordingId + ".idx");
            if (Files.exists(idx))
            {
                final ByteBuffer ib = ByteBuffer.wrap(Files.readAllBytes(idx)).order(ByteOrder.LITTLE_ENDIAN);
                long lastIndexed = firstSeq;
                while (ib.remaining() >= 16)
                {
                    final long seq = ib.getLong();
                    final long pos = ib.getLong();
                    if (seq > lastIndexed && pos > start && pos < stop && (pos & 31) == 0)
                    {
                        s.add(seq, pos);
                        lastIndexed = seq;
                    }
                }
            }
            final long last = fullScan ? scan(recordingId, start, stop, firstSeq, scannedDays) : scanTail(s, stop, scannedDays);
            if (last < firstSeq)
            {
                continue;
            }
            s.lastSeq(last);
            s.stop(extent[2]);
            previousLast = last;
            result.add(s);
            LOG.info("event segment recording {}: eventSeq {}..{}", recordingId, firstSeq, last);
        }
        return result;
    }

    /** Reads the recording from the last trustworthy index entry to its end; returns the last contiguous eventSeq. */
    private long scanTail(final EventIndex.Segment s, final long stop, final List<EventIndex.Day> days)
    {
        int entry = s.count() - 1;
        while (true)
        {
            final long fromSeq = s.seqAt(entry);
            final long fromPos = s.positionAt(entry);
            final long last = scan(s.recordingId(), fromPos, stop, fromSeq, days);
            if (last >= fromSeq || entry == 0)
            {
                return last;
            }
            LOG.warn("event index entry {} of recording {} is inconsistent; falling back", fromSeq, s.recordingId());
            entry--;
        }
    }

    /**
     * Returns the last eventSeq of a contiguous run starting with expectedFirst, or expectedFirst-1. DayRolled
     * events of the run are added to days.
     */
    private long scan(
        final long recordingId, final long fromPos, final long stop, final long expectedFirst,
        final List<EventIndex.Day> days)
    {
        final long[] state = new long[]{ expectedFirst - 1, 0 };
        final FragmentAssembler assembler = new FragmentAssembler((buffer, offset, length, header) ->
        {
            if (state[1] != 0 || length < MIN_EVENT_LENGTH)
            {
                return;
            }
            final long seq = Events.eventSeq(buffer, offset);
            if (seq == state[0] + 1)
            {
                state[0] = seq;
                if (length >= DAY_ROLLED_LENGTH && Events.templateId(buffer, offset) == DayRolledDecoder.TEMPLATE_ID)
                {
                    days.add(new EventIndex.Day(buffer.getInt(offset + TRADING_DATE_OFFSET, ByteOrder.LITTLE_ENDIAN), seq));
                }
            }
            else if (seq > state[0] + 1)
            {
                state[1] = 1;
            }
        });
        try (Subscription sub = archive.replay(recordingId, fromPos, stop - fromPos, "aeron:ipc", SCAN_STREAM_ID))
        {
            final long deadline = System.nanoTime() + WAIT_TIMEOUT_NS;
            Image image = null;
            while (true)
            {
                if (image == null)
                {
                    image = sub.imageCount() > 0 ? sub.imageAtIndex(0) : null;
                }
                final int n = sub.poll(assembler, 256);
                if (image != null && (image.position() >= stop || image.isEndOfStream() || image.isClosed()) && n == 0)
                {
                    break;
                }
                if (System.nanoTime() > deadline)
                {
                    LOG.warn("scan of recording {} timed out", recordingId);
                    break;
                }
                if (n == 0)
                {
                    idle.idle();
                }
            }
        }
        return state[0];
    }

    /** days.dat: 16-byte LE records (tradingDate:i32, reserved:i32 = 0, dayRolledSeq:i64); null if missing or invalid. */
    private List<EventIndex.Day> readDaysFile() throws IOException
    {
        final Path file = dir.resolve("days.dat");
        if (!Files.exists(file))
        {
            if (Files.exists(dir.resolve("segments.dat")))
            {
                LOG.warn("no day index (days.dat); it is rebuilt by scanning the event segments");
            }
            return null;
        }
        final byte[] bytes = Files.readAllBytes(file);
        final List<EventIndex.Day> days = new ArrayList<>();
        final ByteBuffer b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        long previous = 0;
        boolean valid = bytes.length % DAY_RECORD_LENGTH == 0;
        while (valid && b.remaining() >= DAY_RECORD_LENGTH)
        {
            final int date = b.getInt();
            final int reserved = b.getInt();
            final long seq = b.getLong();
            valid = date > 0 && reserved == 0 && seq > previous;
            previous = seq;
            days.add(new EventIndex.Day(date, seq));
        }
        if (!valid)
        {
            LOG.warn("day index days.dat is invalid ({} bytes); it is rebuilt by scanning the event segments", bytes.length);
            return null;
        }
        return days;
    }

    private void writeDaysFile(final EventIndex.Day[] days)
    {
        final ByteBuffer b = ByteBuffer.allocate(DAY_RECORD_LENGTH * days.length).order(ByteOrder.LITTLE_ENDIAN);
        for (final EventIndex.Day d : days)
        {
            b.putInt(d.tradingDate()).putInt(0).putLong(d.dayRolledSeq());
        }
        b.flip();
        try
        {
            writeAtomically("days.dat", b);
        }
        catch (final IOException e)
        {
            LOG.error("cannot write the day index days.dat (rebuilt from the segments on next start)", e);
        }
    }

    /**
     * Merges the day index file with what the scans found (a DayRolled recorded just before a crash may be
     * missing from the file) and the snapshot's day start, keeping only days this member holds or passed:
     * dayRolledSeq <= max(recorded, machine) and not before the first retained eventSeq - 1. The snapshot's day
     * may lie in events this member never recorded (re-seeded): it still counts, the events are served by peers.
     */
    private void loadDays(
        final List<EventIndex.Day> fileDays, final List<EventIndex.Day> scannedDays, final long recordedLast,
        final EventIndex.Day snapshotDay)
    {
        final TreeMap<Long, EventIndex.Day> merged = new TreeMap<>();
        if (snapshotDay != null && snapshotDay.dayRolledSeq() > 0)
        {
            merged.put(snapshotDay.dayRolledSeq(), snapshotDay);
        }
        if (fileDays != null)
        {
            for (final EventIndex.Day d : fileDays)
            {
                merged.put(d.dayRolledSeq(), d);
            }
        }
        for (final EventIndex.Day d : scannedDays)
        {
            merged.put(d.dayRolledSeq(), d);
        }
        final long floor = index.firstSeq() - 1;
        final List<EventIndex.Day> kept = new ArrayList<>();
        for (final EventIndex.Day d : merged.values())
        {
            if (d.dayRolledSeq() > recordedLast)
            {
                LOG.warn("day index: trading date {} at eventSeq {} is not recorded on this member; dropped",
                    d.tradingDate(), d.dayRolledSeq());
            }
            else if (d.dayRolledSeq() >= floor)
            {
                kept.add(d);
            }
        }
        final EventIndex.Day[] days = kept.toArray(new EventIndex.Day[0]);
        index.days(days);
        if (fileDays == null || !fileDays.equals(kept))
        {
            writeDaysFile(days);
        }
    }

    /** Drops the day starts that precede the first retained eventSeq - 1 (their header is gone). */
    private void pruneDays(final long firstSeq)
    {
        final EventIndex.Day[] days = index.days();
        int from = 0;
        while (from < days.length && days[from].dayRolledSeq() < firstSeq - 1)
        {
            from++;
        }
        if (from > 0)
        {
            final EventIndex.Day[] next = java.util.Arrays.copyOfRange(days, from, days.length);
            index.days(next);
            writeDaysFile(next);
        }
    }

    /** Waits until the Archive has recorded everything offered (bounded), then stops the recording. */
    private void finishRecording(final ExclusivePublication pub, final long recordingId)
    {
        final long target = pub.position();
        final CountersReader counters = aeron.countersReader();
        final int counterId = RecordingPos.findCounterIdByRecording(counters, recordingId, archive.archiveId());
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (counterId != CountersReader.NULL_COUNTER_ID &&
            counters.getCounterValue(counterId) < target && System.nanoTime() < deadline)
        {
            Thread.yield();
        }
        try
        {
            archive.stopRecording(pub);
        }
        catch (final RuntimeException e)
        {
            LOG.debug("stopRecording: {}", e.toString());
        }
        CloseHelper.quietClose(pub);
    }

    private void closeCurrentSegment()
    {
        if (publication != null)
        {
            finishRecording(publication, segment.recordingId());
            publication = null;
            segment.stop();
        }
        CloseHelper.quietClose(indexFile);
        indexFile = null;
    }

    @Override
    public void close()
    {
        index.ready(false);
        if (archive != null)
        {
            try
            {
                closeCurrentSegment();
            }
            catch (final RuntimeException e)
            {
                LOG.debug("closing event segment: {}", e.toString());
            }
            CloseHelper.quietClose(archive);
            archive = null;
        }
    }
}
