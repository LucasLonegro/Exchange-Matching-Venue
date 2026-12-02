package io.lmb.archiver;

import io.aeron.archive.client.AeronArchive;
import io.lmb.cluster.ArchiveLedger;
import io.lmb.common.Events;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.replayer.ArchiveFiles;
import io.lmb.replayer.EventFiles;
import io.lmb.sbe.DayRolledDecoder;
import io.lmb.sbe.MessageHeaderDecoder;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Closed event days of a member, read offline: {@code events/segments.dat} (recordings and their first eventSeq),
 * {@code events/days.dat} (tradingDate, D) and the recordings in {@code archive/} through {@link ArchiveFiles}.
 * A day {@code [D_prev+1 .. D]} is closed once a segment starting after D is listed (the member rolled its
 * recording); a unit is a run of the day this member holds, normally {@code [max(D_prev+1, firstRetainedSeq) .. D]}
 * read across as many recordings as the member used that day, or each part on either side of a gap (member down or
 * re-seeded mid-day). The live segment is never read.
 */
public final class EventDays implements UnitSource
{
    private static final Logger LOG = LoggerFactory.getLogger(EventDays.class);
    private static final int TRADING_DATE_OFFSET =
        MessageHeaderDecoder.ENCODED_LENGTH + DayRolledDecoder.tradingDateEncodingOffset();
    private static final int DAY_ROLLED_LENGTH = MessageHeaderDecoder.ENCODED_LENGTH + DayRolledDecoder.BLOCK_LENGTH;
    private static final Pattern KEY = Pattern.compile("events/shard-\\d+/(\\d{8})/(\\d+)-(\\d+)\\.events\\.gz");

    /** One day start of {@code days.dat}. */
    record Day(int tradingDate, long seq)
    {
    }

    /** nextDate of a unit that does not end at a day's DayRolled (a run cut by a gap). */
    static final int NO_ROLL = Integer.MIN_VALUE;

    private final Set<String> warnedUnknownDate = new HashSet<>();
    private final Map<String, Long> lastSeqs = new HashMap<>();
    private final Map<Path, Integer> waiting = new HashMap<>();

    @Override
    public int waitingCount(final MemberDir member)
    {
        return waiting.getOrDefault(member.path(), 0);
    }

    public static String key(final int shardId, final int tradingDate, final long firstSeq, final long lastSeq)
    {
        return String.format("events/shard-%d/%08d/%d-%d.events.gz", shardId, tradingDate, firstSeq, lastSeq);
    }

    @Override
    public List<ArchiveUnit> pending(final MemberDir member, final ArchiveLedger ledger, final ObjectStore store)
        throws IOException, SourceChangedException
    {
        final File eventsDir = member.path().resolve("events").toFile();
        final List<EventFiles.Segment> segments;
        final List<Day> days;
        try
        {
            segments = EventFiles.readSegments(eventsDir);
            days = readDays(eventsDir.toPath().resolve("days.dat"));
        }
        catch (final UncheckedIOException | IOException e)
        {
            throw new SourceChangedException("cannot read the event index of " + member + ": " + e, e);
        }
        final List<ArchiveUnit> units = new ArrayList<>();
        waiting.put(member.path(), 0);
        if (segments.isEmpty())
        {
            return units;
        }
        pruneCache(member, segments);
        final long firstHeld = segments.get(0).firstSeq();
        final long lastSegmentStart = segments.get(segments.size() - 1).firstSeq();
        List<ObjectInfo> listing = null;
        int waitingRuns = 0;
        for (int i = 0; i < days.size(); i++)
        {
            final Day day = days.get(i);
            final long d = day.seq();
            if (lastSegmentStart <= d)
            {
                break; // the segment holding D is still the live one (or the roll is in progress)
            }
            final long dayFirst = i > 0 ? days.get(i - 1).seq() + 1 : 1;
            final long first = Math.max(dayFirst, firstHeld);
            if (first > d || ledger.eventsCovered(first, d))
            {
                continue;
            }
            for (final long[] run : heldRuns(member, segments, first, d))
            {
                final long a = run[0];
                final long b = run[1];
                if (ledger.eventsCovered(a, b))
                {
                    continue;
                }
                int date;
                if (a == dayFirst && i > 0)
                {
                    date = days.get(i - 1).tradingDate();
                }
                else if (a == 1)
                {
                    date = 0; // before the first roll
                }
                else
                {
                    // the day start before this run is not in this member's index (purged, or the member was
                    // down or re-seeded): take the date under which a peer archived events containing the run
                    if (listing == null)
                    {
                        listing = store.list("events/shard-" + member.shardId() + "/");
                    }
                    date = dateOfObjectContaining(listing, a, b);
                    if (date < 0)
                    {
                        waitingRuns++;
                        if (warnedUnknownDate.size() < 10_000 && warnedUnknownDate.add(member + "/" + a + "-" + b))
                        {
                            LOG.warn("{}: events [{}..{}] wait: the trading date of that day is unknown here (its " +
                                "day start is not in this member's index) and no peer has archived the day yet",
                                member, a, b);
                        }
                        continue;
                    }
                }
                units.add(new Unit(member, date, a, b, b == d ? day.tradingDate() : NO_ROLL, segments));
            }
        }
        waiting.put(member.path(), waitingRuns);
        return units;
    }

    private void pruneCache(final MemberDir member, final List<EventFiles.Segment> segments)
    {
        final String prefix = member.path() + "#";
        final Set<String> live = new HashSet<>(segments.size() * 2);
        for (final EventFiles.Segment s : segments)
        {
            live.add(prefix + s.recordingId());
        }
        lastSeqs.keySet().removeIf(k -> k.startsWith(prefix) && !live.contains(k));
    }

    /**
     * The runs of consecutive eventSeqs within {@code [first .. d]} this member holds. A day is normally one
     * dense run, possibly over several segments (a restart mid-day continues at the next eventSeq). A member that
     * was down or re-seeded has a segment that stops mid-day and a next one that starts after a gap (one past the
     * snapshot it loaded): each part it holds is its own run, so the member's event purge, which needs every
     * segment's own [firstSeq .. lastSeq] covered, is not held for good.
     */
    private List<long[]> heldRuns(final MemberDir member, final List<EventFiles.Segment> segments,
        final long first, final long d) throws SourceChangedException
    {
        final List<long[]> runs = new ArrayList<>();
        for (int j = 0; j + 1 < segments.size(); j++)
        {
            final EventFiles.Segment s = segments.get(j);
            if (s.firstSeq() > d)
            {
                break;
            }
            if (segments.get(j + 1).firstSeq() <= first)
            {
                continue; // everything this segment could hold of the day is in a later one
            }
            final long a = Math.max(first, s.firstSeq());
            final long b = Math.min(d, lastSeqOf(member, s));
            if (a > b)
            {
                continue;
            }
            final long[] prev = runs.isEmpty() ? null : runs.get(runs.size() - 1);
            if (prev != null && prev[1] + 1 >= a)
            {
                prev[1] = Math.max(prev[1], b);
            }
            else
            {
                runs.add(new long[] { a, b });
            }
        }
        return runs;
    }

    /**
     * Last eventSeq recorded in a closed segment (a later segment is listed), read from its last
     * {@code seg-<id>.idx} checkpoint to the end of the recording; cached, a closed recording does not change.
     */
    private long lastSeqOf(final MemberDir member, final EventFiles.Segment s) throws SourceChangedException
    {
        final String cacheKey = member.path() + "#" + s.recordingId();
        final Long cached = lastSeqs.get(cacheKey);
        if (cached != null)
        {
            return cached;
        }
        final ArchiveFiles archive = new ArchiveFiles(member.path().resolve("archive").toFile());
        final ArchiveFiles.Recording r = archive.recording(s.recordingId());
        if (r == null || r.stopPosition() == AeronArchive.NULL_POSITION)
        {
            throw new SourceChangedException(member + ": event recording " + s.recordingId() +
                (r == null ? " is no longer in the Archive catalog" : " is still active"));
        }
        long from = r.startPosition();
        final Path idx = member.path().resolve("events").resolve("seg-" + s.recordingId() + ".idx");
        try
        {
            final ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(idx)).order(ByteOrder.LITTLE_ENDIAN);
            while (b.remaining() >= 16)
            {
                b.getLong();
                final long pos = b.getLong();
                if (pos > from && (pos & 31) == 0 && pos < r.stopPosition())
                {
                    from = pos;
                }
            }
        }
        catch (final NoSuchFileException e)
        {
            // no checkpoints: scan from the start
        }
        catch (final IOException e)
        {
            throw new SourceChangedException(member + ": cannot read " + idx + ": " + e, e);
        }
        final long[] last = { s.firstSeq() - 1 };
        try (ArchiveFiles.Cursor c = archive.cursor(s.recordingId(), from))
        {
            while (c.next((buffer, offset, length, position) ->
            {
                if (Events.isEvent(buffer, offset))
                {
                    last[0] = Math.max(last[0], Events.eventSeq(buffer, offset));
                }
            }))
            {
                // one message per call
            }
            if (c.position() != r.stopPosition())
            {
                throw new SourceChangedException(member + ": event recording " + s.recordingId() +
                    " reads to " + c.position() + ", not to " + r.stopPosition());
            }
        }
        catch (final RuntimeException e)
        {
            throw new SourceChangedException(member + ": scanning event recording " + s.recordingId() +
                " failed: " + e, e);
        }
        lastSeqs.put(cacheKey, last[0]);
        return last[0];
    }

    private static int dateOfObjectContaining(final List<ObjectInfo> listing, final long first, final long last)
    {
        for (final ObjectInfo o : listing)
        {
            final Matcher m = KEY.matcher(o.key());
            if (m.matches() && Long.parseLong(m.group(2)) <= first && last <= Long.parseLong(m.group(3)))
            {
                return Integer.parseInt(m.group(1));
            }
        }
        return -1;
    }

    static List<Day> readDays(final Path file) throws IOException
    {
        final List<Day> days = new ArrayList<>();
        final byte[] bytes;
        try
        {
            bytes = Files.readAllBytes(file);
        }
        catch (final NoSuchFileException e)
        {
            return days;
        }
        if (bytes.length % 16 != 0)
        {
            throw new IOException(file + " has a partial record (" + bytes.length + " bytes)");
        }
        final ByteBuffer b = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        long prev = 0;
        while (b.remaining() >= 16)
        {
            final int date = b.getInt();
            b.getInt();
            final long seq = b.getLong();
            if (seq <= prev)
            {
                throw new IOException(file + " day starts are not increasing");
            }
            prev = seq;
            days.add(new Day(date, seq));
        }
        return days;
    }

    /** One closed day {@code [first .. last]} of a member; {@code last} is that day's closing DayRolled. */
    static final class Unit implements ArchiveUnit
    {
        private final MemberDir member;
        private final int tradingDate;
        private final long first;
        private final long last;
        private final int nextDate;
        private final List<EventFiles.Segment> segments;
        private long expected;
        private OutputStream out;
        private byte[] copy = new byte[1024];
        private IOException writeFailure;
        private String inconsistency;

        Unit(final MemberDir member, final int tradingDate, final long first, final long last, final int nextDate,
            final List<EventFiles.Segment> segments)
        {
            this.member = member;
            this.tradingDate = tradingDate;
            this.first = first;
            this.last = last;
            this.nextDate = nextDate;
            this.segments = segments;
        }

        @Override
        public MemberDir member()
        {
            return member;
        }

        @Override
        public String kind()
        {
            return "events";
        }

        @Override
        public int tradingDate()
        {
            return tradingDate;
        }

        long firstSeq()
        {
            return first;
        }

        long lastSeq()
        {
            return last;
        }

        @Override
        public String key()
        {
            return EventDays.key(member.shardId(), tradingDate, first, last);
        }

        @Override
        public Map<String, String> metadata()
        {
            final Map<String, String> m = new LinkedHashMap<>();
            m.put("kind", "events");
            m.put("shard", Integer.toString(member.shardId()));
            m.put("trading-date", String.format("%08d", tradingDate));
            m.put("first-seq", Long.toString(first));
            m.put("last-seq", Long.toString(last));
            return m;
        }

        @Override
        public void writeContent(final OutputStream out) throws IOException, SourceChangedException
        {
            this.out = out;
            this.expected = first;
            this.writeFailure = null;
            this.inconsistency = null;
            EventDayFormat.writeHeader(out, new EventDayFormat.Header(member.shardId(), tradingDate, first, last));
            final ArchiveFiles archive = new ArchiveFiles(member.path().resolve("archive").toFile());
            try
            {
                for (int i = 0; i < segments.size() && expected <= last; i++)
                {
                    final EventFiles.Segment s = segments.get(i);
                    if (s.firstSeq() > expected)
                    {
                        break; // the events wanted are missing from the listed segments
                    }
                    if (i + 1 < segments.size() && segments.get(i + 1).firstSeq() <= expected)
                    {
                        continue; // everything wanted from this segment is in a later one
                    }
                    if (archive.recording(s.recordingId()) == null)
                    {
                        throw new SourceChangedException(member + ": event recording " + s.recordingId() +
                            " is no longer in the Archive catalog");
                    }
                    try (ArchiveFiles.Cursor cursor = archive.cursor(s.recordingId(), 0))
                    {
                        while (expected <= last && inconsistency == null && writeFailure == null &&
                            cursor.next(this::onMessage))
                        {
                            // one message per call
                        }
                    }
                    if (writeFailure != null)
                    {
                        throw writeFailure;
                    }
                    if (inconsistency != null)
                    {
                        throw new SourceChangedException(member + ": " + inconsistency);
                    }
                }
            }
            catch (final RuntimeException e)
            {
                throw new SourceChangedException(member + ": reading events [" + first + ".." + last + "] failed: " + e, e);
            }
            if (expected <= last)
            {
                throw new SourceChangedException(member + ": events [" + expected + ".." + last +
                    "] are not in the listed segments");
            }
        }

        private void onMessage(final DirectBuffer buffer, final int offset, final int length, final long position)
        {
            if (!Events.isEvent(buffer, offset))
            {
                return;
            }
            final long seq = Events.eventSeq(buffer, offset);
            if (seq < expected)
            {
                return;
            }
            if (seq > expected)
            {
                inconsistency = "eventSeq " + expected + " missing (next recorded is " + seq + ")";
                return;
            }
            if (seq == last && nextDate != NO_ROLL)
            {
                final boolean dayRolled = length >= DAY_ROLLED_LENGTH &&
                    Events.templateId(buffer, offset) == DayRolledDecoder.TEMPLATE_ID;
                if (!dayRolled || buffer.getInt(offset + TRADING_DATE_OFFSET, ByteOrder.LITTLE_ENDIAN) != nextDate)
                {
                    inconsistency = "eventSeq " + last + " is not the DayRolled(" + nextDate + ") of days.dat";
                    return;
                }
            }
            if (copy.length < length)
            {
                copy = new byte[Math.max(length, copy.length * 2)];
            }
            buffer.getBytes(offset, copy, 0, length);
            try
            {
                EventDayFormat.writeEvent(out, copy, length);
            }
            catch (final IOException e)
            {
                writeFailure = e;
                return;
            }
            expected++;
        }

        @Override
        public void confirm(final String contentSha256)
        {
            ArchiveLedger.appendEvents(member.path(), first, last, key(), contentSha256);
        }

        @Override
        public String toString()
        {
            return "events [" + first + ".." + last + "] of " + member;
        }
    }
}
