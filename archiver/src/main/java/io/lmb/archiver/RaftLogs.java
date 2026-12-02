package io.lmb.archiver;

import io.aeron.archive.client.AeronArchive;
import io.lmb.cluster.ArchiveLedger;
import io.lmb.cluster.RaftLogReader;
import io.lmb.objectstore.ObjectStore;
import io.lmb.replayer.ArchiveFiles;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Raft log ranges and day snapshots of a member. Purge points are the day snapshots of {@code day-snapshots.txt}
 * that {@code recording.log} confirms (valid consensus-module and service SNAPSHOT entries at that position,
 * recordings present), as for the member's {@code LogPurger}. Ranges are {@code [logStart, P1), [P1, P2), ...}
 * between consecutive confirmed positions: the first starts at the member's log start (its term recording start,
 * which can be below the first day snapshot on a re-seeded member), the open range after the newest day snapshot
 * (the live day) is never read, and a snapshot position is committed, so no range goes past the commit position.
 * A range is dated by the newest day snapshot at or before its start (0 before the first); a snapshot by its own
 * day-snapshots.txt date. So {@code raftlog/shard-S/<d>/} holds the snapshot that starts day d and the log of day d.
 */
public final class RaftLogs implements UnitSource
{
    static final String DAY_SNAPSHOTS = "day-snapshots.txt";
    private static final int CM_SERVICE_ID = -1;

    public static String rangeKey(final int shardId, final int tradingDate, final long start, final long end)
    {
        return String.format("raftlog/shard-%d/%08d/%d-%d.raft.gz", shardId, tradingDate, start, end);
    }

    public static String snapshotKey(final int shardId, final int tradingDate, final long logPosition)
    {
        return String.format("raftlog/shard-%d/%08d/snapshot-%d.gz", shardId, tradingDate, logPosition);
    }

    /** day-snapshots.txt as position -> trading date (torn or malformed lines skipped). */
    static TreeMap<Long, Integer> readDaySnapshots(final Path memberDir) throws IOException
    {
        final TreeMap<Long, Integer> out = new TreeMap<>();
        final Path file = memberDir.resolve(DAY_SNAPSHOTS);
        if (!Files.isRegularFile(file))
        {
            return out;
        }
        for (final String line : Files.readAllLines(file, StandardCharsets.US_ASCII))
        {
            final String[] f = line.trim().split(" ");
            if (f.length == 3)
            {
                try
                {
                    out.put(Long.parseLong(f[0]), Integer.parseInt(f[1]));
                }
                catch (final NumberFormatException ignore)
                {
                    // torn line
                }
            }
        }
        return out;
    }

    @Override
    public List<ArchiveUnit> pending(final MemberDir member, final ArchiveLedger ledger, final ObjectStore store)
        throws SourceChangedException
    {
        if (!Files.isRegularFile(member.path().resolve("cluster").resolve("recording.log")))
        {
            return List.of();
        }
        final TreeMap<Long, Integer> days;
        final long logStart;
        final List<RaftLogReader.Term> allTerms;
        final List<RaftLogFormat.TermBase> terms = new ArrayList<>();
        final Map<Long, Map<Integer, RaftLogReader.Snapshot>> snapshots = new TreeMap<>();
        try (RaftLogReader log = RaftLogReader.open(member.path().toFile()))
        {
            days = readDaySnapshots(member.path());
            logStart = log.startPosition();
            allTerms = log.terms();
            for (final RaftLogReader.Term t : allTerms)
            {
                terms.add(new RaftLogFormat.TermBase(t.leadershipTermId(), t.termBaseLogPosition()));
            }
            for (final RaftLogReader.Snapshot s : log.snapshots())
            {
                snapshots.computeIfAbsent(s.logPosition(), k -> new TreeMap<>()).put(s.serviceId(), s);
            }
        }
        catch (final IOException | RuntimeException e)
        {
            throw new SourceChangedException("cannot read the Raft log files: " + e, e);
        }
        final TreeMap<Long, Integer> confirmed = new TreeMap<>();
        days.forEach((position, date) ->
        {
            final Map<Integer, RaftLogReader.Snapshot> s = snapshots.get(position);
            if (s != null && s.containsKey(CM_SERVICE_ID) && s.containsKey(0))
            {
                confirmed.put(position, date);
            }
        });
        // Cut points: the confirmed day snapshots, plus the day snapshots already archived (their recordings may
        // since have been purged, the log start moved to a segment boundary before them). Without the archived
        // ones, the first range would run from that boundary across the purged snapshot and be misdated.
        final TreeMap<Long, Integer> cuts = new TreeMap<>(confirmed);
        days.forEach((position, date) ->
        {
            if (ledger.snapshotArchived(position))
            {
                cuts.put(position, date);
            }
        });
        final List<ArchiveUnit> units = new ArrayList<>();
        long start = logStart;
        for (final Map.Entry<Long, Integer> p : cuts.entrySet())
        {
            final long end = p.getKey();
            if (end > start)
            {
                if (ledger.raftCoveredUpTo(start) < end)
                {
                    final Map.Entry<Long, Integer> at = cuts.floorEntry(start); // none on a re-seeded member: 0
                    units.add(new Range(member, at == null ? 0 : at.getValue(), start, end,
                        termsIn(terms, start, end), allTerms));
                }
                start = end;
            }
            if (confirmed.containsKey(end) && !ledger.snapshotArchived(end))
            {
                units.add(new Snapshot(member, p.getValue(), end, snapshots.get(end)));
            }
        }
        return units;
    }

    /** Terms whose span [base, next base) meets [start, end), by term id. */
    private static List<RaftLogFormat.TermBase> termsIn(
        final List<RaftLogFormat.TermBase> terms, final long start, final long end)
    {
        final List<RaftLogFormat.TermBase> out = new ArrayList<>();
        for (int i = 0; i < terms.size(); i++)
        {
            final long base = terms.get(i).termBaseLogPosition();
            final long next = i + 1 < terms.size() ? terms.get(i + 1).termBaseLogPosition() : Long.MAX_VALUE;
            if (base < end && next > start && next > base)
            {
                out.add(terms.get(i));
            }
        }
        return out;
    }

    /** Collects messages into the unit's content; remembers the first write failure (callbacks cannot throw). */
    private abstract static class Content
    {
        OutputStream out;
        IOException writeFailure;

        final void write(final byte[] bytes, final org.agrona.DirectBuffer buffer, final int offset, final int length)
        {
            if (writeFailure != null)
            {
                return;
            }
            try
            {
                out.write(bytes);
                final byte[] m = new byte[length];
                buffer.getBytes(offset, m);
                out.write(m);
            }
            catch (final IOException e)
            {
                writeFailure = e;
            }
        }

        final void rethrow() throws IOException
        {
            if (writeFailure != null)
            {
                throw writeFailure;
            }
        }
    }

    static final class Range extends Content implements ArchiveUnit
    {
        private final MemberDir member;
        private final int tradingDate;
        private final long start;
        private final long end;
        private final List<RaftLogFormat.TermBase> terms;
        private final List<RaftLogReader.Term> allTerms;

        Range(final MemberDir member, final int tradingDate, final long start, final long end,
            final List<RaftLogFormat.TermBase> terms, final List<RaftLogReader.Term> allTerms)
        {
            this.member = member;
            this.tradingDate = tradingDate;
            this.start = start;
            this.end = end;
            this.terms = terms;
            this.allTerms = allTerms;
        }

        @Override
        public MemberDir member()
        {
            return member;
        }

        @Override
        public String kind()
        {
            return "raft";
        }

        @Override
        public int tradingDate()
        {
            return tradingDate;
        }

        @Override
        public String key()
        {
            return rangeKey(member.shardId(), tradingDate, start, end);
        }

        @Override
        public Map<String, String> metadata()
        {
            final Map<String, String> m = new LinkedHashMap<>();
            m.put("kind", "raft");
            m.put("shard", Integer.toString(member.shardId()));
            m.put("trading-date", String.format("%08d", tradingDate));
            m.put("start-position", Long.toString(start));
            m.put("end-position", Long.toString(end));
            return m;
        }

        @Override
        public void writeContent(final OutputStream out) throws IOException, SourceChangedException
        {
            this.out = out;
            this.writeFailure = null;
            RaftLogFormat.writeRangeHeader(out, new RaftLogFormat.RangeHeader(member.shardId(), tradingDate, start, end, terms));
            final ArchiveFiles archive = new ArchiveFiles(member.path().resolve("archive").toFile());
            long reached = start;
            try
            {
                for (int i = 0; i < allTerms.size() && reached < end; i++)
                {
                    final RaftLogReader.Term t = allTerms.get(i);
                    final long termStart = t.termBaseLogPosition();
                    final long termEnd = t.ended() ? t.logPosition() :
                        (i + 1 < allTerms.size() ? allTerms.get(i + 1).termBaseLogPosition() : end);
                    if (termEnd <= reached)
                    {
                        continue;
                    }
                    if (termStart >= end)
                    {
                        break;
                    }
                    if (termStart > reached)
                    {
                        throw new SourceChangedException(this + ": gap between " + reached + " and term " +
                            t.leadershipTermId() + " base " + termStart);
                    }
                    final long spanEnd = Math.min(termEnd, end);
                    final ArchiveFiles.Recording r = archive.recording(t.recordingId());
                    if (r == null)
                    {
                        throw new SourceChangedException(this + ": log recording " + t.recordingId() + " is gone");
                    }
                    if (r.startPosition() > reached)
                    {
                        throw new SourceChangedException(this + ": log recording " + t.recordingId() +
                            " starts at " + r.startPosition() + ", after " + reached);
                    }
                    try (ArchiveFiles.Cursor c = archive.cursor(t.recordingId(), reached))
                    {
                        while (c.position() < spanEnd && writeFailure == null && c.next(spanEnd, (buffer, offset, length, position) ->
                            write(entryPrefix(position, length), buffer, offset, length)))
                        {
                            // delivered one message
                        }
                        rethrow();
                        if (c.position() != spanEnd)
                        {
                            throw new SourceChangedException(this + ": log recording " + t.recordingId() +
                                " reads to " + c.position() + ", not to " + spanEnd);
                        }
                    }
                    reached = spanEnd;
                }
            }
            catch (final RuntimeException e)
            {
                rethrow();
                throw new SourceChangedException(this + ": " + e, e);
            }
            rethrow();
            if (reached != end)
            {
                throw new SourceChangedException(this + ": the log reads to " + reached + ", not to " + end);
            }
        }

        private static byte[] entryPrefix(final long position, final int length)
        {
            final byte[] b = new byte[12];
            System.arraycopy(RaftLogFormat.le(position), 0, b, 0, 8);
            System.arraycopy(RaftLogFormat.le(length), 0, b, 8, 4);
            return b;
        }

        @Override
        public void confirm(final String contentSha256)
        {
            ArchiveLedger.appendRaft(member.path(), start, end, key(), contentSha256);
        }

        @Override
        public String toString()
        {
            return "raft log [" + start + ", " + end + ") of " + member;
        }
    }

    static final class Snapshot extends Content implements ArchiveUnit
    {
        private final MemberDir member;
        private final int tradingDate;
        private final long logPosition;
        private final Map<Integer, RaftLogReader.Snapshot> recordings;

        Snapshot(final MemberDir member, final int tradingDate, final long logPosition,
            final Map<Integer, RaftLogReader.Snapshot> recordings)
        {
            this.member = member;
            this.tradingDate = tradingDate;
            this.logPosition = logPosition;
            this.recordings = recordings; // sorted by serviceId: the consensus module (-1) first
        }

        @Override
        public MemberDir member()
        {
            return member;
        }

        @Override
        public String kind()
        {
            return "snapshot";
        }

        @Override
        public int tradingDate()
        {
            return tradingDate;
        }

        @Override
        public String key()
        {
            return snapshotKey(member.shardId(), tradingDate, logPosition);
        }

        @Override
        public Map<String, String> metadata()
        {
            final Map<String, String> m = new LinkedHashMap<>();
            m.put("kind", "snapshot");
            m.put("shard", Integer.toString(member.shardId()));
            m.put("trading-date", String.format("%08d", tradingDate));
            m.put("log-position", Long.toString(logPosition));
            return m;
        }

        @Override
        public void writeContent(final OutputStream out) throws IOException, SourceChangedException
        {
            this.out = out;
            this.writeFailure = null;
            RaftLogFormat.writeSnapshotHeader(out, new RaftLogFormat.SnapshotHeader(member.shardId(), tradingDate,
                logPosition, recordings.get(0).leadershipTermId(), recordings.size()));
            final ArchiveFiles archive = new ArchiveFiles(member.path().resolve("archive").toFile());
            try
            {
                for (final RaftLogReader.Snapshot s : recordings.values())
                {
                    final ArchiveFiles.Recording r = archive.recording(s.recordingId());
                    if (r == null || r.stopPosition() == AeronArchive.NULL_POSITION)
                    {
                        throw new SourceChangedException(this + ": snapshot recording " + s.recordingId() +
                            (r == null ? " is gone" : " is still active"));
                    }
                    out.write(RaftLogFormat.le(s.serviceId()));
                    try (ArchiveFiles.Cursor c = archive.cursor(s.recordingId(), r.startPosition()))
                    {
                        while (writeFailure == null && c.next((buffer, offset, length, position) ->
                            write(RaftLogFormat.le(length), buffer, offset, length)))
                        {
                            // one message
                        }
                        if (c.position() != r.stopPosition())
                        {
                            rethrow();
                            throw new SourceChangedException(this + ": snapshot recording " + s.recordingId() +
                                " reads to " + c.position() + ", not to " + r.stopPosition());
                        }
                    }
                    rethrow();
                    out.write(RaftLogFormat.le(-1));
                }
            }
            catch (final RuntimeException e)
            {
                rethrow();
                throw new SourceChangedException(this + ": " + e, e);
            }
        }

        @Override
        public void confirm(final String contentSha256)
        {
            ArchiveLedger.appendSnapshot(member.path(), logPosition, key(), contentSha256);
        }

        @Override
        public String toString()
        {
            return "day snapshot at " + logPosition + " of " + member;
        }
    }
}
