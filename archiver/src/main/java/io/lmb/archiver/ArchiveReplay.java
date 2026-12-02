package io.lmb.archiver;

import io.lmb.api.EventStreamClient;
import io.lmb.api.ShardStateMachine;
import io.lmb.api.ShardStateMachineFactory;
import io.lmb.cluster.RaftLogDecoder;
import io.lmb.common.Events;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.replayer.Divergence;
import io.lmb.replayer.EventSource;
import io.lmb.replayer.ReplayVerifier;
import io.lmb.replayer.SnapshotLoader;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

/**
 * Replays a shard from the archive alone (docs/modules/archiver.md, "Read-back"): restores a fresh machine from an
 * archived day snapshot, decodes the archived Raft log ranges that follow it, contiguously, with
 * {@link RaftLogDecoder} into the replayer's {@link ReplayVerifier}, and compares every produced event with the
 * archived event days. At every archived day snapshot it passes, the machine's own snapshot bytes must equal the
 * archived snapshot's chunks. Nothing of a member is read.
 */
public final class ArchiveReplay
{
    private static final Pattern RANGE = Pattern.compile(".*/(\\d+)-(\\d+)\\.raft\\.gz");
    private static final Pattern SNAPSHOT = Pattern.compile(".*/snapshot-(\\d+)\\.gz");
    private static final Pattern EVENTS = Pattern.compile(".*/(\\d+)-(\\d+)\\.events\\.gz");

    /**
     * Outcome; {@link #ok()} when nothing diverged and every snapshot passed matched. {@code endPosition}: end of the
     * last range replayed; {@code commandPosition}: log position of the last command or timer applied.
     */
    public record Result(
        int shardId, long snapshotPosition, long endPosition, long commandPosition, int ranges, long entries, long eventsCompared,
        long eventsUnverified, long verifiedSeq, int snapshotsMatched, String lastChainHash, Divergence divergence,
        String snapshotMismatch)
    {
        public boolean ok()
        {
            return divergence == null && snapshotMismatch == null;
        }
    }

    private record Range(long start, long end, String key)
    {
    }

    private ArchiveReplay()
    {
    }

    /**
     * @param fromSnapshot log position of the archived day snapshot to start from; -1 = the earliest archived
     * @param tmpDir       where objects are downloaded (deleted after reading)
     */
    public static Result verify(
        final ObjectStore store, final int shardId, final long fromSnapshot, final ShardStateMachineFactory factory,
        final Path tmpDir) throws IOException
    {
        final String raftPrefix = "raftlog/shard-" + shardId + "/";
        final TreeMap<Long, String> snapshots = new TreeMap<>();
        final List<Range> ranges = new ArrayList<>();
        for (final ObjectInfo o : store.list(raftPrefix))
        {
            Matcher m = SNAPSHOT.matcher(o.key());
            if (m.matches())
            {
                snapshots.put(Long.parseLong(m.group(1)), o.key());
            }
            else if ((m = RANGE.matcher(o.key())).matches())
            {
                ranges.add(new Range(Long.parseLong(m.group(1)), Long.parseLong(m.group(2)), o.key()));
            }
        }
        final Long start = fromSnapshot < 0 ? (snapshots.isEmpty() ? null : snapshots.firstKey()) :
            (snapshots.containsKey(fromSnapshot) ? fromSnapshot : null);
        if (start == null)
        {
            throw new IOException("no archived snapshot " + (fromSnapshot < 0 ? "" : "at " + fromSnapshot + " ") + "under " + raftPrefix);
        }

        final ShardStateMachine machine = factory.create(shardId);
        try (ArchivedEvents events = new ArchivedEvents(store, shardId, tmpDir))
        {
            final ReplayVerifier verifier = new ReplayVerifier(machine, events);
            final List<RaftLogFormat.Section> sections = new ArrayList<>();
            RaftLogFormat.readSnapshot(open(store, snapshots.get(start), tmpDir), sections);
            final SnapshotLoader.Loaded loaded = SnapshotLoader.load(service(sections, snapshots.get(start)), start, machine);
            verifier.startAt(start);
            events.skipThrough(loaded.lastEventSeq());
            verifier.firstComparableSeq(loaded.lastEventSeq() + 1);

            final RaftLogDecoder decoder = new RaftLogDecoder(verifier);
            final UnsafeBuffer buffer = new UnsafeBuffer(new byte[0]);
            long position = start;
            int used = 0;
            int matched = 0;
            String mismatch = null;
            while (verifier.divergence() == null && mismatch == null)
            {
                Range next = null;
                for (final Range r : ranges)
                {
                    if (r.start() <= position && r.end() > position && (next == null || r.end() > next.end()))
                    {
                        next = r;
                    }
                }
                if (next == null)
                {
                    break;
                }
                final List<RaftLogFormat.Entry> entries = new ArrayList<>();
                RaftLogFormat.readRange(open(store, next.key(), tmpDir), entries);
                for (final RaftLogFormat.Entry e : entries)
                {
                    if (e.endPosition() > position && verifier.divergence() == null)
                    {
                        buffer.wrap(e.message());
                        decoder.decode(buffer, 0, e.message().length, e.endPosition());
                    }
                }
                final long last = entries.isEmpty() ? next.start() : entries.get(entries.size() - 1).endPosition();
                if (last != next.end())
                {
                    throw new IOException(next.key() + " ends at " + last + ", not at " + next.end());
                }
                position = next.end();
                used++;
                if (verifier.divergence() == null && snapshots.containsKey(position))
                {
                    final List<RaftLogFormat.Section> s = new ArrayList<>();
                    RaftLogFormat.readSnapshot(open(store, snapshots.get(position), tmpDir), s);
                    if (Arrays.equals(chunks(service(s, snapshots.get(position))), state(machine)))
                    {
                        matched++;
                    }
                    else
                    {
                        mismatch = "machine state at " + position + " differs from " + snapshots.get(position);
                    }
                }
            }
            return new Result(shardId, start, position, verifier.appliedPosition(), used, verifier.entries(), verifier.eventsCompared(),
                verifier.eventsUnverified(), verifier.verifiedSeq(), matched,
                HexFormat.of().formatHex(verifier.lastChainHash()), verifier.divergence(), mismatch);
        }
    }

    private static List<byte[]> service(final List<RaftLogFormat.Section> sections, final String key) throws IOException
    {
        for (final RaftLogFormat.Section s : sections)
        {
            if (s.serviceId() == 0)
            {
                return s.messages();
            }
        }
        throw new IOException(key + " has no service section");
    }

    /** The CHUNK payloads of a service snapshot section, concatenated. */
    private static byte[] chunks(final List<byte[]> messages)
    {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        boolean header = false;
        for (final byte[] m : messages)
        {
            final int type = m.length >= 4 ? (m[0] & 0xFF) | (m[1] & 0xFF) << 8 | (m[2] & 0xFF) << 16 | (m[3] & 0xFF) << 24 : 0;
            if (!header)
            {
                header = type == 1;
            }
            else if (type == 2)
            {
                out.write(m, 4, m.length - 4);
            }
        }
        return out.toByteArray();
    }

    /** The machine's snapshot bytes now. */
    private static byte[] state(final ShardStateMachine machine)
    {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        machine.takeSnapshot((b, off, len) ->
        {
            final byte[] copy = new byte[len];
            b.getBytes(off, copy);
            out.writeBytes(copy);
        });
        return out.toByteArray();
    }

    /** Downloads, un-gzips and deletes an object; returns its content. */
    static InputStream open(final ObjectStore store, final String key, final Path tmpDir) throws IOException
    {
        Files.createDirectories(tmpDir);
        final Path target = Files.createTempFile(tmpDir, "replay-", ".tmp");
        try
        {
            store.get(key, target);
            try (InputStream in = new GZIPInputStream(Files.newInputStream(target)))
            {
                return new ByteArrayInputStream(in.readAllBytes());
            }
        }
        finally
        {
            Files.deleteIfExists(target);
        }
    }

    /** The archived event days of a shard in eventSeq order, one object in memory at a time; stops at a gap. */
    static final class ArchivedEvents implements EventSource
    {
        private final ObjectStore store;
        private final Path tmpDir;
        private final ArrayDeque<String> keys = new ArrayDeque<>();
        private final ArrayDeque<byte[]> pending = new ArrayDeque<>();
        private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[0]);
        private long lastSeq;
        private long skipThrough;

        ArchivedEvents(final ObjectStore store, final int shardId, final Path tmpDir) throws IOException
        {
            this.store = store;
            this.tmpDir = tmpDir;
            // per first seq the object reaching furthest: a member that held only part of a day (down or
            // re-seeded mid-day) uploads that part beside the peers' whole day; overlaps are skipped when read
            final TreeMap<Long, String> byFirst = new TreeMap<>();
            final TreeMap<Long, Long> lastOf = new TreeMap<>();
            for (final ObjectInfo o : store.list("events/shard-" + shardId + "/"))
            {
                final Matcher m = EVENTS.matcher(o.key());
                if (m.matches())
                {
                    final long first = Long.parseLong(m.group(1));
                    final long last = Long.parseLong(m.group(2));
                    if (last > lastOf.getOrDefault(first, Long.MIN_VALUE))
                    {
                        byFirst.put(first, o.key());
                        lastOf.put(first, last);
                    }
                }
            }
            keys.addAll(byFirst.values());
        }

        void skipThrough(final long seq)
        {
            skipThrough = seq;
            lastSeq = seq;
        }

        @Override
        public int poll(final EventStreamClient.EventHandler handler, final int limit)
        {
            int n = 0;
            while (n < limit)
            {
                if (pending.isEmpty() && !load())
                {
                    break;
                }
                final byte[] e = pending.poll();
                buffer.wrap(e);
                final long seq = Events.eventSeq(buffer, 0);
                if (seq <= Math.max(skipThrough, lastSeq))
                {
                    continue; // skipped, or already delivered from an overlapping object
                }
                if (seq != lastSeq + 1)
                {
                    pending.clear();
                    keys.clear(); // a gap in the archive: nothing after it is comparable
                    break;
                }
                lastSeq = seq;
                handler.onEvent(buffer, 0, e.length);
                n++;
            }
            return n;
        }

        private boolean load()
        {
            while (pending.isEmpty() && !keys.isEmpty())
            {
                final String key = keys.poll();
                final Matcher m = EVENTS.matcher(key);
                if (m.matches() && Long.parseLong(m.group(2)) <= Math.max(skipThrough, lastSeq))
                {
                    continue; // nothing new in it
                }
                try
                {
                    final EventDayFormat.Reader r = new EventDayFormat.Reader(open(store, key, tmpDir));
                    for (byte[] e = r.next(); e != null; e = r.next())
                    {
                        pending.add(e);
                    }
                }
                catch (final IOException ex)
                {
                    throw new IllegalStateException("cannot read " + key, ex);
                }
            }
            return !pending.isEmpty();
        }

        @Override
        public long lastEventSeq()
        {
            return lastSeq;
        }

        @Override
        public void close()
        {
            pending.clear();
            keys.clear();
        }
    }
}
