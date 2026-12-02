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

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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
            try (InputStream in = open(store, snapshots.get(start), tmpDir))
            {
                RaftLogFormat.readSnapshot(in, sections);
                drain(in);
            }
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
                final long currentPos = position;
                final long[] last = { next.start() };
                final RaftLogFormat.RangeHeader header;
                try (InputStream in = open(store, next.key(), tmpDir))
                {
                    header = RaftLogFormat.readRange(in, (endPos, message) ->
                    {
                        last[0] = endPos;
                        if (endPos > currentPos && verifier.divergence() == null)
                        {
                            buffer.wrap(message);
                            decoder.decode(buffer, 0, message.length, endPos);
                        }
                    });
                }
                if (header.startPosition() != next.start() || header.endPosition() != next.end() || last[0] > next.end())
                {
                    throw new IOException(next.key() + " header/entries [" + header.startPosition() + ", " +
                        header.endPosition() + ") last " + last[0] + " do not match key [" + next.start() + ", " +
                        next.end() + ")");
                }
                position = next.end();
                used++;
                if (verifier.divergence() == null && snapshots.containsKey(position))
                {
                    final String snapKey = snapshots.get(position);
                    final List<RaftLogFormat.Section> s = new ArrayList<>();
                    try (InputStream in = open(store, snapKey, tmpDir))
                    {
                        RaftLogFormat.readSnapshot(in, s);
                        drain(in);
                    }
                    if (Arrays.equals(chunks(service(s, snapKey), snapKey), state(machine)))
                    {
                        matched++;
                    }
                    else
                    {
                        mismatch = "machine state at " + position + " differs from " + snapKey;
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

    /** The CHUNK payloads of a service snapshot section, concatenated; verifies HEADER and END. */
    private static byte[] chunks(final List<byte[]> messages, final String key) throws IOException
    {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        boolean header = false;
        boolean ended = false;
        int chunkCount = 0;
        for (final byte[] m : messages)
        {
            if (m.length < 4)
            {
                continue;
            }
            final int type = (m[0] & 0xFF) | (m[1] & 0xFF) << 8 | (m[2] & 0xFF) << 16 | (m[3] & 0xFF) << 24;
            if (!header)
            {
                if (type == 1 && m.length >= 28)
                {
                    header = true;
                }
                continue;
            }
            if (type == 2)
            {
                out.write(m, 4, m.length - 4);
                chunkCount++;
            }
            else if (type == 3)
            {
                if (m.length < 8)
                {
                    throw new IOException(key + " snapshot END message truncated");
                }
                final int expected = (m[4] & 0xFF) | (m[5] & 0xFF) << 8 | (m[6] & 0xFF) << 16 | (m[7] & 0xFF) << 24;
                if (expected != chunkCount)
                {
                    throw new IOException(key + " snapshot has " + chunkCount + " chunks, END says " + expected);
                }
                ended = true;
                break;
            }
            else
            {
                throw new IOException(key + " unexpected snapshot message type " + type);
            }
        }
        if (!header || !ended)
        {
            throw new IOException(key + (header ? " snapshot missing END message" : " snapshot missing HEADER message"));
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

    private static void drain(final InputStream in) throws IOException
    {
        if (in.read() >= 0)
        {
            throw new IOException("unexpected trailing bytes in archived object");
        }
    }

    /**
     * Downloads an object to a temp file and returns a streaming gunzipped {@link InputStream} that verifies
     * {@code content-sha256} at EOF and removes the temp file on {@link InputStream#close()}.
     */
    static InputStream open(final ObjectStore store, final String key, final Path tmpDir) throws IOException
    {
        final String expectedSha = store.head(key).map(ObjectInfo::contentSha256).orElse(null);
        Files.createDirectories(tmpDir);
        final Path target = Files.createTempFile(tmpDir, "replay-", ".tmp");
        try
        {
            store.get(key, target);
            final MessageDigest sha = sha256();
            final InputStream raw = new DigestInputStream(
                new GZIPInputStream(new BufferedInputStream(Files.newInputStream(target), 1 << 16), 1 << 16), sha);
            return new VerifiedStream(raw, sha, expectedSha, key, target);
        }
        catch (final IOException | RuntimeException e)
        {
            try
            {
                Files.deleteIfExists(target);
            }
            catch (final IOException ignored)
            {
                // never mask the opening failure
            }
            throw e;
        }
    }

    private static MessageDigest sha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (final NoSuchAlgorithmException e)
        {
            throw new IllegalStateException(e);
        }
    }

    private static final class VerifiedStream extends FilterInputStream
    {
        private final MessageDigest sha;
        private final String expectedSha;
        private final String key;
        private final Path tmpFile;
        private boolean verified;

        VerifiedStream(
            final InputStream in, final MessageDigest sha, final String expectedSha, final String key, final Path tmpFile)
        {
            super(in);
            this.sha = sha;
            this.expectedSha = expectedSha;
            this.key = key;
            this.tmpFile = tmpFile;
        }

        @Override
        public int read() throws IOException
        {
            final int b = super.read();
            if (b < 0)
            {
                verifyAtEof();
            }
            return b;
        }

        @Override
        public int read(final byte[] b, final int off, final int len) throws IOException
        {
            final int n = super.read(b, off, len);
            if (n < 0)
            {
                verifyAtEof();
            }
            return n;
        }

        private void verifyAtEof() throws IOException
        {
            if (verified)
            {
                return;
            }
            verified = true;
            if (expectedSha != null)
            {
                final String actual = HexFormat.of().formatHex(sha.digest());
                if (!expectedSha.equals(actual))
                {
                    throw new IOException(key + " content-sha256 mismatch: expected " + expectedSha + ", got " + actual);
                }
            }
        }

        @Override
        public void close() throws IOException
        {
            IOException err = null;
            try
            {
                super.close();
            }
            catch (final IOException e)
            {
                err = e;
            }
            try
            {
                Files.deleteIfExists(tmpFile);
            }
            catch (final IOException e)
            {
                if (err == null)
                {
                    err = e;
                }
            }
            if (err != null)
            {
                throw err;
            }
        }
    }

    /** The archived event days of a shard in eventSeq order, streamed one event at a time; stops at a gap. */
    static final class ArchivedEvents implements EventSource
    {
        private final ObjectStore store;
        private final Path tmpDir;
        private final ArrayDeque<String> keys = new ArrayDeque<>();
        private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[0]);
        private InputStream currentStream;
        private EventDayFormat.Reader currentReader;
        private String currentKey;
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
                final byte[] e = nextEvent();
                if (e == null)
                {
                    break;
                }
                buffer.wrap(e);
                final long seq = Events.eventSeq(buffer, 0);
                if (seq <= Math.max(skipThrough, lastSeq))
                {
                    continue; // skipped, or already delivered from an overlapping object
                }
                if (seq != lastSeq + 1)
                {
                    closeCurrent();
                    keys.clear(); // a gap in the archive: nothing after it is comparable
                    break;
                }
                lastSeq = seq;
                handler.onEvent(buffer, 0, e.length);
                n++;
            }
            return n;
        }

        private byte[] nextEvent()
        {
            while (true)
            {
                if (currentReader != null)
                {
                    try
                    {
                        final byte[] e = currentReader.next();
                        if (e != null)
                        {
                            return e;
                        }
                        closeCurrent();
                    }
                    catch (final IOException ex)
                    {
                        final String k = currentKey;
                        closeCurrent();
                        throw new IllegalStateException("cannot read " + k, ex);
                    }
                }
                if (keys.isEmpty())
                {
                    return null;
                }
                final String key = keys.poll();
                final Matcher m = EVENTS.matcher(key);
                if (m.matches() && Long.parseLong(m.group(2)) <= Math.max(skipThrough, lastSeq))
                {
                    continue; // nothing new in it
                }
                try
                {
                    currentKey = key;
                    currentStream = open(store, key, tmpDir);
                    currentReader = new EventDayFormat.Reader(currentStream);
                }
                catch (final IOException ex)
                {
                    closeCurrent();
                    throw new IllegalStateException("cannot read " + key, ex);
                }
            }
        }

        private void closeCurrent()
        {
            final InputStream s = currentStream;
            currentStream = null;
            currentReader = null;
            currentKey = null;
            if (s != null)
            {
                try
                {
                    s.close();
                }
                catch (final IOException ignored)
                {
                    // already closed or failing
                }
            }
        }

        @Override
        public long lastEventSeq()
        {
            return lastSeq;
        }

        @Override
        public void close()
        {
            closeCurrent();
            keys.clear();
        }
    }
}
