package io.lmb.archiver;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Uncompressed content of the {@code raftlog/} objects (little endian; the archiver gzips it).
 *
 * <p>Raft log range ({@code LMBRL001}): magic, shardId i32, tradingDate i32, startPosition i64, endPosition i64,
 * termCount i32, termCount x (leadershipTermId i64, termBaseLogPosition i64); then one record per log entry
 * (reassembled cluster message, padding and frame headers dropped) {@code [endPosition i64][length i32][bytes]}
 * up to the end. {@code endPosition} is the log position after the entry, as Aeron gives it to the service:
 * {@code new RaftLogDecoder(handler).decode(buffer, 0, length, endPosition)} replays it.
 *
 * <p>Day snapshot ({@code LMBSN001}): magic, shardId i32, tradingDate i32, logPosition i64, leadershipTermId i64,
 * sectionCount i32; per section (consensus module, serviceId -1, first; then the services): serviceId i32, then the
 * recording's messages {@code [length i32][bytes]}, ended by a length of -1.
 */
public final class RaftLogFormat
{
    public static final byte[] RANGE_MAGIC = "LMBRL001".getBytes(StandardCharsets.US_ASCII);
    public static final byte[] SNAPSHOT_MAGIC = "LMBSN001".getBytes(StandardCharsets.US_ASCII);
    public static final int MAX_RECORD_BYTES = 16 * 1024 * 1024;
    private static final int MAX_TERMS = 1_000_000;
    private static final int MAX_SECTIONS = 1024;

    @FunctionalInterface
    public interface EntryConsumer
    {
        void onEntry(long endPosition, byte[] message) throws IOException;
    }

    private RaftLogFormat()
    {
    }

    /** A leadership term named in a range header. */
    public record TermBase(long leadershipTermId, long termBaseLogPosition)
    {
    }

    public record RangeHeader(int shardId, int tradingDate, long startPosition, long endPosition, List<TermBase> terms)
    {
    }

    /** One log entry: the message bytes and the log position after it. */
    public record Entry(long endPosition, byte[] message)
    {
    }

    public record SnapshotHeader(int shardId, int tradingDate, long logPosition, long leadershipTermId, int sections)
    {
    }

    /** One snapshot recording, as its messages. */
    public record Section(int serviceId, List<byte[]> messages)
    {
    }

    public static void writeRangeHeader(final OutputStream out, final RangeHeader h) throws IOException
    {
        final ByteBuffer b = ByteBuffer.allocate(8 + 4 + 4 + 8 + 8 + 4 + 16 * h.terms().size()).order(ByteOrder.LITTLE_ENDIAN);
        b.put(RANGE_MAGIC).putInt(h.shardId()).putInt(h.tradingDate()).putLong(h.startPosition()).putLong(h.endPosition());
        b.putInt(h.terms().size());
        for (final TermBase t : h.terms())
        {
            b.putLong(t.leadershipTermId()).putLong(t.termBaseLogPosition());
        }
        out.write(b.array());
    }

    public static void writeSnapshotHeader(final OutputStream out, final SnapshotHeader h) throws IOException
    {
        final ByteBuffer b = ByteBuffer.allocate(8 + 4 + 4 + 8 + 8 + 4).order(ByteOrder.LITTLE_ENDIAN);
        b.put(SNAPSHOT_MAGIC).putInt(h.shardId()).putInt(h.tradingDate()).putLong(h.logPosition())
            .putLong(h.leadershipTermId()).putInt(h.sections());
        out.write(b.array());
    }

    static byte[] le(final long v)
    {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array();
    }

    static byte[] le(final int v)
    {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(v).array();
    }

    /** Reads a range object's uncompressed content into a list. */
    public static RangeHeader readRange(final InputStream in, final List<Entry> entries) throws IOException
    {
        return readRange(in, (position, message) -> entries.add(new Entry(position, message)));
    }

    /** Streams a range object's uncompressed content one entry at a time. */
    public static RangeHeader readRange(final InputStream in, final EntryConsumer consumer) throws IOException
    {
        final DataInputStream d = new DataInputStream(in);
        magic(d, RANGE_MAGIC);
        final int shard = i32(d);
        final int date = i32(d);
        final long start = i64(d);
        final long end = i64(d);
        final int n = i32(d);
        if (n < 0 || n > MAX_TERMS)
        {
            throw new IOException("bad term count " + n);
        }
        final List<TermBase> terms = new ArrayList<>(n);
        for (int i = 0; i < n; i++)
        {
            terms.add(new TermBase(i64(d), i64(d)));
        }
        final byte[] posRest = new byte[7];
        while (true)
        {
            final int b0 = d.read();
            if (b0 < 0)
            {
                break;
            }
            try
            {
                d.readFully(posRest);
            }
            catch (final EOFException eof)
            {
                throw new IOException("truncated raft entry position", eof);
            }
            final long position = (b0 & 0xFFL) |
                ((posRest[0] & 0xFFL) << 8) |
                ((posRest[1] & 0xFFL) << 16) |
                ((posRest[2] & 0xFFL) << 24) |
                ((posRest[3] & 0xFFL) << 32) |
                ((posRest[4] & 0xFFL) << 40) |
                ((posRest[5] & 0xFFL) << 48) |
                ((posRest[6] & 0xFFL) << 56);
            final int len = i32(d);
            if (len < 0 || len > MAX_RECORD_BYTES)
            {
                throw new IOException("bad raft entry length " + len);
            }
            final byte[] message = new byte[len];
            d.readFully(message);
            consumer.onEntry(position, message);
        }
        return new RangeHeader(shard, date, start, end, terms);
    }

    /** Reads a snapshot object's uncompressed content. */
    public static SnapshotHeader readSnapshot(final InputStream in, final List<Section> sections) throws IOException
    {
        final DataInputStream d = new DataInputStream(in);
        magic(d, SNAPSHOT_MAGIC);
        final SnapshotHeader h = new SnapshotHeader(i32(d), i32(d), i64(d), i64(d), i32(d));
        if (h.sections() < 0 || h.sections() > MAX_SECTIONS)
        {
            throw new IOException("bad snapshot section count " + h.sections());
        }
        for (int s = 0; s < h.sections(); s++)
        {
            final int serviceId = i32(d);
            final List<byte[]> messages = new ArrayList<>();
            for (int len = i32(d); len != -1; len = i32(d))
            {
                if (len < 0 || len > MAX_RECORD_BYTES)
                {
                    throw new IOException("bad snapshot message length " + len);
                }
                final byte[] m = new byte[len];
                d.readFully(m);
                messages.add(m);
            }
            sections.add(new Section(serviceId, messages));
        }
        return h;
    }

    private static void magic(final DataInputStream d, final byte[] expected) throws IOException
    {
        final byte[] m = new byte[8];
        d.readFully(m);
        if (!Arrays.equals(m, expected))
        {
            throw new IOException("not a " + new String(expected, StandardCharsets.US_ASCII) + " object");
        }
    }

    private static int i32(final DataInputStream d) throws IOException
    {
        return Integer.reverseBytes(d.readInt());
    }

    private static long i64(final DataInputStream d) throws IOException
    {
        return Long.reverseBytes(d.readLong());
    }
}
