package io.lmb.archiver;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Uncompressed content of an {@code events/shard-S/<date>/<first>-<last>.events.gz} object, little endian:
 * {@code "LMBEV001"}, shardId i32, tradingDate i32, firstSeq i64, lastSeq i64, then per event
 * {@code [length i32][event bytes as served on the event stream]}, eventSeq first..last, contiguous.
 */
public final class EventDayFormat
{
    public static final byte[] MAGIC = "LMBEV001".getBytes(StandardCharsets.US_ASCII);
    public static final int HEADER_LENGTH = 8 + 4 + 4 + 8 + 8;

    /** Header fields. */
    public record Header(int shardId, int tradingDate, long firstSeq, long lastSeq)
    {
    }

    private EventDayFormat()
    {
    }

    public static void writeHeader(final OutputStream out, final Header h) throws IOException
    {
        final ByteBuffer b = ByteBuffer.allocate(HEADER_LENGTH).order(ByteOrder.LITTLE_ENDIAN);
        b.put(MAGIC).putInt(h.shardId()).putInt(h.tradingDate()).putLong(h.firstSeq()).putLong(h.lastSeq());
        out.write(b.array());
    }

    /** Writes {@code [length i32 LE]} then the bytes. */
    public static void writeEvent(final OutputStream out, final byte[] bytes, final int length) throws IOException
    {
        out.write(length & 0xFF);
        out.write((length >>> 8) & 0xFF);
        out.write((length >>> 16) & 0xFF);
        out.write((length >>> 24) & 0xFF);
        out.write(bytes, 0, length);
    }

    /** Sequential reader over uncompressed content. */
    public static final class Reader
    {
        private final DataInputStream in;
        private final Header header;
        private byte[] event = new byte[0];

        public Reader(final InputStream in) throws IOException
        {
            this.in = new DataInputStream(in);
            final byte[] h = new byte[HEADER_LENGTH];
            this.in.readFully(h);
            if (!Arrays.equals(Arrays.copyOf(h, 8), MAGIC))
            {
                throw new IOException("not an LMBEV001 event object");
            }
            final ByteBuffer b = ByteBuffer.wrap(h, 8, HEADER_LENGTH - 8).order(ByteOrder.LITTLE_ENDIAN);
            header = new Header(b.getInt(), b.getInt(), b.getLong(), b.getLong());
        }

        public Header header()
        {
            return header;
        }

        /** The next event's bytes (a copy), or null at the end. */
        public byte[] next() throws IOException
        {
            final int b0 = in.read();
            if (b0 < 0)
            {
                return null;
            }
            final byte[] rest = new byte[3];
            try
            {
                in.readFully(rest);
            }
            catch (final EOFException e)
            {
                throw new IOException("truncated event length", e);
            }
            final int length = b0 | (rest[0] & 0xFF) << 8 | (rest[1] & 0xFF) << 16 | (rest[2] & 0xFF) << 24;
            if (length < 0 || length > 16 * 1024 * 1024)
            {
                throw new IOException("bad event length " + length);
            }
            event = new byte[length];
            in.readFully(event);
            return event;
        }
    }
}
