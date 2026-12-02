package io.lmb.posttrade.surveillance;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.function.Supplier;
import java.util.zip.GZIPOutputStream;

/**
 * Local surveillance output: one JSON record per line, appended to the current day file
 * {@code <stem>-<yyyymmdd>.jsonl} next to the configured {@code <stem>.jsonl} ({@code 00000000} before the first
 * DayRolled). At the first DayRolled to a date later than the current file's, the current file is flushed and
 * fsynced and the next one is created as {@code .tmp} holding one
 * {@code {"shard":S,"eventSeq":N,"type":"DayFile","tradingDate":D}} line per shard (its cursor: the last eventSeq
 * seen, records or not), fsynced, then renamed. DayFile lines are cursor markers, not events. Records of a lagging
 * shard go into the newest file.
 *
 * <p>The newest file is its own cursor: on open a leftover {@code .tmp} is deleted, a torn last line (a crash
 * mid-write) is truncated and the resume point per shard is the largest eventSeq in that file (its DayFile lines
 * give the floor), so every record is written exactly once and a restart reads one day only. Flush = write + fsync.
 */
public final class JsonLinesOutput implements SurveillanceOutput
{
    private static final Logger LOG = LoggerFactory.getLogger(JsonLinesOutput.class);
    private static final String SHARD = "{\"shard\":";
    private static final String SEQ = ",\"eventSeq\":";
    private static final String EXT = ".jsonl";
    private static final String GZ = ".jsonl.gz";
    private static final String TMP = ".tmp";
    private static final DateTimeFormatter YYYYMMDD = DateTimeFormatter.ofPattern("yyyyMMdd");

    private final Path dir;
    private final String stem;
    private final int gzipDays;
    private final int keepDays;
    private final Supplier<LocalDate> todaySupplier;
    private Path current;
    private int currentDate;
    private long[] lastSeen;
    private FileOutputStream fos;
    private BufferedOutputStream out;

    /** {@code file} = {@code <dir>/<stem>.jsonl}; the day files are {@code <dir>/<stem>-<yyyymmdd>.jsonl}. */
    public JsonLinesOutput(final Path file)
    {
        this(file, 0, 0, LocalDate::now);
    }

    /** Enables optional in-process gzip ({@code gzipDays > 0}) and deletion ({@code keepDays > 0}) of closed files. */
    public JsonLinesOutput(final Path file, final int gzipDays, final int keepDays)
    {
        this(file, gzipDays, keepDays, LocalDate::now);
    }

    JsonLinesOutput(final Path file, final int gzipDays, final int keepDays, final Supplier<LocalDate> todaySupplier)
    {
        final Path f = file.toAbsolutePath();
        final String name = f.getFileName().toString();
        this.dir = f.getParent();
        this.stem = name.endsWith(EXT) ? name.substring(0, name.length() - EXT.length()) : name;
        this.gzipDays = gzipDays;
        this.keepDays = keepDays;
        this.todaySupplier = todaySupplier;
    }

    /** The day file of {@code tradingDate} for the configured {@code <stem>.jsonl}. */
    public static Path dayFile(final Path file, final int tradingDate)
    {
        final String name = file.getFileName().toString();
        final String stem = name.endsWith(EXT) ? name.substring(0, name.length() - EXT.length()) : name;
        return file.resolveSibling(String.format("%s-%08d%s", stem, tradingDate, EXT));
    }

    /** The file being appended to (null while closed). */
    public Path currentFile()
    {
        return out == null ? null : current;
    }

    @Override
    public long[] open(final int shardCount) throws IOException
    {
        Files.createDirectories(dir);
        currentDate = -1;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, stem + "-*"))
        {
            for (final Path p : ds)
            {
                final String name = p.getFileName().toString();
                if (name.endsWith(EXT + TMP) || name.endsWith(GZ + TMP))
                {
                    LOG.warn("surveillance: deleting {} (incomplete operation)", p);
                    Files.delete(p);
                    continue;
                }
                final int date = dateOf(name);
                if (date > currentDate)
                {
                    currentDate = date;
                }
            }
        }
        final long[] cursor = new long[shardCount];
        if (currentDate < 0)
        {
            currentDate = 0;
            current = dir.resolve(dayName(0));
        }
        else
        {
            current = dir.resolve(dayName(currentDate));
            truncateTornLine(current);
            scan(current, cursor);
        }
        lastSeen = cursor.clone();
        fos = new FileOutputStream(current.toFile(), true);
        out = new BufferedOutputStream(fos, 1 << 16);
        prune();
        return cursor;
    }

    private String dayName(final int date)
    {
        return String.format("%s-%08d%s", stem, date, EXT);
    }

    /** yyyymmdd of {@code <stem>-<yyyymmdd><suffix>}, -1 for any other name. */
    private int dateOf(final String name, final String suffix)
    {
        final int start = stem.length() + 1;
        if (name.length() != start + 8 + suffix.length() || !name.startsWith(stem + "-") || !name.endsWith(suffix))
        {
            return -1;
        }
        for (int i = start; i < start + 8; i++)
        {
            if (!Character.isDigit(name.charAt(i)))
            {
                return -1;
            }
        }
        return Integer.parseInt(name, start, start + 8, 10);
    }

    private int dateOf(final String name)
    {
        return dateOf(name, EXT);
    }

    private static void scan(final Path file, final long[] cursor) throws IOException
    {
        long lines = 0;
        try (BufferedReader r = new BufferedReader(
            new InputStreamReader(Files.newInputStream(file), StandardCharsets.US_ASCII), 1 << 16))
        {
            String line;
            while ((line = r.readLine()) != null)
            {
                lines++;
                final int shardEnd = line.indexOf(',', SHARD.length());
                final int seqEnd = line.indexOf(',', shardEnd + SEQ.length());
                if (!line.startsWith(SHARD) || shardEnd < 0 || seqEnd < 0 || !line.startsWith(SEQ, shardEnd))
                {
                    throw new IOException(file + ": malformed record at line " + lines);
                }
                final int s = Integer.parseInt(line, SHARD.length(), shardEnd, 10);
                final long seq = Long.parseLong(line, shardEnd + SEQ.length(), seqEnd, 10);
                if (s < cursor.length && seq > cursor[s])
                {
                    cursor[s] = seq;
                }
            }
        }
        LOG.info("surveillance file {}: {} lines, resuming after {}", file, lines, Arrays.toString(cursor));
    }

    private static void truncateTornLine(final Path file) throws IOException
    {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            final long size = ch.size();
            final ByteBuffer buf = ByteBuffer.allocate(4096);
            long end = size;
            long keep = 0;
            search:
            while (end > 0)
            {
                final long start = Math.max(0, end - buf.capacity());
                buf.clear().limit((int)(end - start));
                while (buf.hasRemaining() && ch.read(buf, start + buf.position()) >= 0)
                {
                    // fill
                }
                for (int i = (int)(end - start) - 1; i >= 0; i--)
                {
                    if (buf.get(i) == '\n')
                    {
                        keep = start + i + 1;
                        break search;
                    }
                }
                end = start;
            }
            if (keep < size)
            {
                LOG.warn("surveillance file {}: truncating a torn last record ({} bytes)", file, size - keep);
                ch.truncate(keep);
                ch.force(true);
            }
        }
    }

    @Override
    public void write(final int shardId, final long eventSeq, final CharSequence json) throws IOException
    {
        for (int i = 0, n = json.length(); i < n; i++)
        {
            out.write(json.charAt(i));
        }
        out.write('\n');
        seen(shardId, eventSeq);
    }

    @Override
    public void skip(final int shardId, final long eventSeq)
    {
        seen(shardId, eventSeq);
    }

    private void seen(final int shardId, final long eventSeq)
    {
        if (eventSeq > lastSeen[shardId])
        {
            lastSeen[shardId] = eventSeq;
        }
    }

    @Override
    public void dayRolled(final int shardId, final long eventSeq, final int tradingDate) throws IOException
    {
        seen(shardId, eventSeq);
        if (tradingDate > currentDate)
        {
            switchTo(tradingDate);
        }
    }

    private void switchTo(final int date) throws IOException
    {
        flush();
        final Path next = dir.resolve(dayName(date));
        final Path tmp = dir.resolve(dayName(date) + TMP);
        final StringBuilder sb = new StringBuilder(64 * lastSeen.length);
        for (int s = 0; s < lastSeen.length; s++)
        {
            sb.append(SHARD).append(s).append(SEQ).append(lastSeen[s])
                .append(",\"type\":\"DayFile\",\"tradingDate\":").append(date).append("}\n");
        }
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE))
        {
            final ByteBuffer b = ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.US_ASCII));
            while (b.hasRemaining())
            {
                ch.write(b);
            }
            ch.force(true);
        }
        Files.move(tmp, next, StandardCopyOption.ATOMIC_MOVE);
        try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ))
        {
            d.force(true);
        }
        fos.close();
        fos = new FileOutputStream(next.toFile(), true);
        out = new BufferedOutputStream(fos, 1 << 16);
        LOG.info("surveillance: day {} starts file {} (cursors {})", date, next, Arrays.toString(lastSeen));
        current = next;
        currentDate = date;
        prune();
    }

    private void prune()
    {
        if (gzipDays <= 0 && keepDays <= 0)
        {
            return;
        }
        final LocalDate today = todaySupplier.get();
        if (gzipDays > 0)
        {
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, stem + "-*" + EXT))
            {
                for (final Path p : ds)
                {
                    final String name = p.getFileName().toString();
                    final int date = dateOf(name, EXT);
                    if (date < 0 || date == currentDate || p.equals(current))
                    {
                        continue;
                    }
                    if (ageDays(date, today) > gzipDays)
                    {
                        gzipFile(p);
                    }
                }
            }
            catch (final IOException e)
            {
                LOG.warn("surveillance: prune gzip pass failed in {}", dir, e);
            }
        }
        if (keepDays > 0)
        {
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, stem + "-*" + GZ))
            {
                for (final Path p : ds)
                {
                    final int date = dateOf(p.getFileName().toString(), GZ);
                    if (date >= 0 && ageDays(date, today) > keepDays)
                    {
                        Files.deleteIfExists(p);
                        LOG.info("surveillance: deleted expired archive {}", p.getFileName());
                    }
                }
            }
            catch (final IOException e)
            {
                LOG.warn("surveillance: prune delete pass failed in {}", dir, e);
            }
        }
    }

    private void gzipFile(final Path src) throws IOException
    {
        final Path dst = src.resolveSibling(src.getFileName().toString() + ".gz");
        final Path tmp = src.resolveSibling(src.getFileName().toString() + ".gz" + TMP);
        try
        {
            try (InputStream in = Files.newInputStream(src);
                 FileOutputStream gzFos = new FileOutputStream(tmp.toFile());
                 GZIPOutputStream gz = new GZIPOutputStream(new BufferedOutputStream(gzFos, 1 << 16)))
            {
                in.transferTo(gz);
                gz.finish();
                gz.flush();
                gzFos.getChannel().force(true);
            }
            Files.move(tmp, dst, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            Files.deleteIfExists(src);
            LOG.info("surveillance: compressed closed day file {}", dst.getFileName());
        }
        finally
        {
            Files.deleteIfExists(tmp);
        }
    }

    private static long ageDays(final int date, final LocalDate today)
    {
        if (date == 0)
        {
            return Long.MAX_VALUE;
        }
        try
        {
            return ChronoUnit.DAYS.between(LocalDate.parse(String.format("%08d", date), YYYYMMDD), today);
        }
        catch (final DateTimeParseException e)
        {
            return -1;
        }
    }

    @Override
    public void flush() throws IOException
    {
        out.flush();
        fos.getChannel().force(false);
    }

    @Override
    public void close(final boolean clean)
    {
        if (out == null)
        {
            return;
        }
        try
        {
            flush(); // complete lines only (a torn one is truncated at the next open), so always safe to keep
        }
        catch (final IOException e)
        {
            LOG.warn("surveillance file {}: final flush failed", current, e);
        }
        try
        {
            fos.close();
        }
        catch (final IOException e)
        {
            LOG.warn("surveillance file {}: close failed", current, e);
        }
        out = null;
        fos = null;
    }
}
