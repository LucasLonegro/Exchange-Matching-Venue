package io.lmb.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/**
 * The member's list of day snapshots, {@code <memberDir>/day-snapshots.txt}: one line per snapshot that was
 * the first at or after a day roll, {@code <snapshotLogPosition> <tradingDate> <rollLogPosition>}. Written by
 * {@link ShardClusteredService} when it takes the snapshot (fsynced), read by {@link LogPurger}. A line is only a
 * candidate: the purger uses it only if the recording log holds valid snapshots at that position whose
 * recordings exist. Replayed snapshots may repeat a line; readers dedupe by position.
 */
final class DaySnapshots
{
    private static final Logger LOG = LoggerFactory.getLogger(DaySnapshots.class);
    static final String FILE_NAME = "day-snapshots.txt";

    record Entry(long snapshotPosition, int tradingDate, long rollPosition)
    {
    }

    private DaySnapshots()
    {
    }

    static void append(final File file, final Entry e)
    {
        final byte[] line = (e.snapshotPosition() + " " + e.tradingDate() + " " + e.rollPosition() + "\n")
            .getBytes(StandardCharsets.US_ASCII);
        try (FileChannel ch = FileChannel.open(file.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.APPEND))
        {
            final ByteBuffer b = ByteBuffer.wrap(line);
            while (b.hasRemaining())
            {
                ch.write(b);
            }
            ch.force(true);
        }
        catch (final IOException ex)
        {
            // never fail the snapshot over this: the purge just keeps more log
            LOG.error("cannot record day snapshot {} in {}: {}", e, file, ex.toString());
        }
    }

    /** Entries ordered by snapshot position, deduped; a torn last line is ignored. */
    static List<Entry> read(final File file)
    {
        if (!file.isFile())
        {
            return List.of();
        }
        final List<String> lines;
        try
        {
            lines = Files.readAllLines(file.toPath(), StandardCharsets.US_ASCII);
        }
        catch (final IOException ex)
        {
            throw new UncheckedIOException(ex);
        }
        final TreeMap<Long, Entry> byPosition = new TreeMap<>();
        for (final String line : lines)
        {
            final String[] f = line.trim().split(" ");
            if (f.length != 3)
            {
                continue;
            }
            try
            {
                final Entry e = new Entry(Long.parseLong(f[0]), Integer.parseInt(f[1]), Long.parseLong(f[2]));
                byPosition.put(e.snapshotPosition(), e);
            }
            catch (final NumberFormatException ignore)
            {
                // torn line
            }
        }
        return new ArrayList<>(byPosition.values());
    }
}
