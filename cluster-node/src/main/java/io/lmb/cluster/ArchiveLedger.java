package io.lmb.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * What the archiver confirmed in the bucket, {@code <memberDir>/archived.log}: append-only text, one
 * {@code \n}-terminated line per confirmed object, fsynced after each append:
 * <pre>
 * events &lt;firstSeq&gt; &lt;lastSeq&gt; &lt;key&gt; &lt;contentSha256&gt;
 * raft &lt;startPosition&gt; &lt;endPosition&gt; &lt;key&gt; &lt;contentSha256&gt;
 * snapshot &lt;logPosition&gt; &lt;key&gt; &lt;contentSha256&gt;
 * </pre>
 * Written only by the archiver (one writer per member dir), read by the member's purges at each attempt. A
 * last line without {@code \n} is an append in progress (or torn by a crash) and is ignored; malformed lines
 * are skipped (WARN once per process and line). A read never throws: an unreadable file is an empty ledger.
 * Event ranges are inclusive, Raft ranges half-open; both are merged into a union.
 */
public final class ArchiveLedger
{
    private static final Logger LOG = LoggerFactory.getLogger(ArchiveLedger.class);
    public static final String FILE_NAME = "archived.log";
    private static final Pattern SHA256 = Pattern.compile("[0-9a-fA-F]{64}");
    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    /** Merged inclusive event ranges {first, last}, ascending, disjoint and not adjacent. */
    private final long[][] events;
    /** Merged half-open Raft ranges {start, end}, ascending, disjoint and not touching. */
    private final long[][] raft;
    private final Set<Long> snapshots;
    private final int lines;
    private final int malformed;

    private ArchiveLedger(final List<long[]> events, final List<long[]> raft, final Set<Long> snapshots,
        final int lines, final int malformed)
    {
        this.events = merge(events, 1);
        this.raft = merge(raft, 0);
        this.snapshots = snapshots;
        this.lines = lines;
        this.malformed = malformed;
    }

    /** Reads {@code <memberDir>/archived.log}; a missing or unreadable file is an empty ledger. */
    public static ArchiveLedger read(final Path memberDir)
    {
        final Path file = memberDir.resolve(FILE_NAME);
        final byte[] bytes;
        try
        {
            bytes = Files.readAllBytes(file);
        }
        catch (final NoSuchFileException e)
        {
            return new ArchiveLedger(List.of(), List.of(), Set.of(), 0, 0);
        }
        catch (final IOException e)
        {
            if (WARNED.add(file + ": " + e))
            {
                LOG.warn("cannot read {} (nothing counts as archived): {}", file, e.toString());
            }
            return new ArchiveLedger(List.of(), List.of(), Set.of(), 0, 0);
        }
        final List<long[]> events = new ArrayList<>();
        final List<long[]> raft = new ArrayList<>();
        final Set<Long> snapshots = new HashSet<>();
        int lines = 0;
        int malformed = 0;
        int from = 0;
        int lineNo = 0;
        for (int i = 0; i < bytes.length; i++)
        {
            if (bytes[i] != '\n')
            {
                continue;
            }
            lineNo++;
            final String line = new String(bytes, from, i - from, StandardCharsets.UTF_8);
            from = i + 1;
            if (parse(line, events, raft, snapshots))
            {
                lines++;
            }
            else
            {
                malformed++;
                if (WARNED.add(file + ":" + lineNo + ":" + line))
                {
                    LOG.warn("{} line {} is malformed and ignored: '{}'", file, lineNo, line);
                }
            }
        }
        return new ArchiveLedger(events, raft, snapshots, lines, malformed);
    }

    private static boolean parse(
        final String line, final List<long[]> events, final List<long[]> raft, final Set<Long> snapshots)
    {
        final String[] t = line.split(" ", -1);
        try
        {
            switch (t[0])
            {
                case "events":
                    if (t.length == 5 && valid(t[3], t[4]))
                    {
                        final long first = Long.parseLong(t[1]);
                        final long last = Long.parseLong(t[2]);
                        if (first >= 0 && last >= first)
                        {
                            events.add(new long[]{ first, last });
                            return true;
                        }
                    }
                    return false;
                case "raft":
                    if (t.length == 5 && valid(t[3], t[4]))
                    {
                        final long start = Long.parseLong(t[1]);
                        final long end = Long.parseLong(t[2]);
                        if (start >= 0 && end >= start)
                        {
                            raft.add(new long[]{ start, end });
                            return true;
                        }
                    }
                    return false;
                case "snapshot":
                    if (t.length == 4 && valid(t[2], t[3]))
                    {
                        final long position = Long.parseLong(t[1]);
                        if (position >= 0)
                        {
                            snapshots.add(position);
                            return true;
                        }
                    }
                    return false;
                default:
                    return false;
            }
        }
        catch (final NumberFormatException e)
        {
            return false;
        }
    }

    private static boolean valid(final String key, final String sha)
    {
        return !key.isEmpty() && SHA256.matcher(sha).matches();
    }

    /** Sorts and merges ranges; {@code gap} = 1 joins adjacent inclusive ranges, 0 touching half-open ones. */
    private static long[][] merge(final List<long[]> ranges, final long gap)
    {
        final List<long[]> sorted = new ArrayList<>(ranges);
        sorted.sort(Comparator.comparingLong(r -> r[0]));
        final List<long[]> out = new ArrayList<>();
        for (final long[] r : sorted)
        {
            final long[] lastRange = out.isEmpty() ? null : out.get(out.size() - 1);
            if (lastRange != null && r[0] <= lastRange[1] + gap)
            {
                lastRange[1] = Math.max(lastRange[1], r[1]);
            }
            else
            {
                out.add(new long[]{ r[0], r[1] });
            }
        }
        return out.toArray(new long[0][]);
    }

    /** True if every eventSeq in [first, last] is archived (union of ranges); an empty range is covered. */
    public boolean eventsCovered(final long first, final long last)
    {
        if (last < first)
        {
            return true;
        }
        for (final long[] r : events)
        {
            if (r[0] <= first && first <= r[1])
            {
                return last <= r[1];
            }
        }
        return false;
    }

    /** Largest P such that [fromPosition, P) is archived contiguously; fromPosition if none. */
    public long raftCoveredUpTo(final long fromPosition)
    {
        for (final long[] r : raft)
        {
            if (r[0] <= fromPosition && fromPosition < r[1])
            {
                return r[1];
            }
        }
        return fromPosition;
    }

    /** True if the day snapshot at this log position (service and consensus-module recordings) is archived. */
    public boolean snapshotArchived(final long logPosition)
    {
        return snapshots.contains(logPosition);
    }

    /** Well-formed complete lines read. */
    public int lines()
    {
        return lines;
    }

    /** Complete lines skipped as malformed. */
    public int malformedLines()
    {
        return malformed;
    }

    /** Appends {@code events <firstSeq> <lastSeq> <key> <sha256>} (archiver only). */
    public static void appendEvents(
        final Path memberDir, final long firstSeq, final long lastSeq, final String key, final String contentSha256)
    {
        append(memberDir, "events " + firstSeq + " " + lastSeq, key, contentSha256);
    }

    /** Appends {@code raft <startPosition> <endPosition> <key> <sha256>} (archiver only). */
    public static void appendRaft(
        final Path memberDir, final long startPosition, final long endPosition, final String key, final String contentSha256)
    {
        append(memberDir, "raft " + startPosition + " " + endPosition, key, contentSha256);
    }

    /** Appends {@code snapshot <logPosition> <key> <sha256>} (archiver only). */
    public static void appendSnapshot(
        final Path memberDir, final long logPosition, final String key, final String contentSha256)
    {
        append(memberDir, "snapshot " + logPosition, key, contentSha256);
    }

    /**
     * Appends one line and fsyncs. A torn last line (a crash mid-append) is terminated first so that it stays
     * one malformed line instead of corrupting the new one.
     */
    private static void append(final Path memberDir, final String head, final String key, final String sha)
    {
        if (key.isEmpty() || key.chars().anyMatch(Character::isWhitespace) || !SHA256.matcher(sha).matches())
        {
            throw new IllegalArgumentException("bad ledger key or sha256: '" + key + "' '" + sha + "'");
        }
        final Path file = memberDir.resolve(FILE_NAME);
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.READ))
        {
            final long size = ch.size();
            String line = head + " " + key + " " + sha + "\n";
            if (size > 0)
            {
                final ByteBuffer lastByte = ByteBuffer.allocate(1);
                ch.read(lastByte, size - 1);
                if (lastByte.get(0) != '\n')
                {
                    line = "\n" + line;
                }
            }
            final ByteBuffer b = ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8));
            long at = size;
            while (b.hasRemaining())
            {
                at += ch.write(b, at);
            }
            ch.force(true);
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException("cannot append to " + file, e);
        }
    }
}
