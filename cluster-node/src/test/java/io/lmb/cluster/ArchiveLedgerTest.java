package io.lmb.cluster;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@code <memberDir>/archived.log}: union and contiguity, torn and malformed lines, append and re-read. */
class ArchiveLedgerTest
{
    private static final String SHA = "ab".repeat(32);

    @TempDir
    Path dir;

    private void write(final String text) throws IOException
    {
        Files.writeString(dir.resolve(ArchiveLedger.FILE_NAME), text, StandardCharsets.UTF_8);
    }

    @Test
    void missingFileIsEmpty()
    {
        final ArchiveLedger l = ArchiveLedger.read(dir);
        assertEquals(0, l.lines());
        assertFalse(l.eventsCovered(1, 1));
        assertEquals(0, l.raftCoveredUpTo(0));
        assertEquals(77, l.raftCoveredUpTo(77));
        assertFalse(l.snapshotArchived(0));
        assertTrue(l.eventsCovered(5, 4), "an empty range is covered");
    }

    @Test
    void eventRangesAreAUnion() throws IOException
    {
        write("events 11 20 k2 " + SHA + "\n" +
            "events 1 10 k1 " + SHA + "\n" +
            "events 15 25 k3 " + SHA + "\n" +
            "events 30 40 k4 " + SHA + "\n");
        final ArchiveLedger l = ArchiveLedger.read(dir);
        assertEquals(4, l.lines());
        assertTrue(l.eventsCovered(1, 25), "adjacent and overlapping ranges merge");
        assertTrue(l.eventsCovered(5, 12));
        assertTrue(l.eventsCovered(30, 40));
        assertFalse(l.eventsCovered(20, 30), "26..29 missing");
        assertFalse(l.eventsCovered(26, 26));
        assertFalse(l.eventsCovered(35, 41));
        assertFalse(l.eventsCovered(0, 5));
    }

    @Test
    void raftCoverageIsContiguousFromTheStart() throws IOException
    {
        write("raft 0 1000 r1 " + SHA + "\n" +
            "raft 1000 2500 r2 " + SHA + "\n" +
            "raft 3000 4000 r4 " + SHA + "\n" +
            "snapshot 1000 s1 " + SHA + "\n" +
            "snapshot 2500 s2 " + SHA + "\n");
        final ArchiveLedger l = ArchiveLedger.read(dir);
        assertEquals(2500, l.raftCoveredUpTo(0), "touching half-open ranges join");
        assertEquals(2500, l.raftCoveredUpTo(1700));
        assertEquals(2500, l.raftCoveredUpTo(2500), "the gap stops coverage");
        assertEquals(2700, l.raftCoveredUpTo(2700));
        assertEquals(4000, l.raftCoveredUpTo(3000));
        assertEquals(4000, l.raftCoveredUpTo(4000));
        assertTrue(l.snapshotArchived(1000));
        assertTrue(l.snapshotArchived(2500));
        assertFalse(l.snapshotArchived(3000));
    }

    @Test
    void tornLastLineAndMalformedLinesAreSkipped() throws IOException
    {
        write("events 1 10 k1 " + SHA + "\n" +
            "garbage\n" +
            "events 20 10 bad " + SHA + "\n" +
            "events x 12 bad " + SHA + "\n" +
            "events 11 12 bad nothex\n" +
            "raft 5 1 bad " + SHA + "\n" +
            "snapshot 7 k\n" +
            "\n" +
            "events 11 20 k2 " + SHA.substring(0, 20));
        final ArchiveLedger l = ArchiveLedger.read(dir);
        assertEquals(1, l.lines());
        assertEquals(7, l.malformedLines());
        assertTrue(l.eventsCovered(1, 10));
        assertFalse(l.eventsCovered(11, 11), "a last line without newline is not complete yet");
        assertFalse(l.snapshotArchived(7));
        assertEquals(5, l.raftCoveredUpTo(5));
    }

    @Test
    void appendIsReadBackAndRepairsATornLine() throws IOException
    {
        ArchiveLedger.appendEvents(dir, 1, 10, "events/shard-0/20260105/1-10.events.gz", SHA);
        assertTrue(ArchiveLedger.read(dir).eventsCovered(1, 10));
        // a crash mid-append leaves a torn line; the next append terminates it first
        Files.writeString(dir.resolve(ArchiveLedger.FILE_NAME), "raft 0 9", StandardOpenOption.APPEND);
        assertEquals(1, ArchiveLedger.read(dir).lines());
        ArchiveLedger.appendRaft(dir, 0, 4096, "raftlog/shard-0/20260105/0-4096.raft.gz", SHA);
        ArchiveLedger.appendSnapshot(dir, 4096, "raftlog/shard-0/20260105/snapshot-4096.gz", SHA);
        final ArchiveLedger l = ArchiveLedger.read(dir);
        assertEquals(3, l.lines());
        assertEquals(1, l.malformedLines(), "the torn line stays one malformed line");
        assertEquals(4096, l.raftCoveredUpTo(0));
        assertTrue(l.snapshotArchived(4096));
        assertTrue(Files.readString(dir.resolve(ArchiveLedger.FILE_NAME)).endsWith("\n"));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendSnapshot(dir, 1, "a b", SHA));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendSnapshot(dir, 1, "k", "zz"));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendEvents(dir, 10, 5, "k", SHA));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendEvents(dir, -1, 5, "k", SHA));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendRaft(dir, 10, 10, "k", SHA));
        assertThrows(IllegalArgumentException.class, () -> ArchiveLedger.appendSnapshot(dir, -1, "k", SHA));
        assertEquals(20260105, l.lastArchivedDate());
    }

    @Test
    void cacheReloadsOnAppend()
    {
        final ArchiveLedger.Cache cache = new ArchiveLedger.Cache(dir);
        assertEquals(0, cache.read().lines());
        ArchiveLedger.appendEvents(dir, 1, 10, "events/shard-0/20260105/1-10.events.gz", SHA);
        final ArchiveLedger first = cache.read();
        assertEquals(1, first.lines());
        assertEquals(20260105, first.lastArchivedDate());
        assertTrue(first == cache.read(), "unchanged file returns cached instance");
        ArchiveLedger.appendEvents(dir, 11, 20, "events/shard-0/20260106/11-20.events.gz", SHA);
        final ArchiveLedger second = cache.read();
        assertEquals(2, second.lines());
        assertEquals(20260106, second.lastArchivedDate());
    }
}
