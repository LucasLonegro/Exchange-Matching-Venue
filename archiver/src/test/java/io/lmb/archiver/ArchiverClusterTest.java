package io.lmb.archiver;

import io.lmb.api.EventStreamClient;
import io.lmb.cluster.ArchiveLedger;
import io.lmb.common.Events;
import io.lmb.objectstore.FileObjectStore;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.ObjectStores;
import io.lmb.objectstore.PutOutcome;
import io.lmb.replayer.EventFiles;
import org.agrona.IoUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A three-member shard with day rolls, a follower restarted mid-day, event retention of one day behind the purge
 * gate, and the archiver over the three member directories with a {@link FileObjectStore}.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
final class ArchiverClusterTest
{
    private static final int DAY1 = 20260102;
    private static final int DAY2 = 20260105;
    private static final int DAY3 = 20260106;

    private ArchiverShard shard;
    private File storeDir;
    private Path tmpDir;
    private int restarted;
    /** Day starts D1, D2, D3. */
    private final long[] d = new long[4];
    private FlakyStore store;
    /** Events 1..D3 as served by the event stream (index i holds eventSeq i + 1). */
    private List<byte[]> streamedThroughD3;
    private final ArchiverMetrics metrics = new ArchiverMetrics();
    private Archiver archiver;

    @BeforeAll
    void startShard()
    {
        shard = new ArchiverShard("archiver", 3, 33400);
        for (int m = 0; m < 3; m++)
        {
            shard.start(m);
        }
        final int leader = shard.awaitLeader();
        shard.send("SymbolDefinition correlationId=1 symbolId=1 ticker=ACME tickSize=1 lotSize=1 referencePrice=10000 " +
            "maxOrderQty=100000 priceBandBps=1000 initialState=CONTINUOUS");
        shard.send("RiskLimitUpdate correlationId=2 firmId=1 creditBudget=1000000000000 maxPositionPerSymbol=1000000 enabled=TRUE");
        shard.send("RiskLimitUpdate correlationId=3 firmId=2 creditBudget=1000000000000 maxPositionPerSymbol=1000000 enabled=TRUE");
        shard.orders(100, 10);
        shard.send("DayRollover correlationId=10 tradingDate=" + DAY1);
        shard.orders(200, 10);
        shard.awaitApplied();
        // a follower restarts in the middle of DAY1: two recordings in that day
        restarted = (leader + 1) % 3;
        shard.stop(restarted);
        shard.start(restarted);
        shard.send("SymbolStateCommand correlationId=11 symbolId=1 targetState=CONTINUOUS");
        shard.orders(300, 10);
        shard.send("DayRollover correlationId=12 tradingDate=" + DAY2);
        shard.orders(400, 10);
        shard.send("DayRollover correlationId=13 tradingDate=" + DAY3);
        shard.orders(500, 6); // the live day
        shard.awaitApplied();
        for (int m = 0; m < 3; m++)
        {
            final int member = m;
            ArchiverShard.await("member " + m + " rolled three days", 20_000, () -> closedDays(member) == 3);
        }
        final List<EventDays.Day> days = days(0);
        for (int i = 0; i < 3; i++)
        {
            d[i + 1] = days.get(i).seq();
        }
        storeDir = new File(ArchiverShard.ROOT, "store");
        IoUtil.delete(storeDir, true);
        tmpDir = new File(ArchiverShard.ROOT, "tmp").toPath();
        streamedThroughD3 = stream(0, d[3]); // before anything is archived: the purge gate holds every day
    }

    @AfterAll
    void stopShard() throws Exception
    {
        if (store != null)
        {
            store.close();
        }
        if (shard != null)
        {
            shard.close();
        }
    }

    @Test
    @Order(1)
    void restartedMemberHasTwoRecordingsInOneDay()
    {
        final List<EventFiles.Segment> segs = EventFiles.readSegments(new File(shard.memberDir(restarted), "events"));
        assertTrue(segs.stream().anyMatch(s -> s.firstSeq() > d[1] + 1 && s.firstSeq() <= d[2]), segs.toString());
    }

    @Test
    @Order(2)
    void nothingOutsideTheWindowAndPurgeHeldWithoutArchive() throws Exception
    {
        final LocalTime now = LocalTime.now(ZoneOffset.UTC);
        final ArchiverConfig c = config();
        c.window = ArchiveWindow.parse(now.plusHours(2).withSecond(0).withNano(0) + "-" +
            now.plusHours(3).withSecond(0).withNano(0), ZoneOffset.UTC);
        store = new FlakyStore(new FileObjectStore(storeDir.toPath(), "lmb-worm"));
        final Archiver outside = new Archiver(c, store, List.of(new EventDays()), new ArchiverMetrics(), Clock.systemUTC());
        final Archiver.Round r = outside.runOnce();
        assertTrue(r.outsideWindow());
        assertEquals(0, store.puts.get());
        Thread.sleep(1_500); // several retention passes
        for (int m = 0; m < 3; m++)
        {
            assertEquals(1, firstSeq(m), "member " + m + " purged without an archive");
            assertEquals(0, ArchiveLedger.read(shard.memberDir(m).toPath()).lines());
        }
    }

    @Test
    @Order(3)
    void storeFailingThenRecovering() throws Exception
    {
        archiver = new Archiver(config(), store, List.of(new EventDays()), metrics, Clock.systemUTC());
        store.failuresLeft.set(1);
        final Archiver.Round failed = archiver.runOnce();
        assertTrue(failed.storeError());
        assertEquals(1, metrics.member(member(0)).failures.get());
        assertEquals(0, ArchiveLedger.read(shard.memberDir(0).toPath()).lines());
        try (var s = Files.list(tmpDir))
        {
            assertEquals(0, s.count(), "tmp file left");
        }
        assertEquals(5_000, config().backoff(1));
        assertEquals(20_000, config().backoff(3));
        assertEquals(300_000, config().backoff(30));

        final Archiver.Round ok = archiver.runOnce();
        assertFalse(ok.storeError());
        assertEquals(3, ok.uploaded());
        assertEquals(6, ok.alreadyPresent()); // the restarted member's two-recording day included
        assertEquals(0, ok.conflicts());
    }

    @Test
    @Order(4)
    void everyClosedDayOfEveryMemberArchivedOnceAndNeverTheLiveOne() throws Exception
    {
        final List<String> expected = List.of(EventDays.key(0, 0, 1, d[1]), EventDays.key(0, DAY1, d[1] + 1, d[2]),
            EventDays.key(0, DAY2, d[2] + 1, d[3]));
        assertEquals(expected, keys());
        for (int m = 0; m < 3; m++)
        {
            final ArchiveLedger ledger = ArchiveLedger.read(shard.memberDir(m).toPath());
            assertEquals(3, ledger.lines(), "member " + m);
            assertTrue(ledger.eventsCovered(1, d[3]));
            assertFalse(ledger.eventsCovered(d[3] + 1, d[3] + 1));
            final ArchiverMetrics.Member mm = metrics.member(member(m));
            assertEquals(0, mm.pendingUnits.get());
            assertEquals(DAY2, mm.lastArchivedDate.get());
            assertTrue(mm.lastSuccessMs.get() > 0);
        }
        assertEquals(3, metrics.member(member(0)).uploadedObjects.get() + metrics.member(member(1)).uploadedObjects.get() +
            metrics.member(member(2)).uploadedObjects.get());
        final Archiver.Round again = archiver.runOnce();
        assertEquals(0, again.uploaded() + again.alreadyPresent() + again.conflicts() + again.skipped());
    }

    @Test
    @Order(5)
    void objectsHoldExactlyTheStreamedEvents() throws Exception
    {
        for (final String key : keys())
        {
            final Path file = tmpDir.resolve("check.gz");
            Files.deleteIfExists(file);
            store.get(key, file);
            final List<byte[]> archived = new ArrayList<>();
            final EventDayFormat.Header h;
            try (InputStream in = new GZIPInputStream(Files.newInputStream(file)))
            {
                final EventDayFormat.Reader reader = new EventDayFormat.Reader(in);
                h = reader.header();
                for (byte[] e = reader.next(); e != null; e = reader.next())
                {
                    archived.add(e);
                }
            }
            Files.delete(file);
            assertEquals(0, h.shardId());
            assertEquals(h.lastSeq() - h.firstSeq() + 1, archived.size(), key);
            final Optional<ObjectInfo> info = store.head(key);
            assertTrue(info.isPresent());
            assertEquals(Long.toString(h.firstSeq()), info.get().metadata().get("first-seq"));
            final List<byte[]> streamed = streamedThroughD3.subList((int)h.firstSeq() - 1, (int)h.lastSeq());
            assertEquals(streamed.size(), archived.size(), key);
            for (int i = 0; i < streamed.size(); i++)
            {
                assertArrayEquals(streamed.get(i), archived.get(i), key + " event " + i);
            }
        }
    }

    @Test
    @Order(6)
    void retentionPurgesWhatIsArchived()
    {
        for (int m = 0; m < 3; m++)
        {
            final int member = m;
            ArchiverShard.await("member " + m + " purges the archived days", 20_000, () -> firstSeq(member) == d[2] + 1);
        }
    }

    @Test
    @Order(7)
    void conflictIsNotConfirmedAndLaterDaysGoOn() throws Exception
    {
        shard.send("DayRollover correlationId=14 tradingDate=20260107");
        shard.orders(600, 4);
        shard.send("DayRollover correlationId=15 tradingDate=20260108");
        // the early days are purged now: wait on the day index instead of re-reading the stream from 0
        for (int m = 0; m < 3; m++)
        {
            final int member = m;
            ArchiverShard.await("member " + m + " rolled", 20_000, () -> !days(member).isEmpty() &&
                days(member).get(days(member).size() - 1).tradingDate() == 20260108 && closedDays(member) == days(member).size());
        }
        final List<EventDays.Day> days = days(0);
        final long d4 = days.get(days.size() - 2).seq();
        final long d5 = days.get(days.size() - 1).seq();
        final Path bogus = tmpDir.resolve("bogus");
        Files.writeString(bogus, "not the day");
        final String conflictKey = EventDays.key(0, DAY3, d[3] + 1, d4);
        assertEquals(PutOutcome.UPLOADED, store.putIfAbsent(conflictKey, bogus, ObjectStores.sha256(bogus), Map.of()));
        Files.delete(bogus);

        final Archiver.Round r = archiver.runOnce();
        assertEquals(3, r.conflicts());
        assertEquals(1, r.uploaded());
        assertEquals(2, r.alreadyPresent());
        for (int m = 0; m < 3; m++)
        {
            final ArchiveLedger ledger = ArchiveLedger.read(shard.memberDir(m).toPath());
            assertFalse(ledger.eventsCovered(d[3] + 1, d4));
            assertTrue(ledger.eventsCovered(d4 + 1, d5));
            assertEquals(1, metrics.member(member(m)).conflicts.get());
            assertEquals(1, metrics.member(member(m)).pendingUnits.get());
        }
    }

    // ---- helpers ----

    private ArchiverConfig config()
    {
        final ArchiverConfig c = new ArchiverConfig();
        for (int m = 0; m < 3; m++)
        {
            c.memberDirs.add(member(m));
        }
        c.tmpDir = tmpDir;
        return c;
    }

    private MemberDir member(final int m)
    {
        return MemberDir.of(shard.memberDir(m).toPath());
    }

    private List<EventDays.Day> days(final int m)
    {
        try
        {
            return EventDays.readDays(shard.memberDir(m).toPath().resolve("events").resolve("days.dat"));
        }
        catch (final IOException e)
        {
            return List.of();
        }
    }

    /** Day starts whose day is closed (a segment starts after them). */
    private int closedDays(final int m)
    {
        final List<EventFiles.Segment> segs = EventFiles.readSegments(new File(shard.memberDir(m), "events"));
        if (segs.isEmpty())
        {
            return 0;
        }
        final long last = segs.get(segs.size() - 1).firstSeq();
        return (int)days(m).stream().filter(x -> x.seq() < last).count();
    }

    private long firstSeq(final int m)
    {
        final List<EventFiles.Segment> segs = EventFiles.readSegments(new File(shard.memberDir(m), "events"));
        return segs.isEmpty() ? -1 : segs.get(0).firstSeq();
    }

    private List<String> keys() throws IOException
    {
        return store.list("events/").stream().map(ObjectInfo::key).toList();
    }

    private List<byte[]> stream(final long afterSeq, final long lastSeq)
    {
        final List<byte[]> events = new ArrayList<>();
        try (EventStreamClient s = shard.clients().eventStream(0, afterSeq))
        {
            ArchiverShard.await("events up to " + lastSeq, 20_000, () ->
            {
                s.poll((b, o, l) ->
                {
                    if (Events.eventSeq(b, o) <= lastSeq)
                    {
                        final byte[] e = new byte[l];
                        b.getBytes(o, e);
                        events.add(e);
                    }
                }, 256);
                return s.lastEventSeq() >= lastSeq;
            });
        }
        return events;
    }

    /** Delegating store whose puts fail while {@link #failuresLeft} > 0. */
    static final class FlakyStore implements ObjectStore
    {
        final ObjectStore delegate;
        final AtomicInteger failuresLeft = new AtomicInteger();
        final AtomicInteger puts = new AtomicInteger();

        FlakyStore(final ObjectStore delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public PutOutcome putIfAbsent(final String key, final Path file, final String sha, final Map<String, String> meta)
            throws IOException
        {
            puts.incrementAndGet();
            if (failuresLeft.getAndUpdate(x -> Math.max(0, x - 1)) > 0)
            {
                throw new IOException("injected store failure for " + key);
            }
            return delegate.putIfAbsent(key, file, sha, meta);
        }

        @Override
        public Optional<ObjectInfo> head(final String key) throws IOException
        {
            return delegate.head(key);
        }

        @Override
        public List<ObjectInfo> list(final String prefix) throws IOException
        {
            return delegate.list(prefix);
        }

        @Override
        public void get(final String key, final Path target) throws IOException
        {
            delegate.get(key, target);
        }

        @Override
        public String bucket()
        {
            return delegate.bucket();
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }
}
