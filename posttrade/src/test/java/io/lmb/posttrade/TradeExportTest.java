package io.lmb.posttrade;

import io.lmb.api.SinkRunner;
import io.lmb.objectstore.FileObjectStore;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.ObjectStores;
import io.lmb.objectstore.PutOutcome;
import io.lmb.posttrade.store.TradeExporter;
import io.lmb.posttrade.store.TradeStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TradeExportTest
{
    private static final AtomicInteger DB_IDS = new AtomicInteger();
    private static final int D1 = 20260105;
    private static final int D2 = 20260106;
    private static final int D3 = 20260107;

    private final String url = "jdbc:h2:mem:ptx" + DB_IDS.incrementAndGet() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1";
    private final PostTradeMetrics metrics = new PostTradeMetrics();
    private final TestVenue venue = new TestVenue(2).standardSetup();
    private final List<AutoCloseable> closeables = new ArrayList<>();
    @TempDir
    Path dir;
    private FlakyStore store;
    private SinkRunner runner;

    @AfterEach
    void tearDown() throws Exception
    {
        for (final AutoCloseable c : closeables)
        {
            c.close();
        }
        venue.close();
        try (Connection c = DriverManager.getConnection(url, "sa", ""); Statement st = c.createStatement())
        {
            st.execute("SHUTDOWN");
        }
    }

    private void startStore()
    {
        runner = new SinkRunner(new TradeStore(url, "sa", "", "tradestore-0", 20, 100, metrics), venue, 64, 50)
            .start();
        closeables.add(runner);
    }

    private TradeExporter exporter(final boolean export, final int retentionDays, final boolean purge) throws IOException
    {
        if (store == null)
        {
            store = new FlakyStore(new FileObjectStore(dir.resolve("s3"), "lmb-exports"));
        }
        final TradeExporter e = new TradeExporter(url, "sa", "", "tradestore-0", () ->
        {
            if (store.down)
            {
                throw new IOException("lmb-exports: connection refused");
            }
            return store;
        }, dir.resolve("tmp"), export, retentionDays, purge, metrics);
        closeables.add(e);
        return e;
    }

    private void rollAll(final int date)
    {
        for (int s = 0; s < venue.shardCount(); s++)
        {
            venue.roll(s, date);
            venue.open(s, s + 1);
        }
    }

    private void awaitCommitted()
    {
        TestVenue.await(() ->
        {
            for (int s = 0; s < venue.shardCount(); s++)
            {
                if (query("SELECT COALESCE(MAX(event_seq), 0) FROM pt_cursor WHERE shard_id = " + s) <
                    venue.venue.eventCount(s))
                {
                    return false;
                }
            }
            return true;
        }, 10_000, "trade store commit");
    }

    private long query(final String sql)
    {
        try (Connection c = DriverManager.getConnection(url, "sa", ""); Statement st = c.createStatement();
            ResultSet rs = st.executeQuery(sql))
        {
            return rs.next() ? rs.getLong(1) : -1;
        }
        catch (final SQLException e)
        {
            return -1;
        }
    }

    private List<String> lines(final String key) throws IOException
    {
        final Path p = dir.resolve("s3").resolve("lmb-exports").resolve(key);
        try (InputStream in = new GZIPInputStream(Files.newInputStream(p)))
        {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList();
        }
    }

    private boolean exists(final String key) throws IOException
    {
        return store.head(key).isPresent();
    }

    @Test
    void tradesAndFillsCarryTheShardsTradingDateAcrossARestart()
    {
        startStore();
        venue.cross(0, 10_000, 10); // before the first roll: date 0
        venue.roll(0, D1);
        venue.open(0, 1);
        venue.cross(0, 10_000, 11);
        venue.cross(1, 10_000, 12); // shard 1 never rolled
        awaitCommitted();
        assertEquals(0, query("SELECT trading_date FROM pt_trade WHERE quantity = 10"));
        assertEquals(D1, query("SELECT trading_date FROM pt_trade WHERE quantity = 11"));
        assertEquals(0, query("SELECT trading_date FROM pt_trade WHERE quantity = 12"));
        assertEquals(2, query("SELECT COUNT(*) FROM pt_fill WHERE trading_date = " + D1));
        assertEquals(D1, query("SELECT trading_date FROM pt_cursor WHERE shard_id = 0"));
        assertEquals(0, query("SELECT trading_date FROM pt_cursor WHERE shard_id = 1"));

        runner.close(); // the DayRolled is not redelivered: the date comes from pt_cursor
        venue.cross(0, 10_000, 13);
        startStore();
        awaitCommitted();
        assertEquals(D1, query("SELECT trading_date FROM pt_trade WHERE quantity = 13"));
        assertEquals(2, query("SELECT COUNT(*) FROM pt_fill WHERE trading_date = " + D1 + " AND last_qty = 13"));
    }

    @Test
    void aDateIsExportedOnceEveryShardPassedItWithoutCounterpartiesOrFirmsOnTheTape() throws Exception
    {
        startStore();
        rollAll(D1);
        venue.cross(0, 10_000, 10);
        venue.cross(1, 10_100, 11);
        venue.roll(0, D2);
        awaitCommitted();
        final TradeExporter e = exporter(true, 30, false);
        assertTrue(e.pass());
        assertFalse(exists("trades/20260105/tape.csv.gz"), "shard 1 is still on " + D1);
        assertEquals(0, metrics.exportPendingDays.get());

        venue.roll(1, D3); // jumps over D2: D1 is over everywhere
        awaitCommitted();
        assertTrue(e.pass());
        assertEquals(D1, metrics.exportLastDate.get());
        assertEquals(3, metrics.exportFiles.get());
        assertEquals(1, query("SELECT COUNT(*) FROM pt_export_day WHERE trading_date = " + D1 +
            " AND trades = 2 AND fills = 4 AND firms = 2"));

        final List<String> buyer = lines("trades/20260105/firm-100.csv.gz");
        assertEquals("time_utc,ts_ns,shard,symbol_id,side,price_cents,quantity,cl_ord_id,exec_id,liquidity",
            buyer.get(0));
        assertEquals(3, buyer.size());
        final List<Long> sellerClOrdIds = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(url, "sa", ""); Statement st = c.createStatement();
            ResultSet rs = st.executeQuery("SELECT cl_ord_id FROM pt_fill WHERE firm_id = 200"))
        {
            while (rs.next())
            {
                sellerClOrdIds.add(rs.getLong(1));
            }
        }
        for (final String row : buyer.subList(1, buyer.size()))
        {
            final String[] f = row.split(",");
            assertEquals(10, f.length, row);
            assertEquals("B", f[4]);
            assertEquals("T", f[9]);
            assertFalse(sellerClOrdIds.contains(Long.parseLong(f[7])), "counterparty order in " + row);
        }
        assertTrue(buyer.get(1).contains(",0,1,B,10000,10,"), buyer.get(1));
        assertTrue(buyer.get(2).contains(",1,2,B,10100,11,"), buyer.get(2));
        assertEquals(3, lines("trades/20260105/firm-200.csv.gz").size());

        final List<String> tape = lines("trades/20260105/tape.csv.gz");
        assertEquals("time_utc,ts_ns,symbol_id,price_cents,quantity,aggressor_side,auction", tape.get(0));
        assertEquals(3, tape.size());
        assertTrue(tape.get(1).endsWith(",1,10000,10,B,N"), tape.get(1));
        assertTrue(tape.get(2).endsWith(",2,10100,11,B,N"), tape.get(2));
        final String sha = store.head("trades/20260105/tape.csv.gz").orElseThrow().contentSha256();
        assertEquals(64, sha.length());
    }

    @Test
    void reRunIsIdempotentAndAConflictLeavesTheDateNotDone() throws Exception
    {
        startStore();
        rollAll(D1);
        venue.cross(0, 10_000, 10);
        rollAll(D2);
        venue.cross(0, 10_000, 20);
        rollAll(D3);
        venue.cross(0, 10_000, 30);
        rollAll(20260108);
        awaitCommitted();
        final Path other = Files.writeString(dir.resolve("other.csv"), "something else\n");
        assertEquals(PutOutcome.UPLOADED, store().putIfAbsent("trades/20260106/tape.csv.gz", other,
            ObjectStores.sha256(other), Map.of()));

        final TradeExporter e = exporter(true, 30, false);
        assertTrue(e.pass());
        assertEquals(1, metrics.exportConflicts.get());
        assertEquals(2, query("SELECT COUNT(*) FROM pt_export_day"));
        assertEquals(0, query("SELECT COUNT(*) FROM pt_export_day WHERE trading_date = " + D2));
        assertEquals(D3, metrics.exportLastDate.get(), "later dates go on past a conflict");
        assertEquals(1, metrics.exportPendingDays.get());
        final long files = metrics.exportFiles.get();

        assertTrue(e.pass()); // conflict reported once, date still pending
        assertEquals(1, metrics.exportConflicts.get());
        assertEquals(2, query("SELECT COUNT(*) FROM pt_export_day"));

        try (Connection c = DriverManager.getConnection(url, "sa", ""); Statement st = c.createStatement())
        {
            st.execute("DELETE FROM pt_export_day WHERE trading_date = " + D1);
        }
        assertTrue(exporter(true, 30, false).pass()); // same content: ALREADY_PRESENT counts as done
        assertEquals(1, query("SELECT COUNT(*) FROM pt_export_day WHERE trading_date = " + D1));
        assertEquals(files, metrics.exportFiles.get());
    }

    private ObjectStore store() throws IOException
    {
        exporter(false, 30, false);
        return store;
    }

    @Test
    void storeDownThenBackCatchesUpSeveralDaysInOrder() throws Exception
    {
        startStore();
        final TradeExporter e = exporter(true, 30, false);
        store.down = true;
        for (final int d : new int[]{D1, D2, D3})
        {
            rollAll(d);
            venue.cross(0, 10_000, d % 100);
            venue.cross(1, 10_000, d % 100);
        }
        rollAll(20260108);
        awaitCommitted();
        assertFalse(e.pass());
        assertFalse(e.pass());
        assertEquals(2, metrics.exportFailures.get());
        assertEquals(0, query("SELECT COUNT(*) FROM pt_export_day"));

        store.down = false;
        store.failAfterPuts = 4; // fails inside D2: D1 done, D2 not, D3 not tried
        assertFalse(e.pass());
        assertEquals(1, query("SELECT COUNT(*) FROM pt_export_day"));
        assertEquals(D1, metrics.exportLastDate.get());

        store.failAfterPuts = -1;
        assertTrue(e.pass());
        assertEquals(3, query("SELECT COUNT(*) FROM pt_export_day"));
        assertEquals(0, metrics.exportPendingDays.get());
        assertEquals(D3, metrics.exportLastDate.get());
        final List<String> dates = store.puts.stream().map(k -> k.substring(7, 15)).distinct().toList();
        assertEquals(List.of("20260105", "20260106", "20260107"), dates);
    }

    @Test
    void retentionOffReportsOnlyAndOnDeletesExportedDatesOlderThanTheLatestTradingDate() throws Exception
    {
        startStore();
        rollAll(D1);
        venue.cross(0, 10_000, 10);
        rollAll(20260204); // 30 days after D1: not more than 30
        venue.cross(0, 10_000, 20);
        rollAll(20260205);
        venue.cross(0, 10_000, 30);
        rollAll(20260207); // latest: D1 is 33 days back, 20260204 3 days
        awaitCommitted();
        final long gaps = query("SELECT COUNT(*) FROM pt_gap");
        final long cursors = query("SELECT COUNT(*) FROM pt_cursor");

        assertTrue(exporter(false, 30, true).pass()); // nothing exported: nothing deleted
        assertEquals(3, query("SELECT COUNT(*) FROM pt_trade"));
        assertEquals(0, metrics.storePurgedRows.get());

        assertTrue(exporter(true, 30, false).pass()); // exported, flag off: reported only
        assertEquals(3, query("SELECT COUNT(*) FROM pt_export_day"));
        assertEquals(3, query("SELECT COUNT(*) FROM pt_trade"));
        assertEquals(3, metrics.storePurgeableRows.get()); // D1: 1 trade + 2 fills

        assertTrue(exporter(false, 33, true).pass()); // 33 days is not more than 33
        assertEquals(3, query("SELECT COUNT(*) FROM pt_trade"));

        assertTrue(exporter(false, 30, true).pass());
        assertEquals(0, query("SELECT COUNT(*) FROM pt_trade WHERE trading_date = " + D1));
        assertEquals(0, query("SELECT COUNT(*) FROM pt_fill WHERE trading_date = " + D1));
        assertEquals(2, query("SELECT COUNT(*) FROM pt_trade"));
        assertEquals(4, query("SELECT COUNT(*) FROM pt_fill"));
        assertEquals(3, metrics.storePurgedRows.get());
        assertEquals(0, metrics.storePurgeableRows.get());
        assertEquals(gaps, query("SELECT COUNT(*) FROM pt_gap"));
        assertEquals(cursors, query("SELECT COUNT(*) FROM pt_cursor"));

        assertTrue(exporter(true, 30, true).pass()); // a purged date is not exported again
        assertEquals(3, query("SELECT COUNT(*) FROM pt_export_day"));
    }

    /** FileObjectStore that can be down, or fail after a number of puts; records the keys put. */
    private static final class FlakyStore implements ObjectStore
    {
        final ObjectStore delegate;
        final List<String> puts = new ArrayList<>();
        volatile boolean down;
        volatile int failAfterPuts = -1;

        FlakyStore(final ObjectStore delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public PutOutcome putIfAbsent(final String key, final Path file, final String sha, final Map<String, String> m)
            throws IOException
        {
            if (down || failAfterPuts == 0)
            {
                throw new IOException("lmb-exports/" + key + ": connection refused");
            }
            if (failAfterPuts > 0)
            {
                failAfterPuts--;
            }
            puts.add(key);
            return delegate.putIfAbsent(key, file, sha, m);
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
            // shared by the test's exporters; the FileObjectStore holds nothing to release
        }
    }
}
