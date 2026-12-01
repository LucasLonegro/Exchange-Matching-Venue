package io.lmb.ledger;

import io.lmb.api.PostTradeSink;
import io.lmb.api.SinkRunner;
import io.lmb.sbe.SymbolState;
import org.agrona.DirectBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The ledger on the real matcher (two shards). Firms 100 and 200 trade, firm 300 never does. AAA (id 1) on shard 0,
 * BBB (id 2) on shard 1.
 *
 * <pre>
 * 20261127  shard 0: 100 buys 10 AAA @ 100.00 from 200, then sells 4 @ 101.00 to 200; AAA closed (close 101.00)
 *           shard 1: 200 buys 20 BBB @ 50.00 from 100; BBB never closed (closed at the roll, close 50.00)
 * 20261130  shard 0: 100 sells 6 AAA @ 102.00 to 200 (both flat in AAA); shard 1: no trade (previous close carried)
 * </pre>
 */
class LedgerSinkTest
{
    private static final int D1 = 20261127;
    private static final int D2 = 20261130;
    private static final int D3 = 20261201;

    @TempDir
    Path tmp;

    private final LedgerTestVenue venue = new LedgerTestVenue(2);
    private final List<SinkRunner> runners = new ArrayList<>();

    @AfterEach
    void tearDown()
    {
        runners.forEach(SinkRunner::close);
        venue.close();
    }

    private LedgerConfig config(final String name, final int commitBatch)
    {
        final LedgerConfig c = new LedgerConfig();
        c.dataDir = tmp.resolve(name);
        c.dbUrl = "jdbc:h2:file:" + tmp.resolve(name).resolve("db") + ";MODE=PostgreSQL";
        c.statementsDir = tmp.resolve(name).resolve("statements");
        c.commitBatch = commitBatch;
        c.commitIntervalMs = 5;
        return c;
    }

    private void setup()
    {
        for (int s = 0; s < 2; s++)
        {
            venue.firm(s, 100);
            venue.firm(s, 200);
        }
        venue.firm(0, 300);
        venue.symbol(0, 1, "AAA", 10_000, SymbolState.PRE_OPEN);
        venue.symbol(1, 2, "BBB", 5_000, SymbolState.PRE_OPEN);
        venue.roll(0, D1);
        venue.roll(1, D1);
        venue.state(0, 1, SymbolState.CONTINUOUS);
        venue.state(1, 2, SymbolState.CONTINUOUS);
    }

    private void day1Shard0()
    {
        venue.trade(0, 1, 100, 200, 10_000, 10);
        venue.trade(0, 1, 200, 100, 10_100, 4);
        venue.state(0, 1, SymbolState.CLOSED);
        venue.roll(0, D2);
    }

    private void day1Shard1()
    {
        venue.trade(1, 2, 200, 100, 5_000, 20);
        venue.roll(1, D2);
    }

    private void day2()
    {
        venue.state(0, 1, SymbolState.CONTINUOUS);
        venue.state(1, 2, SymbolState.CONTINUOUS);
        venue.trade(0, 1, 200, 100, 10_200, 6);
        venue.state(0, 1, SymbolState.CLOSED);
        venue.state(1, 2, SymbolState.CLOSED);
        venue.roll(0, D3);
        venue.roll(1, D3);
    }

    /**
     * Runs the sink until it has applied every event so far, then stops it cleanly (final commit); again if a failure
     * left the committed cursors short of the end.
     */
    private void consume(final LedgerConfig c, final PostTradeSink sink) throws SQLException
    {
        for (int attempt = 0; attempt < 20; attempt++)
        {
            final SinkRunner r = new SinkRunner(sink, venue, 7, 20).start();
            runners.add(r);
            await(() -> r.isUp() && r.lastEventSeq(0) == venue.eventCount(0) && r.lastEventSeq(1) == venue.eventCount(1),
                "the ledger to apply every event");
            r.close();
            runners.remove(r);
            if (query(c, "SELECT event_seq FROM ledger_cursor ORDER BY shard_id")
                .equals(List.of(List.of(venue.eventCount(0)), List.of(venue.eventCount(1)))))
            {
                return;
            }
        }
        throw new AssertionError("the ledger never committed the end of the stream");
    }

    private void consume(final LedgerConfig c) throws SQLException
    {
        consume(c, new LedgerSink(c, new LedgerMetrics()));
    }

    private static void await(final java.util.function.BooleanSupplier condition, final String what)
    {
        final long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean())
        {
            if (System.currentTimeMillis() > deadline)
            {
                throw new AssertionError("timed out waiting for " + what);
            }
            try
            {
                Thread.sleep(5);
            }
            catch (final InterruptedException e)
            {
                throw new AssertionError(e);
            }
        }
    }

    private static List<List<Object>> query(final LedgerConfig c, final String sql) throws SQLException
    {
        try (Connection conn = DriverManager.getConnection(c.dbUrl, c.dbUser, c.dbPassword);
            Statement st = conn.createStatement();
            ResultSet rs = st.executeQuery(sql))
        {
            final ResultSetMetaData md = rs.getMetaData();
            final List<List<Object>> out = new ArrayList<>();
            while (rs.next())
            {
                final List<Object> row = new ArrayList<>();
                for (int i = 1; i <= md.getColumnCount(); i++)
                {
                    final Object v = rs.getObject(i);
                    row.add(v instanceof Number n && !(v instanceof Double) ? (Object)n.longValue() : v);
                }
                out.add(row);
            }
            return out;
        }
    }

    private static List<Object> statement(final LedgerConfig c, final int date, final int firm) throws SQLException
    {
        final List<List<Object>> rows = query(c, "SELECT cash_balance, market_value, equity, realised_pnl_total, " +
            "unrealised_pnl, pnl_day, trade_count, open_positions FROM ledger_statement WHERE trading_date = " + date +
            " AND firm_id = " + firm);
        assertEquals(1, rows.size(), "statement " + date + " firm " + firm);
        return rows.get(0);
    }

    private static List<Object> longs(final long... v)
    {
        final List<Object> out = new ArrayList<>();
        for (final long x : v)
        {
            out.add(x);
        }
        return out;
    }

    @Test
    void h2UrlsKeepTheDatabaseOpenUntilTheServiceClosesIt()
    {
        // H2's own JVM shutdown hook would close the database before the service's final commit
        org.junit.jupiter.api.Assertions.assertEquals("jdbc:h2:file:/x/db;MODE=PostgreSQL;DB_CLOSE_ON_EXIT=FALSE",
            LedgerSink.jdbcUrl("jdbc:h2:file:/x/db;MODE=PostgreSQL"));
        org.junit.jupiter.api.Assertions.assertEquals("jdbc:h2:mem:a;db_close_on_exit=true",
            LedgerSink.jdbcUrl("jdbc:h2:mem:a;db_close_on_exit=true"));
        org.junit.jupiter.api.Assertions.assertEquals("jdbc:postgresql://db:5432/lmb",
            LedgerSink.jdbcUrl("jdbc:postgresql://db:5432/lmb"));
        org.junit.jupiter.api.Assertions.assertEquals("jdbc:h2:file:/x/db;AUTO_SERVER=TRUE", // H2 refuses both
            LedgerSink.jdbcUrl("jdbc:h2:file:/x/db;AUTO_SERVER=TRUE"));
    }

    @Test
    void statementsWaitForEveryShardAndMarkToTheOfficialClose() throws Exception
    {
        final LedgerConfig c = config("a", 1000);
        final LedgerMetrics metrics = new LedgerMetrics();
        setup();
        day1Shard0();
        consume(c, new LedgerSink(c, metrics));
        assertEquals(1, metrics.pendingStatementDates.get(), "D1 waits for shard 1");
        // shard 0 has ended the day: its lines are written, marked at AAA's close; no statement yet
        assertEquals(List.of(
                List.of(100L, 1L, 0L, 10L, 4L, 6L, 60_000L, 10_100L, "LAST_TRADE", 60_600L, 600L, 400L, 1_000L),
                List.of(200L, 1L, 0L, 4L, 10L, -6L, -60_000L, 10_100L, "LAST_TRADE", -60_600L, -600L, -400L, -1_000L)),
            query(c, "SELECT firm_id, symbol_id, open_qty, bought_qty, sold_qty, close_qty, cost_basis, close_price, " +
                "close_source, market_value, unrealised_pnl, realised_pnl_day, pnl_day FROM ledger_daily_position " +
                "WHERE trading_date = " + D1 + " ORDER BY firm_id"));
        assertEquals(0, query(c, "SELECT * FROM ledger_statement").size());
        assertFalse(Files.exists(c.statementsDir.resolve("20261127")));

        day1Shard1();
        consume(c, new LedgerSink(c, metrics));
        assertEquals(0, metrics.pendingStatementDates.get());
        // every day start was reconciled against the matcher's PositionCarried, without a difference
        assertTrue(metrics.reconciliations.get() >= 3, "reconciliations " + metrics.reconciliations.get());
        assertEquals(0, metrics.reconciliationMismatches.get());
        assertEquals(0, query(c, "SELECT * FROM ledger_reconciliation").size());
        // cash_balance, market_value, equity, realised_pnl_total, unrealised_pnl, pnl_day, trade_count, open_positions
        assertEquals(longs(-59_600 + 100_000, 60_600 - 100_000, 1_000, 400, 600, 1_000, 3, 2), statement(c, D1, 100));
        assertEquals(longs(59_600 - 100_000, -60_600 + 100_000, -1_000, -400, -600, -1_000, 3, 2), statement(c, D1, 200));
        assertEquals(longs(0, 0, 0, 0, 0, 0, 0, 0), statement(c, D1, 300));
        assertEquals(List.of(List.of(2L, "BBB", 5_000L, "LAST_TRADE", (long)D1)),
            query(c, "SELECT symbol_id, ticker, mark_price, mark_source, mark_date FROM ledger_symbol WHERE symbol_id = 2"));
        // no statements for the date before the first trading day
        assertEquals(List.of(List.of((long)D1, 3L)), query(c, "SELECT trading_date, firm_count FROM ledger_statement_day"));
    }

    @Test
    void positionsCarryOverAndDailyPnlIsTheChangeInEquity() throws Exception
    {
        final LedgerConfig c = config("b", 1000);
        setup();
        day1Shard0();
        day1Shard1();
        day2();
        consume(c);
        assertEquals(longs(40_400 + 61_200, -100_000, 1_600, 1_600, 0, 600, 1, 1), statement(c, D2, 100));
        assertEquals(longs(-40_400 - 61_200, 100_000, -1_600, -1_600, 0, -600, 1, 1), statement(c, D2, 200));
        assertEquals(List.of(List.of(100L, 2L, -20L, -20L, 5_000L, "PREVIOUS_CLOSE", 0L)),
            query(c, "SELECT firm_id, symbol_id, open_qty, close_qty, close_price, close_source, pnl_day " +
                "FROM ledger_daily_position WHERE trading_date = " + D2 + " AND firm_id = 100 AND symbol_id = 2"));
        // the venue is zero sum: every day's equities and PnLs add up to 0 over the firms
        assertEquals(List.of(List.of((long)D1, 0L, 0L, 0L), List.of((long)D2, 0L, 0L, 0L)),
            query(c, "SELECT trading_date, SUM(equity), SUM(pnl_day), SUM(cash_balance + market_value - equity) " +
                "FROM ledger_statement GROUP BY trading_date ORDER BY trading_date"));
        // and each firm's pnl_day is its change in equity
        assertEquals(0, query(c, "SELECT * FROM ledger_statement a JOIN ledger_statement b ON a.firm_id = b.firm_id " +
            "AND a.trading_date = " + D1 + " AND b.trading_date = " + D2 + " WHERE b.equity - a.equity <> b.pnl_day").size());
        // current positions: flat in AAA, BBB carried
        assertEquals(List.of(List.of(100L, 1L, 0L, 0L, 1_600L, 1_600L), List.of(100L, 2L, -20L, -100_000L, 0L, 100_000L)),
            query(c, "SELECT firm_id, symbol_id, quantity, cost_basis, realised_pnl, cash FROM ledger_position " +
                "WHERE firm_id = 100 ORDER BY symbol_id"));
    }

    @Test
    void statementFilesHoldTheSummaryAndEachFirmsLines() throws Exception
    {
        final LedgerConfig c = config("c", 1000);
        setup();
        day1Shard0();
        day1Shard1();
        consume(c);
        final Path d = c.statementsDir.resolve("20261127");
        final List<String> summary = Files.readAllLines(d.resolve("summary.csv"));
        assertEquals(String.join(",", StatementWriter.SUMMARY_COLUMNS), summary.get(0));
        assertEquals(List.of("20261127,100,40400,40400,-39400,1000,400,400,600,1000,100000,140400,3,2,0,false",
            "20261127,200,-40400,-40400,39400,-1000,-400,-400,-600,-1000,140400,100000,3,2,0,false",
            "20261127,300,0,0,0,0,0,0,0,0,0,0,0,0,0,false"), summary.subList(1, summary.size()));
        final List<String> firm = Files.readAllLines(d.resolve("firm-100.csv"));
        assertTrue(firm.get(0).startsWith("trading_date,firm_id,symbol_id,ticker,open_qty,bought_qty,sold_qty,close_qty," +
            "avg_cost,buy_notional"), firm.get(0));
        assertEquals("20261127,100,1,AAA,0,10,4,6,10000.0000,100000,40400,60000,10100,LAST_TRADE,60600,600,400,400,1000," +
            "-59600,-59600,2,0,0,", firm.get(1));
        assertEquals("20261127,100,2,BBB,0,0,20,-20,5000.0000,0,100000,-100000,5000,LAST_TRADE,-100000,0,0,0,0,100000," +
            "100000,1,0,0,", firm.get(2));
        assertEquals(1, Files.readAllLines(d.resolve("firm-300.csv")).size());

        // missing files are rebuilt from the database on the next start
        Files.delete(d.resolve("summary.csv"));
        Files.delete(d.resolve("firm-100.csv"));
        Files.delete(d.resolve("firm-200.csv"));
        Files.delete(d.resolve("firm-300.csv"));
        Files.delete(d);
        consume(c);
        assertEquals(summary, Files.readAllLines(d.resolve("summary.csv")));
    }

    private static final int D4 = 20261202;
    private static final int D5 = 20261203;

    /**
     * The ledger stops after the first day; shard 0 trades on D2 (100 buys 5 AAA from 200 @ 102.00), then both shards
     * roll through D3 to D4 and retention purges shard 0 up to its D4 header (its DayRolled included). The ledger finds
     * its cursor too old, records the gap, closes D2 with what it saw (GAP), adopts the matcher's positions from the
     * retained header (no DayRolled before it), books the 5 shares as an adjustment at the last mark (101.00), and the
     * statements of D2..D4 say so.
     */
    @Test
    void aPurgedCursorRecordsTheGapAdoptsTheMatchersPositionsAndFlagsTheStatements() throws Exception
    {
        final LedgerConfig c = config("gap", 1000);
        final LedgerMetrics metrics = new LedgerMetrics();
        setup();
        day1Shard0();
        day1Shard1();
        consume(c, new LedgerSink(c, metrics));
        final long cursor0 = venue.eventCount(0);

        venue.state(0, 1, SymbolState.CONTINUOUS);
        venue.trade(0, 1, 100, 200, 10_200, 5);
        venue.state(0, 1, SymbolState.CLOSED);
        venue.roll(0, D3);
        venue.roll(1, D3);
        venue.roll(0, D4);
        venue.roll(1, D4);
        final long firstRetained = venue.venue.dayStart(0) + 1;
        venue.venue.purgeBefore(0, firstRetained);
        consume(c, new LedgerSink(c, metrics));

        assertEquals(List.of(List.of(0L, cursor0, firstRetained, (long)D2, (long)D4)),
            query(c, "SELECT shard_id, last_seq, first_seq, last_trading_date, first_trading_date FROM ledger_gap"));
        assertEquals(1, query(c, "SELECT * FROM ledger_gap WHERE adopted_event_seq IS NOT NULL").size());
        assertEquals(1, metrics.gaps.get());
        assertEquals(2, metrics.adjustedPositions.get());
        assertEquals(List.of(List.of(100L, 1L, 6L, 11L, true), List.of(200L, 1L, -6L, -11L, true)),
            query(c, "SELECT firm_id, symbol_id, ledger_qty, matcher_qty, adjusted FROM ledger_reconciliation " +
                "ORDER BY firm_id"));
        // adopted: 11 long, the 5 shares booked at 101.00 without cash; cash is what the ledger saw (D1 only)
        assertEquals(List.of(List.of(11L, 110_500L, 50_500L, -59_600L)),
            query(c, "SELECT quantity, cost_basis, adjustment, cash FROM ledger_position WHERE firm_id = 100 AND symbol_id = 1"));
        // D2: shard 0's lines cut at the gap (noted GAP), statements of D2 and D3 flagged, D3 without shard 0 lines
        assertEquals(List.of(List.of(100L, 1L, "GAP"), List.of(200L, 1L, "GAP")),
            query(c, "SELECT firm_id, symbol_id, note FROM ledger_daily_position WHERE trading_date = " + D2 +
                " AND shard_id = 0 ORDER BY firm_id"));
        assertEquals(0, query(c, "SELECT * FROM ledger_daily_position WHERE trading_date = " + D3 + " AND shard_id = 0").size());
        assertEquals(List.of(List.of((long)D1, false), List.of((long)D2, true), List.of((long)D3, true)),
            query(c, "SELECT trading_date, gap FROM ledger_statement_day ORDER BY trading_date"));
        assertTrue(Files.readString(c.statementsDir.resolve("20261201").resolve("gaps.txt"))
            .contains("shard 0: events " + (cursor0 + 1) + ".." + (firstRetained - 1) + " lost, trading dates " + D2 +
                " to " + D4));
        assertFalse(Files.exists(c.statementsDir.resolve("20261127").resolve("gaps.txt")));

        // D4 ends: the adjusted lines, pnl_day without the adjustment, zero sum still
        venue.state(0, 1, SymbolState.CONTINUOUS);
        venue.state(0, 1, SymbolState.CLOSED);
        venue.roll(0, D5);
        venue.roll(1, D5);
        consume(c, new LedgerSink(c, metrics));
        assertEquals(List.of(List.of(100L, 11L, 11L, 5L, 50_500L, 10_200L, 112_200L, 1_100L, "ADJUSTED")),
            query(c, "SELECT firm_id, open_qty, close_qty, adjustment_qty, adjustment_value, close_price, market_value, " +
                "pnl_day, note FROM ledger_daily_position WHERE trading_date = " + D4 + " AND firm_id = 100 AND symbol_id = 1"));
        assertEquals(List.of(List.of(50_500L, true)),
            query(c, "SELECT adjustment_day, gap FROM ledger_statement WHERE trading_date = " + D4 + " AND firm_id = 100"));
        assertEquals(List.of(List.of(0L, 0L, 0L)),
            query(c, "SELECT SUM(equity), SUM(adjustment_day), SUM(pnl_day) FROM ledger_statement WHERE trading_date = " + D4));
    }

    /** Retention purged shard 0 from the middle of a day: no lines for that day, adoption at the next day start. */
    @Test
    void aGapEndingInsideADayAdoptsAtTheNextDayStart() throws Exception
    {
        final LedgerConfig c = config("midday", 1000);
        final LedgerMetrics metrics = new LedgerMetrics();
        setup();
        consume(c, new LedgerSink(c, metrics));
        venue.trade(0, 1, 100, 200, 10_000, 10);
        venue.purgeBeforeNextEvent(0);
        venue.trade(0, 1, 100, 200, 10_000, 3);
        venue.state(0, 1, SymbolState.CLOSED);
        venue.roll(0, D2);
        venue.roll(1, D2);
        consume(c, new LedgerSink(c, metrics));
        // D1 was cut at the gap (no trade seen: lines only for positions it had, none), D1's rest gets no lines
        assertEquals(0, query(c, "SELECT * FROM ledger_daily_position WHERE shard_id = 0").size());
        assertEquals(List.of(List.of(100L, 3L, 13L, true), List.of(200L, -3L, -13L, true)),
            query(c, "SELECT firm_id, ledger_qty, matcher_qty, adjusted FROM ledger_reconciliation ORDER BY firm_id"));
        assertEquals(List.of(List.of((long)D1, (long)D2)),
            query(c, "SELECT last_trading_date, first_trading_date FROM ledger_gap WHERE adopted_event_seq IS NOT NULL"));
        assertEquals(List.of(List.of(13L)),
            query(c, "SELECT quantity FROM ledger_position WHERE firm_id = 100 AND symbol_id = 1"));
        assertEquals(List.of(List.of((long)D1, true)), query(c, "SELECT trading_date, gap FROM ledger_statement_day"));
    }

    /** A trade the ledger never applied shows at the next day start: reported, not adjusted. */
    @Test
    void aReconciliationMismatchIsReportedAndNotAdjusted() throws Exception
    {
        final LedgerConfig c = config("mismatch", 1000);
        final LedgerMetrics metrics = new LedgerMetrics();
        setup();
        venue.trade(0, 1, 100, 200, 10_000, 10);
        final long dropped = venue.eventCount(0);
        venue.trade(0, 1, 100, 200, 10_000, 4);
        venue.roll(0, D2);
        venue.roll(1, D2);
        final LedgerSink inner = new LedgerSink(c, metrics);
        consume(c, new PostTradeSink()
        {
            public String name()
            {
                return inner.name();
            }

            public long[] open(final int shardCount) throws Exception
            {
                return inner.open(shardCount);
            }

            public void onEvent(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset,
                final int length) throws Exception
            {
                final boolean secondTrade = shardId == 0 && eventSeq > dropped &&
                    new io.lmb.sbe.MessageHeaderDecoder().wrap(buffer, offset).templateId() == io.lmb.sbe.TradeDecoder.TEMPLATE_ID;
                if (!secondTrade)
                {
                    inner.onEvent(shardId, eventSeq, buffer, offset, length);
                }
            }

            public int doWork(final long nowMs) throws Exception
            {
                return inner.doWork(nowMs);
            }

            public void close(final boolean clean)
            {
                inner.close(clean);
            }
        });
        assertEquals(2, metrics.reconciliationMismatches.get());
        assertEquals(List.of(List.of(100L, 10L, 14L, false, (long)D2), List.of(200L, -10L, -14L, false, (long)D2)),
            query(c, "SELECT firm_id, ledger_qty, matcher_qty, adjusted, trading_date FROM ledger_reconciliation " +
                "ORDER BY firm_id"));
        assertEquals(List.of(List.of(10L)), query(c, "SELECT quantity FROM ledger_position WHERE firm_id = 100"));
    }

    /**
     * Shard 1 is down from D1 to D4 (one DayRollover from D1 straight to D4) while shard 0 rolls every day; then both
     * jump over a weekend. Statements wait on shard 1 only while it is down, its positions are carried into the dates it
     * skipped, and no statement exists for a date nobody traded.
     */
    @Test
    void jumpingDatesAndAShardThatSkippedDatesCatchingUp() throws Exception
    {
        final LedgerConfig c = config("jump", 1000);
        final LedgerMetrics metrics = new LedgerMetrics();
        setup();
        day1Shard0();
        venue.trade(1, 2, 200, 100, 5_000, 20);
        venue.roll(0, D3);
        venue.roll(0, D4);
        consume(c, new LedgerSink(c, metrics));
        assertEquals(3, metrics.pendingStatementDates.get());
        assertEquals(0, metrics.statementDatesWaiting[0]);
        assertEquals(3, metrics.statementDatesWaiting[1]);
        assertEquals(0, query(c, "SELECT * FROM ledger_statement_day").size());

        venue.roll(1, D4);
        final int monday = 20261207;
        venue.roll(0, monday);
        venue.roll(1, monday);
        consume(c, new LedgerSink(c, metrics));
        assertEquals(0, metrics.pendingStatementDates.get());
        assertEquals(0, metrics.statementDatesWaiting[1]);
        assertEquals(List.of(List.of((long)D1), List.of((long)D2), List.of((long)D3), List.of((long)D4)),
            query(c, "SELECT trading_date FROM ledger_statement_day ORDER BY trading_date"));
        // shard 1 skipped D2 and D3: its D1 lines carried (no flows, pnl 0); D4 is its real next day
        assertEquals(List.of(List.of((long)D2, -20L, -20L, 0L, "CARRIED"), List.of((long)D3, -20L, -20L, 0L, "CARRIED")),
            query(c, "SELECT trading_date, open_qty, close_qty, pnl_day, note FROM ledger_daily_position WHERE firm_id = 100 " +
                "AND symbol_id = 2 AND trading_date IN (" + D2 + ", " + D3 + ") ORDER BY trading_date"));
        assertEquals(List.of(java.util.Arrays.asList(-20L, -20L, "PREVIOUS_CLOSE", null)),
            query(c, "SELECT open_qty, close_qty, close_source, note FROM ledger_daily_position WHERE firm_id = 100 " +
                "AND symbol_id = 2 AND trading_date = " + D4));
        // each firm's pnl_day is its change in equity across the jumps, and every day sums to 0
        assertEquals(0, query(c, "SELECT * FROM ledger_statement a JOIN ledger_statement b ON a.firm_id = b.firm_id " +
            "AND b.trading_date = (SELECT MIN(x.trading_date) FROM ledger_statement_day x WHERE x.trading_date > " +
            "a.trading_date) WHERE b.equity - a.equity <> b.pnl_day").size());
        assertEquals(0, query(c, "SELECT trading_date FROM ledger_statement GROUP BY trading_date HAVING SUM(equity) <> 0 " +
            "OR SUM(pnl_day) <> 0").size());

    }

    @Test
    void restartsFailuresAndRedeliveryGiveTheSameLedgerAsOneCleanRun() throws Exception

    {
        setup();
        day1Shard0();
        day1Shard1();
        day2();
        final LedgerConfig reference = config("reference", 1000);
        consume(reference);

        final LedgerConfig c = config("interrupted", 3);
        venue.rewind = 5;
        final AtomicLong seen = new AtomicLong();
        final PostTradeSink flaky = new PostTradeSink()
        {
            private final LedgerSink inner = new LedgerSink(c, new LedgerMetrics());

            public String name()
            {
                return inner.name();
            }

            public long[] open(final int shardCount) throws Exception
            {
                return inner.open(shardCount);
            }

            public void onEvent(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset,
                final int length) throws Exception
            {
                if (seen.incrementAndGet() % 23 == 0)
                {
                    throw new IllegalStateException("injected failure");
                }
                inner.onEvent(shardId, eventSeq, buffer, offset, length);
            }

            public int doWork(final long nowMs) throws Exception
            {
                if (seen.get() % 31 == 0)
                {
                    seen.incrementAndGet();
                    throw new IllegalStateException("injected failure before a commit");
                }
                return inner.doWork(nowMs);
            }

            public void close(final boolean clean)
            {
                inner.close(clean);
            }
        };
        consume(c, flaky);
        assertTrue(seen.get() > venue.eventCount(0) + venue.eventCount(1), "the failures forced re-reads");
        for (final String table : new String[] {"ledger_cursor", "ledger_firm", "ledger_symbol", "ledger_position",
            "ledger_day", "ledger_daily_position", "ledger_statement", "ledger_statement_day", "ledger_gap",
            "ledger_reconciliation"})
        {
            final String sql = "SELECT * FROM " + table + (table.equals("ledger_firm") ? " ORDER BY 1" : " ORDER BY 1, 2, 3");
            assertEquals(query(reference, sql), query(c, sql), table);
        }
        assertEquals(Files.readAllLines(reference.statementsDir.resolve("20261130").resolve("summary.csv")),
            Files.readAllLines(c.statementsDir.resolve("20261130").resolve("summary.csv")));
    }
}
