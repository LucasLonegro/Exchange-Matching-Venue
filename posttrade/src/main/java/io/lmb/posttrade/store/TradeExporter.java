package io.lmb.posttrade.store;

import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.PutOutcome;
import io.lmb.posttrade.PostTradeMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.zip.GZIPOutputStream;

/**
 * Daily trade files and trade store retention, on its own thread (never the sink's), over its own JDBC connection.
 *
 * <p>A trading date D is over once every shard's committed trade-store cursor ({@code pt_cursor.trading_date}) is
 * later than D (the ledger's statement rule). Each pass exports the dates that are over, have rows and are not in
 * {@code pt_export_day}, oldest first: {@code trades/<yyyymmdd>/firm-<id>.csv.gz} per firm with fills and
 * {@code trades/<yyyymmdd>/tape.csv.gz}, each {@code putIfAbsent} with the SHA-256 of the uncompressed CSV, so a re-run
 * is idempotent. A store error stops the pass (later dates wait: order is kept) and the next pass retries with
 * backoff. A CONFLICT leaves the date not done (ERROR, counted) and the pass goes on with the later dates.
 *
 * <p>Then retention: a date is purgeable when it is exported and more than {@code retentionDays} calendar days before
 * the latest trading date in the store (max {@code pt_cursor.trading_date}; not the wall clock). Date 0 (before the
 * first roll) is purgeable once exported. With {@code purgeEnabled} its pt_trade/pt_fill rows are deleted, one
 * transaction per date; without, the dates and row counts that would go are logged once per trading day.
 */
public final class TradeExporter implements AutoCloseable
{
    private static final Logger LOG = LoggerFactory.getLogger(TradeExporter.class);
    private static final DateTimeFormatter YYYYMMDD = DateTimeFormatter.BASIC_ISO_DATE;
    private static final long MAX_BACKOFF_MS = 300_000;
    private static final int FETCH_SIZE = 10_000;
    /** PostgreSQL session advisory lock key ("LMBPTEXP") serialising export/retention across posttrade replicas. */
    private static final long PG_ADVISORY_LOCK_KEY = 0x4C4D425054455850L;

    static final String FIRM_HEADER =
        "time_utc,ts_ns,shard,symbol_id,side,price_cents,quantity,cl_ord_id,exec_id,liquidity";
    static final String TAPE_HEADER = "time_utc,ts_ns,symbol_id,price_cents,quantity,aggressor_side,auction";

    /** Opens the export bucket (called lazily, again after a failure). */
    @FunctionalInterface
    public interface StoreOpener
    {
        ObjectStore open() throws IOException;
    }

    private final String url;
    private final String user;
    private final String password;
    private final String consumer;
    private final StoreOpener opener;
    private final Path tmpDir;
    private final boolean exportEnabled;
    private final int retentionDays;
    private final boolean purgeEnabled;
    private final PostTradeMetrics metrics;
    private final Set<String> conflictsReported = new HashSet<>();
    private final Object lifecycleLock = new Object();
    private final Object passLock = new Object();

    private Connection connection;
    private boolean postgres;
    private ObjectStore store;
    private int lastReportedLatest = -1;
    private Thread thread;
    private volatile boolean running;

    public TradeExporter(
        final String url, final String user, final String password, final String consumer, final StoreOpener opener,
        final Path tmpDir, final boolean exportEnabled, final int retentionDays, final boolean purgeEnabled,
        final PostTradeMetrics metrics)
    {
        this.url = url;
        this.user = user;
        this.password = password;
        this.consumer = consumer;
        this.opener = opener;
        this.tmpDir = tmpDir;
        this.exportEnabled = exportEnabled;
        this.retentionDays = retentionDays;
        this.purgeEnabled = purgeEnabled;
        this.metrics = metrics;
    }

    /** Runs {@link #pass()} every {@code intervalMs} (first after one interval), backing off from 1 s on failures. */
    public TradeExporter start(final long intervalMs)
    {
        if (intervalMs <= 0)
        {
            throw new IllegalArgumentException("export intervalMs must be positive: " + intervalMs);
        }
        synchronized (lifecycleLock)
        {
            running = true;
            thread = new Thread(() -> loop(intervalMs), "posttrade-export");
            thread.setDaemon(true);
            thread.start();
        }
        return this;
    }

    private void loop(final long intervalMs)
    {
        long delay = intervalMs;
        long backoff = 1000;
        while (running)
        {
            try
            {
                Thread.sleep(delay);
            }
            catch (final InterruptedException e)
            {
                return;
            }
            if (!running)
            {
                return;
            }
            if (pass())
            {
                delay = intervalMs;
                backoff = 1000;
            }
            else
            {
                delay = backoff;
                backoff = Math.min(MAX_BACKOFF_MS, backoff * 2);
            }
        }
    }

    /** One export pass then the retention check. Never throws; false = failed (WARN logged, counted). */
    public boolean pass()
    {
        synchronized (passLock)
        {
            boolean locked = false;
            try
            {
                connect();
                if (postgres)
                {
                    locked = tryPgAdvisoryLock();
                    if (!locked)
                    {
                        LOG.debug("trade export: another posttrade instance holds the export lock; skipping pass");
                        return true;
                    }
                }
                if (exportEnabled)
                {
                    exportDays();
                }
                retention();
                return true;
            }
            catch (final IOException | SQLException | RuntimeException e)
            {
                metrics.exportFailures.incrementAndGet();
                LOG.warn("trade export pass failed (retrying with backoff): {}", e.toString());
                closeQuietly();
                return false;
            }
            finally
            {
                if (locked && connection != null)
                {
                    releasePgAdvisoryLock();
                }
            }
        }
    }

    private void connect() throws SQLException
    {
        if (connection == null)
        {
            connection = DriverManager.getConnection(TradeStore.jdbcUrl(url), user, password);
            connection.setAutoCommit(false);
            final String product = connection.getMetaData().getDatabaseProductName();
            postgres = product != null && product.toLowerCase(Locale.ROOT).contains("postgres");
        }
    }

    private boolean tryPgAdvisoryLock() throws SQLException
    {
        try (PreparedStatement ps = connection.prepareStatement("SELECT pg_try_advisory_lock(?)"))
        {
            ps.setLong(1, PG_ADVISORY_LOCK_KEY);
            try (ResultSet rs = ps.executeQuery())
            {
                final boolean got = rs.next() && rs.getBoolean(1);
                connection.commit();
                return got;
            }
        }
    }

    private void releasePgAdvisoryLock()
    {
        try (PreparedStatement ps = connection.prepareStatement("SELECT pg_advisory_unlock(?)"))
        {
            ps.setLong(1, PG_ADVISORY_LOCK_KEY);
            try (ResultSet rs = ps.executeQuery())
            {
                rs.next();
            }
            connection.commit();
        }
        catch (final SQLException e)
        {
            LOG.debug("trade export: could not release advisory lock", e);
        }
    }

    private void exportDays() throws IOException, SQLException
    {
        final int over = minCursorDate();
        final List<Integer> pending = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(
            "SELECT d FROM (SELECT DISTINCT trading_date AS d FROM pt_trade WHERE trading_date < ? UNION " +
            "SELECT DISTINCT trading_date AS d FROM pt_fill WHERE trading_date < ?) x " +
            "WHERE d NOT IN (SELECT trading_date FROM pt_export_day) ORDER BY d"))
        {
            ps.setInt(1, over);
            ps.setInt(2, over);
            try (ResultSet rs = ps.executeQuery())
            {
                while (rs.next())
                {
                    pending.add(rs.getInt(1));
                }
            }
        }
        connection.commit();
        metrics.exportPendingDays.set(pending.size());
        metrics.exportLastDate.set(scalar("SELECT COALESCE(MAX(trading_date), 0) FROM pt_export_day"));
        if (pending.isEmpty())
        {
            return;
        }
        if (store == null)
        {
            store = opener.open();
        }
        Files.createDirectories(tmpDir);
        for (final int date : pending)
        {
            if (exportDay(date))
            {
                metrics.exportPendingDays.decrementAndGet();
                metrics.exportLastDate.set(Math.max(metrics.exportLastDate.get(), date));
            }
        }
    }

    /** Exports one date; true = done and recorded. IOException = store down: the pass stops. */
    private boolean exportDay(final int date) throws IOException, SQLException
    {
        final String prefix = "trades/" + dateString(date) + "/";
        final TreeMap<Integer, CsvFile> firms = new TreeMap<>();
        CsvFile tape = null;
        try
        {
            long fills = 0;
            final int prevIsolation = connection.getTransactionIsolation();
            if (prevIsolation != Connection.TRANSACTION_REPEATABLE_READ)
            {
                connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            }
            try
            {
                CsvFile currentFirmFile = null;
                int currentFirm = Integer.MIN_VALUE;
                try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT firm_id, ts_ns, shard_id, symbol_id, side, last_px, last_qty, cl_ord_id, exec_id, liquidity " +
                    "FROM pt_fill WHERE trading_date = ? ORDER BY firm_id, ts_ns, shard_id, event_seq"))
                {
                    ps.setFetchSize(FETCH_SIZE);
                    ps.setInt(1, date);
                    try (ResultSet rs = ps.executeQuery())
                    {
                        while (rs.next())
                        {
                            final int firm = rs.getInt(1);
                            if (firm != currentFirm)
                            {
                                if (currentFirmFile != null)
                                {
                                    currentFirmFile.finish(); // close FD and native Deflater before opening the next firm
                                }
                                currentFirm = firm;
                                currentFirmFile = new CsvFile(tmpDir.resolve("firm-" + firm + ".csv.gz"), FIRM_HEADER);
                                firms.put(firm, currentFirmFile);
                            }
                            final long ts = rs.getLong(2);
                            currentFirmFile.row(time(ts) + ',' + ts + ',' + rs.getInt(3) + ',' + rs.getInt(4) + ',' +
                                rs.getString(5) + ',' + rs.getLong(6) + ',' + rs.getLong(7) + ',' + rs.getLong(8) + ',' +
                                csv(rs.getString(9)) + ',' + rs.getString(10));
                            fills++;
                        }
                    }
                }
                if (currentFirmFile != null)
                {
                    currentFirmFile.finish();
                }
                tape = new CsvFile(tmpDir.resolve("tape.csv.gz"), TAPE_HEADER);
                try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT ts_ns, symbol_id, price, quantity, aggressor_side, is_auction FROM pt_trade " +
                    "WHERE trading_date = ? ORDER BY ts_ns, shard_id, event_seq"))
                {
                    ps.setFetchSize(FETCH_SIZE);
                    ps.setInt(1, date);
                    try (ResultSet rs = ps.executeQuery())
                    {
                        while (rs.next())
                        {
                            final long ts = rs.getLong(1);
                            final String aggressor = rs.getString(5);
                            tape.row(time(ts) + ',' + ts + ',' + rs.getInt(2) + ',' + rs.getLong(3) + ',' + rs.getLong(4) +
                                ',' + (aggressor == null ? "" : aggressor.trim()) + ',' + (rs.getBoolean(6) ? 'Y' : 'N'));
                        }
                    }
                }
                tape.finish();
                connection.commit();
            }
            finally
            {
                if (prevIsolation != Connection.TRANSACTION_REPEATABLE_READ)
                {
                    connection.setTransactionIsolation(prevIsolation);
                }
            }

            boolean done = true;
            for (final Map.Entry<Integer, CsvFile> e : firms.entrySet())
            {
                done &= put(prefix + "firm-" + e.getKey() + ".csv.gz", e.getValue(), date);
            }
            done &= put(prefix + "tape.csv.gz", tape, date);
            if (!done)
            {
                return false;
            }
            try (PreparedStatement ps = connection.prepareStatement(
                "INSERT INTO pt_export_day (trading_date, trades, fills, firms, exported_ts_ns) VALUES (?, ?, ?, ?, ?) " +
                "ON CONFLICT DO NOTHING"))
            {
                ps.setInt(1, date);
                ps.setLong(2, tape.rows);
                ps.setLong(3, fills);
                ps.setInt(4, firms.size());
                ps.setLong(5, System.currentTimeMillis() * 1_000_000L);
                ps.executeUpdate();
            }
            connection.commit();
            LOG.info("trade export: {} done ({} trades, {} fills, {} firms) in bucket {}", dateString(date), tape.rows,
                fills, firms.size(), store.bucket());
            return true;
        }
        finally
        {
            for (final CsvFile f : firms.values())
            {
                f.delete();
            }
            if (tape != null)
            {
                tape.delete();
            }
        }
    }

    private boolean put(final String key, final CsvFile file, final int date) throws IOException
    {
        final String sha = file.finish();
        final PutOutcome outcome = store.putIfAbsent(key, file.path, sha,
            Map.of("trading-date", dateString(date), "rows", Long.toString(file.rows)));
        if (outcome == PutOutcome.CONFLICT)
        {
            if (conflictsReported.add(key))
            {
                metrics.exportConflicts.incrementAndGet();
                LOG.error("trade export: {}/{} exists with different content; trading date {} stays not exported " +
                    "(its rows are never purged) until an operator resolves it", store.bucket(), key, dateString(date));
            }
            return false;
        }
        if (outcome == PutOutcome.UPLOADED)
        {
            metrics.exportFiles.incrementAndGet();
        }
        return true;
    }

    private void retention() throws SQLException
    {
        final int latest = scalarInt(
            "SELECT COALESCE(MAX(trading_date), 0) FROM pt_cursor WHERE consumer = ?", consumer);
        if (latest <= 0)
        {
            metrics.storePurgeableRows.set(0);
            return;
        }
        final List<Integer> candidates = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(
            "SELECT trading_date FROM pt_export_day ORDER BY trading_date");
            ResultSet rs = ps.executeQuery())
        {
            while (rs.next())
            {
                final int date = rs.getInt(1);
                if (purgeable(date, latest))
                {
                    candidates.add(date);
                }
            }
        }
        connection.commit();
        if (purgeEnabled)
        {
            for (final int date : candidates)
            {
                final int trades = delete("DELETE FROM pt_trade WHERE trading_date = ?", date);
                final int fills = delete("DELETE FROM pt_fill WHERE trading_date = ?", date);
                connection.commit();
                if (trades + fills > 0)
                {
                    metrics.storePurgedRows.addAndGet(trades + fills);
                    LOG.info("trade store retention: deleted trading date {} ({} trades, {} fills; latest date {}, " +
                        "retention {} days)", dateString(date), trades, fills, dateString(latest), retentionDays);
                }
            }
            metrics.storePurgeableRows.set(0);
            return;
        }
        long rows = 0;
        final StringBuilder dates = new StringBuilder();
        for (final int date : candidates)
        {
            final long trades = countForDate("SELECT COUNT(*) FROM pt_trade WHERE trading_date = ?", date);
            final long fills = countForDate("SELECT COUNT(*) FROM pt_fill WHERE trading_date = ?", date);
            if (trades + fills > 0)
            {
                rows += trades + fills;
                dates.append(dates.isEmpty() ? "" : ", ").append(dateString(date)).append(" (")
                    .append(trades).append(" trades, ").append(fills).append(" fills)");
            }
        }
        connection.commit();
        metrics.storePurgeableRows.set(rows);
        if (rows > 0 && latest != lastReportedLatest)
        {
            lastReportedLatest = latest;
            LOG.info("trade store retention disabled (lmb.posttrade.tradestore.purgeEnabled=false); would delete {}",
                dates);
        }
    }

    private long countForDate(final String sql, final int date) throws SQLException
    {
        try (PreparedStatement ps = connection.prepareStatement(sql))
        {
            ps.setInt(1, date);
            try (ResultSet rs = ps.executeQuery())
            {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    /** More than retentionDays calendar days before the latest trading date; date 0 = before the first roll. */
    boolean purgeable(final int date, final int latest)
    {
        if (latest <= 0)
        {
            return false;
        }
        if (date <= 0)
        {
            return true;
        }
        return ChronoUnit.DAYS.between(parse(date), parse(latest)) > retentionDays;
    }

    private int delete(final String sql, final int date) throws SQLException
    {
        try (PreparedStatement ps = connection.prepareStatement(sql))
        {
            ps.setInt(1, date);
            return ps.executeUpdate();
        }
    }

    /** Smallest committed trading date over this consumer's shards (0 if none): dates before it are over. */
    private int minCursorDate() throws SQLException
    {
        return scalarInt("SELECT COALESCE(MIN(trading_date), 0) FROM pt_cursor WHERE consumer = ?", consumer);
    }

    private int scalarInt(final String sql, final String arg) throws SQLException
    {
        try (PreparedStatement ps = connection.prepareStatement(sql))
        {
            ps.setString(1, arg);
            try (ResultSet rs = ps.executeQuery())
            {
                final int v = rs.next() ? rs.getInt(1) : 0;
                connection.commit();
                return v;
            }
        }
    }

    private long scalar(final String sql) throws SQLException
    {
        try (PreparedStatement ps = connection.prepareStatement(sql); ResultSet rs = ps.executeQuery())
        {
            final long v = rs.next() ? rs.getLong(1) : 0;
            connection.commit();
            return v;
        }
    }

    private static LocalDate parse(final int date)
    {
        return LocalDate.parse(String.format("%08d", date), YYYYMMDD);
    }

    static String dateString(final int date)
    {
        return String.format("%08d", date);
    }

    private static String time(final long tsNs)
    {
        return Instant.ofEpochSecond(Math.floorDiv(tsNs, 1_000_000_000L), Math.floorMod(tsNs, 1_000_000_000L))
            .toString();
    }

    private static String csv(final String s)
    {
        if (s == null)
        {
            return "";
        }
        return s.indexOf(',') < 0 && s.indexOf('"') < 0 && s.indexOf('\n') < 0 && s.indexOf('\r') < 0 ?
            s : '"' + s.replace("\"", "\"\"") + '"';
    }

    @Override
    public void close()
    {
        final Thread t;
        synchronized (lifecycleLock)
        {
            running = false;
            t = thread;
            thread = null;
        }
        if (t != null)
        {
            t.interrupt();
            try
            {
                t.join(10_000);
            }
            catch (final InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }
        if (t == null || !t.isAlive())
        {
            synchronized (passLock)
            {
                closeQuietly();
            }
        }
        else
        {
            LOG.warn("trade export: worker thread still running after 10 s shutdown wait");
        }
    }

    private void closeQuietly()
    {
        if (connection != null)
        {
            try
            {
                connection.rollback();
            }
            catch (final SQLException e)
            {
                LOG.debug("trade export: rollback failed", e);
            }
            try
            {
                connection.close();
            }
            catch (final SQLException e)
            {
                LOG.debug("trade export: connection close failed", e);
            }
            connection = null;
            postgres = false;
        }
        if (store != null)
        {
            try
            {
                store.close();
            }
            catch (final RuntimeException e)
            {
                LOG.debug("trade export: store close failed", e);
            }
            finally
            {
                store = null;
            }
        }
    }

    /** A gzipped CSV being written, with the SHA-256 of its uncompressed bytes. */
    private static final class CsvFile
    {
        final Path path;
        final MessageDigest digest;
        final BufferedWriter out;
        long rows;
        String sha;

        CsvFile(final Path path, final String header) throws IOException
        {
            this.path = path;
            try
            {
                digest = MessageDigest.getInstance("SHA-256");
            }
            catch (final NoSuchAlgorithmException e)
            {
                throw new IllegalStateException(e);
            }
            OutputStream raw = null;
            BufferedWriter writer = null;
            try
            {
                raw = Files.newOutputStream(path);
                final OutputStream gz = new GZIPOutputStream(raw, 65536);
                writer = new BufferedWriter(new OutputStreamWriter(new DigestOutputStream(gz, digest), StandardCharsets.UTF_8));
                writer.write(header);
                writer.write('\n');
                this.out = writer;
            }
            catch (final IOException | RuntimeException e)
            {
                try
                {
                    if (writer != null)
                    {
                        writer.close();
                    }
                    else if (raw != null)
                    {
                        raw.close();
                    }
                }
                catch (final IOException ignored)
                {
                    // suppress secondary close failure
                }
                try
                {
                    Files.deleteIfExists(path);
                }
                catch (final IOException ignored)
                {
                    // suppress secondary delete failure
                }
                throw e;
            }
        }

        void row(final String line) throws IOException
        {
            out.write(line);
            out.write('\n');
            rows++;
        }

        String finish() throws IOException
        {
            if (sha == null)
            {
                out.close();
                sha = HexFormat.of().formatHex(digest.digest());
            }
            return sha;
        }

        void delete()
        {
            if (sha == null)
            {
                try
                {
                    out.close();
                }
                catch (final IOException e)
                {
                    LOG.debug("trade export: could not close {}", path, e);
                }
            }
            try
            {
                Files.deleteIfExists(path);
            }
            catch (final IOException e)
            {
                LOG.debug("trade export: could not delete {}", path, e);
            }
        }
    }
}
