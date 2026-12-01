package io.lmb.ledger;

import io.lmb.api.PostTradeSink;
import io.lmb.common.Events;
import io.lmb.sbe.ClosingPriceDecoder;
import io.lmb.sbe.CommandAppliedDecoder;
import io.lmb.sbe.DayRolledDecoder;
import io.lmb.sbe.DayRolloverDecoder;
import io.lmb.sbe.MessageHeaderDecoder;
import io.lmb.sbe.PositionCarriedDecoder;
import io.lmb.sbe.RiskLimitAppliedDecoder;
import io.lmb.sbe.SymbolDefinedDecoder;
import io.lmb.sbe.SymbolState;
import io.lmb.sbe.TradeDecoder;
import org.agrona.DirectBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The ledger as a {@link PostTradeSink}: consumes every shard's event stream and keeps, per firm and symbol, the
 * position, average cost, realised PnL and cash; at each DayRolled it marks the shard's positions to the official
 * close (the last ClosingPrice of the day) and writes the day's statement lines; once every shard has ended a
 * trading day it writes each firm's daily statement and the statement files.
 *
 * <p>Inputs: Trade (both sides; one record per match), ClosingPrice, DayRolled, SymbolDefined (ticker, shard,
 * removal) and RiskLimitApplied (the firm list). Nothing else in the stream changes the ledger, and the ledger
 * needs no other source: it never reads the control plane.
 *
 * <p>Exactly-once: the whole state is in memory, loaded at {@link #open}; every commit writes what changed together
 * with the per-shard cursors in one transaction. A failure rolls back and the runner reopens from the committed
 * cursors, so the state is always that of a prefix of each shard's stream. A position depends only on its symbol's
 * shard, and a firm statement only on lines that are final, so the result does not depend on how the shards'
 * streams interleave.
 *
 * <p>Day starts: the PositionCarried events of a shard's day-start header (after DayRolled, up to the rollover's
 * CommandApplied) are the matcher's positions in that shard's symbols; they are compared with the ledger's (absent =
 * 0) and a difference is logged, counted and written to {@code ledger_reconciliation}. Gaps ({@link #onGap}: the
 * cursor was older than the retained stream): the day the ledger was in is closed with what it saw (lines noted GAP),
 * the gap is written to {@code ledger_gap}, and at the first day start seen after it (a header after a DayRolled, or
 * the retained stream starting with a header) the ledger adopts the matcher's positions ({@link Position#adjust}).
 * No commit falls inside a day-start header, so a restart never resumes in the middle of one.
 */
final class LedgerSink implements PostTradeSink
{
    private static final Logger LOG = LoggerFactory.getLogger(LedgerSink.class);

    private final LedgerConfig config;
    private final LedgerMetrics metrics;
    private final StatementWriter statements;

    private final MessageHeaderDecoder header = new MessageHeaderDecoder();
    private final TradeDecoder trade = new TradeDecoder();
    private final ClosingPriceDecoder closing = new ClosingPriceDecoder();
    private final DayRolledDecoder rolled = new DayRolledDecoder();
    private final SymbolDefinedDecoder defined = new SymbolDefinedDecoder();
    private final RiskLimitAppliedDecoder limit = new RiskLimitAppliedDecoder();
    private final PositionCarriedDecoder carriedDecoder = new PositionCarriedDecoder();
    private final CommandAppliedDecoder applied = new CommandAppliedDecoder();

    private Connection connection;
    private LedgerStore store;

    // state (valid between open and close)
    private long[] cursor;
    private int[] tradingDate;
    /** False after a gap until an event tells the shard's trading date; tradingDate is then the last date known. */
    private boolean[] dateKnown;
    private boolean[] shardDirty;
    /** A gap of the shard waits for a day start whose positions the ledger adopts (durable: ledger_gap). */
    private boolean[] awaitingAdoption;
    /** Between DayRolled and the rollover's CommandApplied: collecting the header's PositionCarried. */
    private boolean[] inHeader;
    /** From a gap to the first CommandApplied: the tail of a log entry, a day-start header if only header events. */
    private boolean[] afterGap;
    private boolean[] afterGapHeaderOnly;
    /** onGap was called: handled at the next event (its timestamp makes the gap row deterministic). */
    private boolean[] gapPending;
    private long[] gapLastSeq;
    private List<LinkedHashMap<Long, Long>> carried;
    private final List<LedgerStore.Mismatch> newMismatches = new ArrayList<>();
    /** Gap rows and their updates, in order. */
    private final List<StoreOp> gapOps = new ArrayList<>();
    private String waitingLog = "";
    /** Firm id to the first trading date on which some shard saw it (the earliest over all shards). */
    private final TreeMap<Integer, FirmRow> firms = new TreeMap<>();
    private final TreeMap<Integer, SymbolRow> symbols = new TreeMap<>();
    private final Map<Long, Position> positions = new HashMap<>();
    private final List<Position.DailyPosition> newLines = new ArrayList<>();
    private final List<long[]> newDays = new ArrayList<>();
    /** Trading dates some shard has ended and whose firm statements are not written yet, with the latest end time. */
    private final TreeMap<Integer, Long> pendingDates = new TreeMap<>();
    private int pendingEvents;
    private long nextCommitMs;

    LedgerSink(final LedgerConfig config, final LedgerMetrics metrics)
    {
        this.config = config;
        this.metrics = metrics;
        this.statements = new StatementWriter(config.statementsDir);
    }

    @Override
    public String name()
    {
        return "ledger";
    }

    @Override
    public long[] open(final int shardCount) throws SQLException, IOException
    {
        connection = DriverManager.getConnection(jdbcUrl(config.dbUrl), config.dbUser, config.dbPassword);
        store = new LedgerStore(connection);
        store.createSchema();
        connection.setAutoCommit(false);
        cursor = new long[shardCount];
        tradingDate = new int[shardCount];
        dateKnown = new boolean[shardCount];
        shardDirty = new boolean[shardCount];
        awaitingAdoption = new boolean[shardCount];
        inHeader = new boolean[shardCount];
        afterGap = new boolean[shardCount];
        afterGapHeaderOnly = new boolean[shardCount];
        gapPending = new boolean[shardCount];
        gapLastSeq = new long[shardCount];
        carried = new ArrayList<>();
        for (int s = 0; s < shardCount; s++)
        {
            carried.add(new LinkedHashMap<>());
        }
        newMismatches.clear();
        gapOps.clear();
        firms.clear();
        symbols.clear();
        positions.clear();
        newLines.clear();
        newDays.clear();
        pendingDates.clear();
        store.loadCursors(shardCount, cursor, tradingDate, dateKnown);
        for (final int s : store.shardsAwaitingAdoption())
        {
            if (s < shardCount)
            {
                awaitingAdoption[s] = true;
            }
        }
        for (final FirmRow f : store.loadFirms())
        {
            firms.put(f.firmId, f);
        }
        for (final SymbolRow s : store.loadSymbols())
        {
            symbols.put(s.symbolId, s);
        }
        for (final Position p : store.loadPositions())
        {
            positions.put(Position.key(p.firmId, p.symbolId), p);
            symbol(p.symbolId, p.shardId).positions.add(p);
        }
        pendingDates.putAll(store.loadPendingDates());
        connection.commit();
        metrics.pendingStatementDates.set(pendingDates.size());
        updateWaiting();
        pendingEvents = 0;
        nextCommitMs = 0;
        for (final int date : store.statementDates())
        {
            if (!statements.exists(date))
            {
                statements.write(store, date);
                metrics.statementFiles.incrementAndGet();
            }
        }
        connection.commit();
        LOG.info("ledger open ({}): {} firms, {} symbols, {} positions, trading dates {}", config.dbUrl, firms.size(),
            symbols.size(), positions.size(), java.util.Arrays.toString(tradingDate));
        return cursor.clone();
    }

    @Override
    public void onEvent(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset, final int length)
    {
        header.wrap(buffer, offset);
        final int templateId = header.templateId();
        if (gapPending[shardId])
        {
            startGap(shardId, eventSeq, Events.timestampNs(buffer, offset));
        }
        if (afterGap[shardId] && templateId != SymbolDefinedDecoder.TEMPLATE_ID &&
            templateId != PositionCarriedDecoder.TEMPLATE_ID && templateId != CommandAppliedDecoder.TEMPLATE_ID)
        {
            afterGapHeaderOnly[shardId] = false;
        }
        switch (templateId)
        {
            case TradeDecoder.TEMPLATE_ID -> onTrade(shardId, eventSeq, buffer, offset);
            case ClosingPriceDecoder.TEMPLATE_ID -> onClosingPrice(shardId, buffer, offset);
            case DayRolledDecoder.TEMPLATE_ID -> onDayRolled(shardId, eventSeq, buffer, offset);
            case SymbolDefinedDecoder.TEMPLATE_ID -> onSymbolDefined(shardId, buffer, offset);
            case PositionCarriedDecoder.TEMPLATE_ID -> onPositionCarried(shardId, buffer, offset);
            case CommandAppliedDecoder.TEMPLATE_ID -> onCommandApplied(shardId, eventSeq, buffer, offset);
            case RiskLimitAppliedDecoder.TEMPLATE_ID ->
            {
                limit.wrapAndApplyHeader(buffer, offset, header);
                firm((int)limit.firmId(), shardId);
            }
            default ->
            {
            }
        }
        cursor[shardId] = eventSeq;
        shardDirty[shardId] = true;
        pendingEvents++;
    }

    private void onTrade(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset)
    {
        trade.wrapAndApplyHeader(buffer, offset, header);
        final int symbolId = (int)trade.symbolId();
        final long price = trade.price();
        final long qty = trade.quantity();
        final int buyer = (int)trade.buyFirmId();
        final int seller = (int)trade.sellFirmId();
        final SymbolRow s = symbol(symbolId, shardId);
        firm(buyer, shardId);
        firm(seller, shardId);
        final Position b = position(buyer, s);
        b.fill(true, price, qty);
        b.lastEventSeq = eventSeq;
        final Position a = position(seller, s);
        a.fill(false, price, qty);
        a.lastEventSeq = eventSeq;
        metrics.trades.incrementAndGet();
    }

    private void onClosingPrice(final int shardId, final DirectBuffer buffer, final int offset)
    {
        closing.wrapAndApplyHeader(buffer, offset, header);
        final SymbolRow s = symbol((int)closing.symbolId(), shardId);
        s.closePrice = closing.price();
        s.closeSource = closing.source().name();
        s.closeDate = closing.tradingDate();
        s.dirty = true;
        if (!dateKnown[shardId])
        {
            learnDate(shardId, closing.tradingDate());
        }
    }

    /** The shard's trading day ends: mark its positions to the official close and write the day's lines. */
    private void onDayRolled(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset)
    {
        rolled.wrapAndApplyHeader(buffer, offset, header);
        final int closingDate = tradingDate[shardId];
        final long ts = Events.timestampNs(buffer, offset);
        // The first DayRollover starts the first trading day; it ends none. Anything traded before it is carried into
        // that day (its lines show it as bought or sold that day, from an opening position of 0). A day seen after a
        // gap, before the matcher's positions were adopted, or whose date is unknown, gets no lines either.
        final boolean writeLines = closingDate != 0 && dateKnown[shardId] && !awaitingAdoption[shardId];
        if (closingDate != 0 && !writeLines)
        {
            LOG.warn("ledger: shard {} ends a trading day after a gap ({}): no statement lines for it", shardId,
                awaitingAdoption[shardId] ? "positions not adopted yet" : "its date is unknown");
        }
        endDay(shardId, closingDate, writeLines, null, eventSeq, ts);
        if (dateKnown[shardId])
        {
            tradingDate[shardId] = rolled.tradingDate();
        }
        else
        {
            learnDate(shardId, rolled.tradingDate());
        }
        inHeader[shardId] = true;
        afterGap[shardId] = false;
        carried.get(shardId).clear();
    }

    /**
     * Ends the shard's day {@code closingDate}: promotes each symbol's last close of that date to its mark and closes
     * the day of every position (its statement line, written when {@code writeLines}, noted {@code note} if given).
     */
    private void endDay(final int shardId, final int closingDate, final boolean writeLines, final String note,
        final long eventSeq, final long ts)
    {
        for (final SymbolRow s : symbols.values())
        {
            if (s.shardId != shardId)
            {
                continue;
            }
            if (s.closeDate != null && s.closeDate == closingDate)
            {
                // the last ClosingPrice of the day is the official close (a null price, source NONE, keeps the mark)
                if (s.closePrice != Ledger.NULL_PRICE)
                {
                    s.markPrice = s.closePrice;
                    s.markSource = s.closeSource;
                    s.markDate = closingDate;
                }
            }
            s.closePrice = Ledger.NULL_PRICE;
            s.closeSource = null;
            s.closeDate = null;
            s.dirty = true;
            final String source = s.markPrice == Ledger.NULL_PRICE ? "NONE" :
                s.markDate != null && s.markDate == closingDate ? s.markSource : "PREVIOUS_MARK";
            for (final Position p : s.positions)
            {
                if (note != null)
                {
                    p.dayNote = note;
                }
                final Position.DailyPosition line = p.closeDay(closingDate, s.markPrice, source);
                if (writeLines)
                {
                    newLines.add(line);
                }
            }
        }
        if (writeLines)
        {
            newDays.add(new long[] {shardId, closingDate, eventSeq, ts});
            pendingDates.merge(closingDate, ts, Math::max);
            metrics.daysClosed.incrementAndGet();
        }
    }

    @Override
    public void onGap(final int shardId, final long lastEventSeq, final long firstEventSeq)
    {
        gapPending[shardId] = true;
        gapLastSeq[shardId] = lastEventSeq;
    }

    /**
     * The shard's events after gapLastSeq up to {@code firstSeq - 1} are lost. The day the ledger was in ends with
     * what it saw (lines noted GAP), the gap is recorded, and the ledger waits for a day start to adopt the matcher's
     * positions; the shard's trading date is unknown until an event tells it.
     */
    private void startGap(final int shardId, final long firstSeq, final long ts)
    {
        gapPending[shardId] = false;
        final long lastSeq = gapLastSeq[shardId];
        final int lastDate = tradingDate[shardId];
        if (lastDate != 0 && dateKnown[shardId] && !awaitingAdoption[shardId])
        {
            endDay(shardId, lastDate, true, "GAP", lastSeq, ts);
        }
        gapOps.add(st -> st.insertGap(shardId, lastSeq, firstSeq, lastDate, ts));
        awaitingAdoption[shardId] = true;
        dateKnown[shardId] = false;
        inHeader[shardId] = false;
        afterGap[shardId] = true;
        afterGapHeaderOnly[shardId] = true;
        carried.get(shardId).clear();
        shardDirty[shardId] = true;
        metrics.gaps.incrementAndGet();
        LOG.warn("ledger: shard {}: events {}..{} are lost (trading date {} onwards): cash and PnL of that period are " +
            "unknown; the matcher's positions are adopted at the next day start", shardId, lastSeq + 1, firstSeq - 1,
            lastDate);
    }

    /**
     * The shard's trading date is known again. Once the positions are adopted it ends the range of the shard's gaps
     * (before that, the adoption's day ends it).
     */
    private void learnDate(final int shardId, final int date)
    {
        tradingDate[shardId] = date;
        dateKnown[shardId] = true;
        shardDirty[shardId] = true;
        if (!awaitingAdoption[shardId])
        {
            gapOps.add(st -> st.endGaps(shardId, date));
        }
    }

    private void onPositionCarried(final int shardId, final DirectBuffer buffer, final int offset)
    {
        if (!inHeader[shardId] && !afterGap[shardId])
        {
            return; // only part of a day-start header
        }
        carriedDecoder.wrapAndApplyHeader(buffer, offset, header);
        carried.get(shardId).put(Position.key((int)carriedDecoder.firmId(), (int)carriedDecoder.symbolId()),
            carriedDecoder.netPosition());
        if (!dateKnown[shardId])
        {
            learnDate(shardId, carriedDecoder.tradingDate());
        }
    }

    private void onCommandApplied(final int shardId, final long eventSeq, final DirectBuffer buffer, final int offset)
    {
        if (inHeader[shardId])
        {
            inHeader[shardId] = false;
            reconcile(shardId, eventSeq, awaitingAdoption[shardId]);
        }
        else if (afterGap[shardId])
        {
            afterGap[shardId] = false;
            applied.wrapAndApplyHeader(buffer, offset, header);
            if (afterGapHeaderOnly[shardId] && applied.commandTemplateId() == DayRolloverDecoder.TEMPLATE_ID)
            {
                reconcile(shardId, eventSeq, true); // the retained stream starts with a day-start header
            }
            else
            {
                LOG.info("ledger: shard {} resumed inside a trading day after a gap; adopting positions at the next " +
                    "day start", shardId);
            }
        }
        carried.get(shardId).clear();
    }

    /**
     * Compares every ledger position of the shard's symbols with the header's PositionCarried (absent = 0). With
     * {@code adopt} (after a gap) the ledger takes the matcher's quantity, booked as an adjustment at the last mark.
     */
    private void reconcile(final int shardId, final long eventSeq, final boolean adopt)
    {
        final LinkedHashMap<Long, Long> matcher = carried.get(shardId);
        final int date = dateKnown[shardId] ? tradingDate[shardId] : 0;
        int mismatches = 0;
        for (final SymbolRow s : symbols.values())
        {
            if (s.shardId != shardId)
            {
                continue;
            }
            for (final Position p : s.positions)
            {
                final Long m = matcher.remove(Position.key(p.firmId, p.symbolId));
                if (mismatch(shardId, eventSeq, date, p, s, m == null ? 0 : m, adopt))
                {
                    mismatches++;
                }
            }
        }
        for (final Map.Entry<Long, Long> e : matcher.entrySet())
        {
            final int firmId = (int)(e.getKey() >> 32);
            final SymbolRow s = symbol((int)(long)e.getKey(), shardId);
            firm(firmId, shardId);
            if (mismatch(shardId, eventSeq, date, position(firmId, s), s, e.getValue(), adopt))
            {
                mismatches++;
            }
        }
        matcher.clear();
        metrics.reconciliations.incrementAndGet();
        if (adopt)
        {
            awaitingAdoption[shardId] = false;
            gapOps.add(st -> st.adoptGaps(shardId, eventSeq));
            if (date != 0)
            {
                gapOps.add(st -> st.endGaps(shardId, date));
            }

            metrics.adjustedPositions.addAndGet(mismatches);
            LOG.warn("ledger: shard {}: adopted the matcher's positions at the day start ending at eventSeq {} " +
                "(trading date {}): {} position(s) adjusted", shardId, eventSeq, date == 0 ? "unknown" : date, mismatches);
        }
        else if (mismatches > 0)
        {
            metrics.reconciliationMismatches.addAndGet(mismatches);
        }
    }

    private boolean mismatch(final int shardId, final long eventSeq, final int date, final Position p, final SymbolRow s,
        final long matcherQty, final boolean adopt)
    {
        if (p.quantity == matcherQty)
        {
            return false;
        }
        newMismatches.add(new LedgerStore.Mismatch(shardId, eventSeq, date, p.firmId, p.symbolId, p.quantity, matcherQty,
            adopt));
        if (!adopt)
        {
            LOG.warn("ledger: reconciliation mismatch at the day start of shard {} (eventSeq {}, trading date {}): firm {} " +
                "symbol {}: ledger {} shares, matcher {}", shardId, eventSeq, date, p.firmId, p.symbolId, p.quantity,
                matcherQty);
        }
        else
        {
            p.adjust(matcherQty, s.markPrice);
        }
        return true;
    }

    /** Inside a log entry whose state is not durable (a day-start header, or the tail after a gap): no commit. */
    private boolean inEntry()
    {
        for (int s = 0; s < cursor.length; s++)
        {
            if (inHeader[s] || afterGap[s] || gapPending[s])
            {
                return true;
            }
        }
        return false;
    }

    @FunctionalInterface
    interface StoreOp
    {
        void run(LedgerStore store) throws SQLException;
    }

    private void onSymbolDefined(final int shardId, final DirectBuffer buffer, final int offset)
    {
        defined.wrapAndApplyHeader(buffer, offset, header);
        final SymbolRow s = symbol((int)defined.symbolId(), shardId);
        s.ticker = ticker(defined.ticker());
        s.removed = defined.state() == SymbolState.REMOVED;
        s.dirty = true;
    }

    private static String ticker(final String raw)
    {
        int end = raw.length();
        while (end > 0 && (raw.charAt(end - 1) == '\0' || raw.charAt(end - 1) == ' '))
        {
            end--;
        }
        return raw.substring(0, end);
    }

    /**
     * A firm is in the statements of every trading date from the first on which any shard saw it. The minimum over
     * all shards is final for date D once every shard has ended D, which is when D's statements are written.
     */
    private void firm(final int firmId, final int shardId)
    {
        final int date = tradingDate[shardId];
        final FirmRow f = firms.get(firmId);
        if (f == null)
        {
            final FirmRow n = new FirmRow(firmId, date);
            n.dirty = true;
            firms.put(firmId, n);
        }
        else if (date < f.firstTradingDate)
        {
            f.firstTradingDate = date;
            f.dirty = true;
        }
    }

    private SymbolRow symbol(final int symbolId, final int shardId)
    {
        SymbolRow s = symbols.get(symbolId);
        if (s == null)
        {
            s = new SymbolRow(symbolId, shardId);
            s.ticker = Integer.toString(symbolId);
            s.dirty = true;
            symbols.put(symbolId, s);
        }
        return s;
    }

    private Position position(final int firmId, final SymbolRow s)
    {
        final long key = Position.key(firmId, s.symbolId);
        Position p = positions.get(key);
        if (p == null)
        {
            p = new Position(firmId, s.symbolId, s.shardId);
            positions.put(key, p);
            s.positions.add(p);
        }
        return p;
    }

    @Override
    public int doWork(final long nowMs) throws SQLException, IOException
    {
        if (inEntry())
        {
            return 0;
        }
        if (pendingEvents >= config.commitBatch || (pendingEvents > 0 && nowMs >= nextCommitMs))
        {
            final int n = pendingEvents;
            commit();
            nextCommitMs = nowMs + config.commitIntervalMs;
            return Math.max(1, n);
        }
        return 0;
    }

    private void commit() throws SQLException, IOException
    {
        final long start = System.nanoTime();
        for (final FirmRow f : firms.values())
        {
            if (f.dirty)
            {
                store.saveFirm(f);
                f.persisted = true;
                f.dirty = false;
            }
        }
        for (final SymbolRow s : symbols.values())
        {
            if (s.dirty)
            {
                store.saveSymbol(s);
                s.persisted = true;
                s.dirty = false;
            }
        }
        for (final Position p : positions.values())
        {
            if (p.dirty)
            {
                store.savePosition(p);
                p.persisted = true;
                p.dirty = false;
            }
        }
        store.insertDailyPositions(newLines);
        newLines.clear();
        for (final long[] d : newDays)
        {
            store.insertDay((int)d[0], (int)d[1], d[2], d[3]);
        }
        newDays.clear();
        for (final StoreOp op : gapOps)
        {
            op.run(store);
        }
        gapOps.clear();
        store.insertMismatches(newMismatches);
        newMismatches.clear();
        for (int s = 0; s < cursor.length; s++)
        {
            if (shardDirty[s])
            {
                store.saveCursor(s, cursor[s], tradingDate[s], dateKnown[s]);
                shardDirty[s] = false;
            }
        }
        // every shard has moved past a pending date: its lines are all written, the firm statements can be
        final int minDate = minTradingDate();
        final List<Integer> written = new ArrayList<>();
        while (!pendingDates.isEmpty() && pendingDates.firstKey() < minDate)
        {
            final Map.Entry<Integer, Long> e = pendingDates.pollFirstEntry();
            final int carriedLines = store.carrySkippedShards(e.getKey());
            if (carriedLines > 0)
            {
                metrics.carriedLines.addAndGet(carriedLines);
                LOG.info("ledger: trading date {}: {} position line(s) carried for shards that did not trade it",
                    e.getKey(), carriedLines);
            }
            final List<Integer> firmIds = new ArrayList<>();
            for (final FirmRow f : firms.values())
            {
                if (f.firstTradingDate <= e.getKey())
                {
                    firmIds.add(f.firmId);
                }
            }
            final int firmCount = store.writeStatements(e.getKey(), firmIds, e.getValue());
            written.add(e.getKey());
            metrics.statements.addAndGet(firmCount);
        }
        connection.commit();
        pendingEvents = 0;
        metrics.commits.incrementAndGet();
        metrics.pendingStatementDates.set(pendingDates.size());
        updateWaiting();
        metrics.lastCommitNs.set(System.nanoTime() - start);
        for (final int date : written)
        {
            statements.write(store, date);
            metrics.statementFiles.incrementAndGet();
            LOG.info("ledger: statements for trading date {} written", date);
        }
        if (!written.isEmpty())
        {
            connection.commit();
        }
    }

    /**
     * A date is complete once every shard's current trading date is later (a shard that skipped it, or jumped over it,
     * has). A shard still on a date (or whose date is unknown after a gap) holds back every pending date from it on.
     */
    private int minTradingDate()
    {
        int min = Integer.MAX_VALUE;
        for (final int d : tradingDate)
        {
            min = Math.min(min, d);
        }
        return min;
    }

    /** Per shard, the pending statement dates it holds back (committed state); logs when the oldest one's set changes. */
    private void updateWaiting()
    {
        final long[] waiting = new long[tradingDate.length];
        final StringBuilder sb = new StringBuilder();
        for (int s = 0; s < tradingDate.length; s++)
        {
            waiting[s] = pendingDates.tailMap(tradingDate[s], true).size();
            if (!pendingDates.isEmpty() && tradingDate[s] <= pendingDates.firstKey())
            {
                sb.append(sb.length() == 0 ? "" : ",").append(s);
            }
        }
        metrics.statementDatesWaiting = waiting;
        final String now = sb.toString();
        if (!now.equals(waitingLog))
        {
            if (!now.isEmpty())
            {
                LOG.info("ledger: statements for trading date {} wait on shard(s) {} (not rolled past it yet)",
                    pendingDates.firstKey(), now);
            }
            waitingLog = now;
        }
    }

    @Override
    public void close(final boolean clean)
    {
        if (connection == null)
        {
            return;
        }
        try
        {
            if (clean && pendingEvents > 0 && !inEntry())
            {
                commit();
            }
            else if (clean)
            {
                connection.rollback(); // mid-header: the events are re-applied from the committed cursor
            }

            else if (!clean)
            {
                connection.rollback();
            }
        }
        catch (final SQLException | IOException | RuntimeException e)
        {
            LOG.warn("ledger: final commit failed (the events will be re-applied from the cursor)", e);
        }
        try
        {
            connection.close();
        }
        catch (final SQLException e)
        {
            LOG.warn("ledger: close failed", e);
        }
        connection = null;
    }

    /** In-memory copy of a {@code ledger_firm} row. */
    static final class FirmRow
    {
        final int firmId;
        int firstTradingDate;
        boolean persisted;
        boolean dirty;

        FirmRow(final int firmId, final int firstTradingDate)
        {
            this.firmId = firmId;
            this.firstTradingDate = firstTradingDate;
        }
    }

    /** In-memory copy of a {@code ledger_symbol} row and the positions in the symbol. */
    static final class SymbolRow
    {
        final int symbolId;
        final int shardId;
        String ticker;
        boolean removed;
        long closePrice = Ledger.NULL_PRICE;
        String closeSource;
        Integer closeDate;
        long markPrice = Ledger.NULL_PRICE;
        String markSource;
        Integer markDate;
        boolean persisted;
        boolean dirty;
        final List<Position> positions = new ArrayList<>();

        SymbolRow(final int symbolId, final int shardId)
        {
            this.symbolId = symbolId;
            this.shardId = shardId;
        }
    }

    /**
     * The JDBC URL to connect with: an H2 URL gets {@code DB_CLOSE_ON_EXIT=FALSE} (unless it sets it), so H2's own
     * JVM shutdown hook does not close the database before this service's shutdown hook made its final commit; the
     * database closes when the service closes its last connection. Other URLs (PostgreSQL) are unchanged, and so
     * are H2 URLs with AUTO_SERVER=TRUE (H2 refuses that combination; such a database keeps H2's hook).
     */
    public static String jdbcUrl(final String url)
    {
        final String u = url.toUpperCase(java.util.Locale.ROOT);
        return u.startsWith("JDBC:H2:") && !u.contains("DB_CLOSE_ON_EXIT") && !u.contains("AUTO_SERVER=TRUE") ?
            url + ";DB_CLOSE_ON_EXIT=FALSE" : url;
    }
}
