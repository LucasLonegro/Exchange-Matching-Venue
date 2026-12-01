package io.lmb.matcher;

import io.lmb.api.TimerScheduler;
import io.lmb.common.Events;
import io.lmb.sbe.ClosePriceSource;
import io.lmb.sbe.CommandAppliedDecoder;
import io.lmb.sbe.MessageHeaderDecoder;
import io.lmb.sbe.PositionCarriedDecoder;
import io.lmb.sbe.Side;
import io.lmb.sbe.SymbolDefinedDecoder;
import io.lmb.sbe.SymbolState;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.List;

import static io.lmb.matcher.OrderScenarioTest.assertKinds;
import static io.lmb.matcher.OrderScenarioTest.t;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The day-start header of a DayRollover: DayRolled, then one SymbolDefined per non-removed symbol (definition order,
 * state PRE_OPEN, the roll's correlationId), then one PositionCarried per non-zero firm-symbol position (creation
 * order), then CommandApplied.
 */
class DayStartHeaderTest
{
    static final int A = 100;
    static final int B = 200;
    static final int C = 300;
    static final long SA = 1001;

    private long cl = 1;

    private static long session(final int firm)
    {
        return firm * 10L + 1;
    }

    /** seller rests, buyer lifts it: one trade of q at px. */
    private void cross(final Harness h, final int seller, final int buyer, final int sym, final long px, final long q)
    {
        h.send(Cmd.limit(session(seller), cl++, seller, sym, Side.SELL, px, q));
        final List<Ev> evs = h.send(Cmd.limit(session(buyer), cl++, buyer, sym, Side.BUY, px, q));
        assertTrue(t(evs).stream().anyMatch(s -> s.startsWith("TRADE")), () -> t(evs).toString());
    }

    private static String symdef(final long corr, final int sym, final long ref, final long bps, final String ticker)
    {
        return "SYMDEF corr=" + corr + " sym=" + sym + " tick=1 lot=1 ref=" + ref + " max=1000000 bps=" + bps + " ticker=" +
            ticker + " state=PRE_OPEN";
    }

    private static String pos(final int date, final int firm, final int sym, final long net)
    {
        return "POSCARRIED date=" + date + " f=" + firm + " sym=" + sym + " net=" + net;
    }

    /**
     * Symbols: 1 (traded), 2 (collar parameters, traded flat for two firms), 3 (halted, an order but no fill),
     * 4 (traded, then removed). Positions: long, short, zero (two kinds), and on the removed symbol.
     */
    private Harness day1()
    {
        final Harness h = new Harness().standard(); // symbol 1 AAPL ref 10_000, firms 100, 200, 300
        h.send(Cmd.symbol(2, 2, "MSFT", 1, 1, 5_000, 1_000_000, 500, SymbolState.CONTINUOUS, 300, 1_000_000_000L));
        h.send(Cmd.symbol(3, 3, "IBM", 1, 1, 20_000, 1_000_000, 1000, SymbolState.CONTINUOUS));
        h.send(Cmd.symbol(4, 4, "GONE", 1, 1, 1_000, 1_000_000, 1000, SymbolState.CONTINUOUS));
        cross(h, B, A, 1, 10_000, 10);               // fs(B,1) -10, fs(A,1) +10
        cross(h, A, C, 2, 5_000, 5);                 // fs(A,2), fs(C,2)
        cross(h, C, A, 2, 5_010, 5);                 // ... both back to 0
        h.send(Cmd.limit(SA, cl++, A, 3, Side.BUY, 19_000, 3)); // fs(A,3): an order, never a fill
        h.send(Cmd.state(5, 3, SymbolState.HALTED, 0));
        cross(h, C, B, 4, 1_000, 7);                 // fs(C,4) -7, fs(B,4) +7
        h.send(Cmd.state(6, 4, SymbolState.REMOVED, 0));
        return h;
    }

    @Test
    void headerFollowsDayRolledWithEveryLiveSymbolThenEveryNonZeroPosition()
    {
        final Harness h = day1();
        final List<Ev> roll = h.send(Cmd.dayRoll(50, 20261117));
        final List<String> texts = t(roll);
        int k = texts.indexOf("DAYROLLED corr=50 date=20261117 n=1");
        assertTrue(k > 0, texts::toString);
        assertEquals(List.of(
            symdef(50, 1, 10_000, 1000, "AAPL"),
            symdef(50, 2, 5_010, 500, "MSFT"),   // the close is the next reference
            symdef(50, 3, 20_000, 1000, "IBM"),  // halted: PRE_OPEN like the others; no close, reference kept
            pos(20261117, B, 1, -10),
            pos(20261117, A, 1, 10),
            pos(20261117, C, 4, -7),             // removed symbol: positions still carried
            pos(20261117, B, 4, 7)), texts.subList(k + 1, texts.size()));
        // the header is the end of the entry: only CommandApplied follows it
        assertEquals(roll.size(), texts.size());
        // SymbolDefined carries the full definition, collar parameters included
        final SymbolDefinedDecoder msft = roll.get(k + 2).symbolDefined();
        assertEquals(300, msft.dynamicBandBps());
        assertEquals(1_000_000_000L, msft.volatilityAuctionNs());
        // the day start is DayRolled's eventSeq; the header follows it densely
        final long dayStart = roll.get(k).seq();
        for (int i = k + 1; i < roll.size(); i++)
        {
            assertEquals(dayStart + (i - k), roll.get(i).seq());
        }
        final PositionCarriedDecoder p = roll.get(k + 4).positionCarried();
        assertEquals(PositionCarriedDecoder.BLOCK_LENGTH + 8, roll.get(k + 4).bytes.length);
        assertEquals(-10, p.netPosition());
        new StreamChecker().check(h.events);
    }

    @Test
    void rejectedRollEmitsNoHeader()
    {
        final Harness h = day1();
        h.send(Cmd.dayRoll(50, 20261117));
        assertEquals(List.of("CMDREJ corr=51 t=14 r=INVALID_STATE_TRANSITION"), t(h.send(Cmd.dayRoll(51, 20261117))));
        assertEquals(List.of("CMDREJ corr=52 t=14 r=INVALID_STATE_TRANSITION"), t(h.send(Cmd.dayRoll(52, 20261116))));
    }

    @Test
    void emptyShardAndNoPositionsGiveAShortHeader()
    {
        final Harness empty = new Harness();
        assertEquals(List.of("DAYROLLED corr=1 date=20261117 n=0"), t(empty.send(Cmd.dayRoll(1, 20261117))));
        final Harness flat = new Harness().standard();
        flat.send(Cmd.limit(SA, 1, A, 1, Side.BUY, 9_900, 10)); // an order, no fill: no position
        final List<Ev> roll = flat.send(Cmd.dayRoll(2, 20261117));
        assertKinds(roll, "ER:EXPIRED", "DELTA", "CLOSE", "STATE", "DAYROLLED", "SYMDEF");
        assertEquals(symdef(2, 1, 10_000, 1000, "AAPL"), roll.get(5).text());
    }

    @Test
    void restoredMachineRollsToIdenticalBytesAndChainHash()
    {
        final Harness a = day1();
        a.send(Cmd.dayRoll(50, 20261117));
        a.send(Cmd.state(7, 1, SymbolState.CONTINUOUS, 0));
        cross(a, A, C, 1, 10_000, 4); // A 10 -> 6, new fs(C,1) +4
        final Harness r = a.restoreCopy();
        final List<Ev> ra = a.send(Cmd.dayRoll(60, 20261118));
        final List<Ev> rr = r.send(Cmd.dayRoll(60, 20261118));
        assertTrue(Harness.sameBytes(ra, rr), () -> t(ra) + "\n" + t(rr));
        assertArrayEquals(a.m.chainHash(), r.m.chainHash());
        assertArrayEquals(Harness.snapshot(a.m), Harness.snapshot(r.m));
        final List<String> texts = t(ra);
        assertEquals(List.of(pos(20261118, B, 1, -10), pos(20261118, A, 1, 6), pos(20261118, C, 4, -7),
            pos(20261118, B, 4, 7), pos(20261118, C, 1, 4)), texts.subList(texts.size() - 5, texts.size()));
        new StreamChecker().check(a.events);
    }

    /**
     * A large header in one log entry: 500 symbols and 3,000 carried positions. Every event is handed to the sink on
     * its own (no per-entry buffer), so the only bound is eventIdx / CommandApplied.eventCount (uint32). The roll
     * does not allocate per symbol or position.
     */
    @Test
    void largeHeaderInOneEntryAndNoAllocationPerSymbol()
    {
        final int symbols = 500;
        final int firms = 60;
        final Harness h = new Harness();
        h.checkInvariants = false;
        for (int s = 1; s <= symbols; s++)
        {
            h.send(Cmd.symbol(s, s, "S" + s, 1, 1, 10_000, 1_000_000, 1000, SymbolState.CONTINUOUS));
        }
        for (int f = 1; f <= firms; f++)
        {
            h.send(Cmd.risk(1000 + f, f, 1_000_000_000_000L, 10_000_000, true));
        }
        for (int s = 1; s <= symbols; s++)
        {
            for (int k = 0; k < 6; k += 2)
            {
                final int seller = 1 + (s * 6 + k) % firms;
                final int buyer = 1 + (s * 6 + k + 1) % firms;
                cross(h, seller, buyer, s, 10_000, 1 + k);
            }
        }
        assertEquals(symbols * 6, h.m.firmSymbols.size());

        // a second machine with a counting sink replays the same log, so the roll can be measured without copies
        final MatcherShard m = new MatcherShard(0, new MatcherConfig(64, 16, 256, 16));
        final CommandAppliedDecoder applied = new CommandAppliedDecoder();
        final MessageHeaderDecoder header = new MessageHeaderDecoder();
        final long[] eventCount = new long[1];
        m.bind((buffer, offset, length) ->
        {
            if (Events.templateId(buffer, offset) == CommandAppliedDecoder.TEMPLATE_ID)
            {
                eventCount[0] = applied.wrapAndApplyHeader(buffer, offset, header).eventCount();
            }
        }, new NoTimers());
        for (final Harness.Entry e : h.entries)
        {
            m.onCommand(new UnsafeBuffer(e.command()), 0, e.command().length, e.logPosition(), e.timestampNs());
        }

        final List<Ev> first = h.send(Cmd.dayRoll(9_000, 20261117));
        final int dayRolled = t(first).indexOf("DAYROLLED corr=9000 date=20261117 n=0");
        assertEquals(symbols + symbols * 6, first.size() - dayRolled - 1, "header size");
        assertTrue(first.get(first.size() - 1).is(PositionCarriedDecoder.TEMPLATE_ID));
        new StreamChecker().check(h.events);

        final UnsafeBuffer roll1 = new UnsafeBuffer(Cmd.dayRoll(9_000, 20261117));
        final UnsafeBuffer roll2 = new UnsafeBuffer(Cmd.dayRoll(9_001, 20261118));
        final UnsafeBuffer roll3 = new UnsafeBuffer(Cmd.dayRoll(9_002, 20261119));
        final long pos = h.entries.get(h.entries.size() - 1).logPosition();
        final long ts = h.now;
        m.onCommand(roll1, 0, roll1.capacity(), pos, ts);
        assertEquals(first.size(), eventCount[0], "same roll on the replica");
        m.onCommand(roll2, 0, roll2.capacity(), pos + 64, ts + 1000); // also warms the roll path up
        // per symbol: ClosingPrice (previous close) and ReferencePriceApplied; DayRolled; the header
        final long expected = 2L * symbols + 1 + symbols + symbols * 6L;
        assertEquals(expected, eventCount[0]);
        final com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
        final long tid = Thread.currentThread().threadId();
        final long before = mx.getThreadAllocatedBytes(tid);
        m.onCommand(roll3, 0, roll3.capacity(), pos + 128, ts + 2000);
        final long allocated = mx.getThreadAllocatedBytes(tid) - before;
        assertEquals(expected, eventCount[0]);
        // a few constant bytes at most (the measurement itself), never an object per symbol or position
        assertTrue(allocated < 16L * symbols, "a roll of " + symbols + " symbols allocated " + allocated + " bytes");
    }

    /** The SymbolDefined events of a batch, in order. */
    private static List<SymbolDefinedDecoder> defs(final List<Ev> evs)
    {
        return evs.stream().filter(e -> e.is(SymbolDefinedDecoder.TEMPLATE_ID)).map(Ev::symbolDefined).toList();
    }

    private static void assertClose(final SymbolDefinedDecoder d, final long px, final long date, final ClosePriceSource src)
    {
        assertEquals(px, d.lastClosePrice(), "lastClosePrice of " + d.symbolId());
        assertEquals(date, d.lastCloseTradingDate(), "lastCloseTradingDate of " + d.symbolId());
        assertEquals(src, d.lastCloseSource(), "lastCloseSource of " + d.symbolId());
    }

    /**
     * Every SymbolDefined carries the symbol's last ClosingPrice: none for a new definition, the close the roll
     * just emitted in the header (date = the day closed: 0 for the first roll), the auction close of the day after.
     */
    @Test
    void headerCarriesTheCloseJustEmitted()
    {
        final Harness h = day1();
        assertClose(defs(h.events).get(0), Cmd.NULL, 0, ClosePriceSource.NULL_VAL); // AAPL's definition: never closed
        final List<SymbolDefinedDecoder> first = defs(h.send(Cmd.dayRoll(50, 20261117)));
        assertEquals(3, first.size());
        assertClose(first.get(0), 10_000, 0, ClosePriceSource.LAST_TRADE);
        assertClose(first.get(1), 5_010, 0, ClosePriceSource.LAST_TRADE);
        assertClose(first.get(2), Cmd.NULL, 0, ClosePriceSource.NONE);   // IBM: no trade, no previous close

        // day 2: AAPL closes in the closing auction at 10_020; the next header carries it with its date
        h.send(Cmd.state(7, 1, SymbolState.AUCTION_CALL, 0));
        h.send(Cmd.limit(session(B), cl++, B, 1, Side.SELL, 10_020, 3));
        h.send(Cmd.limit(session(A), cl++, A, 1, Side.BUY, 10_020, 3));
        h.send(Cmd.state(8, 1, SymbolState.CLOSED, 0));
        final List<SymbolDefinedDecoder> second = defs(h.send(Cmd.dayRoll(60, 20261118)));
        assertClose(second.get(0), 10_020, 20261117, ClosePriceSource.AUCTION);
        assertClose(second.get(1), 5_010, 20261117, ClosePriceSource.PREVIOUS_CLOSE);
        assertClose(second.get(2), Cmd.NULL, 20261117, ClosePriceSource.NONE);
        new StreamChecker().check(h.events);
    }

    /**
     * Every non-removed symbol gets a ClosingPrice at every roll, so a symbol halted all day still gets one: the
     * older price with source PREVIOUS_CLOSE and the date of the day it was carried through. A re-definition
     * during the day (before any close) repeats the latest close unchanged; a re-created symbol starts with none.
     */
    @Test
    void aSymbolHaltedAllDayCarriesTheOlderCloseAndRedefinitionsRepeatIt()
    {
        final Harness h = new Harness().standard();
        cross(h, B, A, 1, 10_010, 2);
        h.send(Cmd.dayRoll(50, 20261117));
        h.send(Cmd.state(7, 1, SymbolState.HALTED, 0));
        final List<SymbolDefinedDecoder> header = defs(h.send(Cmd.dayRoll(60, 20261118)));
        assertClose(header.get(0), 10_010, 20261117, ClosePriceSource.PREVIOUS_CLOSE);
        final List<SymbolDefinedDecoder> redef = defs(h.send(Cmd.symbol(61, 1, "AAPL", 1, 1, 10_000, 1_000_000, 500,
            SymbolState.CONTINUOUS)));
        assertClose(redef.get(0), 10_010, 20261117, ClosePriceSource.PREVIOUS_CLOSE);
        h.send(Cmd.state(62, 1, SymbolState.REMOVED, 0));
        final List<SymbolDefinedDecoder> recreated = defs(h.send(Cmd.symbol(63, 1, "AAPL", 1, 1, 10_000, 1_000_000,
            500, SymbolState.CONTINUOUS)));
        assertClose(recreated.get(0), Cmd.NULL, 0, ClosePriceSource.NULL_VAL);
        new StreamChecker().check(h.events);
    }

    /** The last close is in the snapshot: a restored machine re-defines and rolls to the same bytes. */
    @Test
    void lastCloseSurvivesASnapshot()
    {
        final Harness a = day1();
        a.send(Cmd.dayRoll(50, 20261117));
        final Harness r = a.restoreCopy();
        assertArrayEquals(Harness.snapshot(a.m), Harness.snapshot(r.m));
        final byte[] redefine = Cmd.symbol(51, 2, "MSFT", 1, 1, 5_000, 1_000_000, 500, SymbolState.CONTINUOUS, 300,
            1_000_000_000L);
        final List<Ev> da = a.send(redefine);
        final List<Ev> dr = r.send(redefine);
        assertTrue(Harness.sameBytes(da, dr), () -> t(da) + "\n" + t(dr));
        assertClose(defs(dr).get(0), 5_010, 0, ClosePriceSource.LAST_TRADE);
        final List<Ev> ra = a.send(Cmd.dayRoll(60, 20261118));
        final List<Ev> rr = r.send(Cmd.dayRoll(60, 20261118));
        assertTrue(Harness.sameBytes(ra, rr), () -> t(ra) + "\n" + t(rr));
        assertClose(defs(rr).get(1), 5_010, 20261117, ClosePriceSource.PREVIOUS_CLOSE);
    }

    private static final class NoTimers implements TimerScheduler
    {
        public void schedule(final long correlationId, final long deadlineNs)
        {
        }

        public void cancel(final long correlationId)
        {
        }
    }
}
