package io.lmb.marketdata;

import io.lmb.common.Events;
import io.lmb.marketdata.book.OrderBook;
import io.lmb.marketdata.sbe.AuctionIndicativeEncoder;
import io.lmb.marketdata.sbe.BookSide;
import io.lmb.marketdata.sbe.ClosingPriceEncoder;
import io.lmb.marketdata.sbe.CloseSource;
import io.lmb.marketdata.sbe.InstrumentDefinitionEncoder;
import io.lmb.marketdata.sbe.LevelUpdateEncoder;
import io.lmb.marketdata.sbe.MessageHeaderEncoder;
import io.lmb.marketdata.sbe.ReferencePriceEncoder;
import io.lmb.marketdata.sbe.StateCause;
import io.lmb.marketdata.sbe.SeqHeaderEncoder;
import io.lmb.marketdata.sbe.SymbolStatusEncoder;
import io.lmb.marketdata.sbe.TradePrintEncoder;
import io.lmb.marketdata.sbe.TradingState;
import io.lmb.marketdata.sbe.YesNo;
import io.lmb.marketdata.wire.MdWire;
import io.lmb.sbe.AuctionUpdateDecoder;
import io.lmb.sbe.BookDeltaDecoder;
import io.lmb.sbe.ClosePriceSource;
import io.lmb.sbe.ClosingPriceDecoder;
import io.lmb.sbe.CommandAppliedDecoder;
import io.lmb.sbe.DayRolledDecoder;
import io.lmb.sbe.ReferencePriceAppliedDecoder;
import io.lmb.sbe.SymbolDefinedDecoder;
import io.lmb.sbe.SymbolStateChangedDecoder;
import io.lmb.sbe.TradeDecoder;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.collections.Int2ObjectHashMap;
import org.agrona.collections.IntArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteOrder;
import java.util.ArrayList;

/**
 * Turns shards' event streams into sequenced market data messages. Deterministic: the output (message
 * bytes and their order) is a pure function of each shard's event stream, independent of how the
 * streams are interleaved or chunked, so two publisher instances and a restarted instance agree.
 *
 * <p>Rules:
 * <ul>
 *   <li>Events of a log entry are staged per shard and applied only when that entry's
 *       {@code CommandApplied} arrives. Books therefore always sit on a batch boundary and output
 *       is emitted in whole batches.</li>
 *   <li>Each symbol has a sequence counter starting at 1; every message for the symbol takes the
 *       next value. One message per relevant event: BookDelta, Trade, SymbolStateChanged,
 *       AuctionUpdate, SymbolDefined, ReferencePriceApplied, ClosingPrice. DayRolled additionally removes any level still resting for
 *       the shard's symbols (a no-op when the matcher already emitted the deltas).</li>
 *   <li>The last message of each symbol in a batch carries {@link MdWire#FLAG_END_OF_BATCH}.</li>
 *   <li>Events at or below the last seen eventSeq of the shard are dropped (at-least-once delivery).</li>
 *   <li>Feed sessions: every symbol's messages carry its shard's session ({@code SeqHeader.sessionId}): the trading
 *       date of the shard's latest {@code DayRolled}, or the configured base before the first. At a
 *       {@code DayRolled} (after its LevelUpdates in the old session) the shard's symbols are dropped and the
 *       day-start header re-creates them: md_seq restarts at 1, and each header {@code SymbolDefined} gives an
 *       {@code InstrumentDefinition}, a {@code ReferencePrice} with the band computed by the matcher's rule, and a
 *       {@code ClosingPrice} repeating the symbol's last close (from the header; previousClose null).
 *       So the output from a day start on depends only on the events after it: a publisher started cold at
 *       the {@code DayRolled} publishes the same bytes as one that ran through it. Sessions change per shard
 *       (per symbol), never at a point that depends on how shards interleave.</li>
 *   <li>A shard started without a known day start ({@link #resetShard} with {@code anchored = false}) publishes
 *       nothing until its next {@code DayRolled}.</li>
 * </ul>
 * Single-threaded. Allocation-free in steady state (new symbols and buffer growth allocate).
 */
public final class BookBuilder
{
    private static final Logger LOG = LoggerFactory.getLogger(BookBuilder.class);
    /** matcher-core {@code Codes.MAX_PRICE}: the band's upper clamp. */
    static final long MATCHER_MAX_PRICE = 1_000_000_000L;

    /** Receives the builder's output, one whole batch at a time. */
    public interface Output
    {
        /** One sequenced message (messageHeader + body). The buffer is only valid during the call. */
        void onMessage(int shardId, SymbolBook symbol, DirectBuffer buffer, int offset, int length);

        /** Called after the last message of a batch that produced at least one message. */
        void onBatchEnd(int shardId, long firstReceiveNanos, long eventTimestampNs);

        /** The shard's DayRolled started a new feed session (called after the batch's messages, before onBatchEnd). */
        default void onSessionStart(int shardId, long sessionId)
        {
        }
    }

    private final Output output;
    private final Int2ObjectHashMap<SymbolBook> symbols = new Int2ObjectHashMap<>();
    private final IntArrayList sortedSymbolIds = new IntArrayList();
    private final Int2ObjectHashMap<ShardStage> shards = new Int2ObjectHashMap<>();

    private final ExpandableArrayBuffer batch = new ExpandableArrayBuffer(64 * 1024);
    private final IntArrayList messageOffsets = new IntArrayList();
    private final IntArrayList messageLengths = new IntArrayList();
    private final ArrayList<SymbolBook> messageSymbols = new ArrayList<>();
    private final ArrayList<SymbolBook> touched = new ArrayList<>();
    private int batchLength;

    private final BookDeltaDecoder bookDelta = new BookDeltaDecoder();
    private final TradeDecoder trade = new TradeDecoder();
    private final SymbolStateChangedDecoder stateChanged = new SymbolStateChangedDecoder();
    private final AuctionUpdateDecoder auctionUpdate = new AuctionUpdateDecoder();
    private final SymbolDefinedDecoder symbolDefined = new SymbolDefinedDecoder();
    private final ReferencePriceAppliedDecoder referenceApplied = new ReferencePriceAppliedDecoder();
    private final ClosingPriceDecoder closingPrice = new ClosingPriceDecoder();
    private final DayRolledDecoder dayRolled = new DayRolledDecoder();

    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final LevelUpdateEncoder levelUpdate = new LevelUpdateEncoder();
    private final TradePrintEncoder tradePrint = new TradePrintEncoder();
    private final SymbolStatusEncoder symbolStatus = new SymbolStatusEncoder();
    private final AuctionIndicativeEncoder auctionIndicative = new AuctionIndicativeEncoder();
    private final InstrumentDefinitionEncoder instrumentDefinition = new InstrumentDefinitionEncoder();
    private final ReferencePriceEncoder referencePrice = new ReferencePriceEncoder();
    private final ClosingPriceEncoder closingPriceOut = new ClosingPriceEncoder();

    private long duplicateEvents;
    private long eventGaps;
    private long eventsProcessed;

    public BookBuilder(final Output output)
    {
        this.output = output;
    }

    /**
     * Feed one event (SBE messageHeader + body) of any shard.
     *
     * @param receiveNanos monotonic receive time, only used for latency measurement
     */
    public void onEvent(final DirectBuffer buffer, final int offset, final int length, final long receiveNanos)
    {
        if (length < MdWire.HEADER_LENGTH + 32 || !Events.isEvent(buffer, offset))
        {
            return;
        }
        final int shardId = Events.shardId(buffer, offset);
        final long eventSeq = Events.eventSeq(buffer, offset);
        ShardStage stage = shards.get(shardId);
        if (stage == null)
        {
            stage = new ShardStage(shardId);
            shards.put(shardId, stage);
        }
        if (eventSeq <= stage.lastEventSeq)
        {
            duplicateEvents++;
            return;
        }
        if (stage.lastEventSeq == 0 && eventSeq != 1)
        {
            LOG.warn("shard {} stream starts at eventSeq {}, not 1: sequence numbers will not match a publisher "
                + "that saw the whole stream", shardId, eventSeq);
            eventGaps++;
        }
        else if (stage.lastEventSeq != 0 && eventSeq != stage.lastEventSeq + 1)
        {
            LOG.error("shard {} event gap: {} -> {}", shardId, stage.lastEventSeq, eventSeq);
            eventGaps++;
        }
        stage.lastEventSeq = eventSeq;
        eventsProcessed++;

        if (!stage.batchOpen)
        {
            stage.batchOpen = true;
            stage.firstReceiveNanos = receiveNanos;
        }

        final int templateId = Events.templateId(buffer, offset);
        switch (templateId)
        {
            case BookDeltaDecoder.TEMPLATE_ID, TradeDecoder.TEMPLATE_ID, SymbolStateChangedDecoder.TEMPLATE_ID,
                AuctionUpdateDecoder.TEMPLATE_ID, SymbolDefinedDecoder.TEMPLATE_ID, DayRolledDecoder.TEMPLATE_ID,
                ReferencePriceAppliedDecoder.TEMPLATE_ID, ClosingPriceDecoder.TEMPLATE_ID ->
                stage.stage(buffer, offset, length);
            case CommandAppliedDecoder.TEMPLATE_ID -> commit(stage, Events.timestampNs(buffer, offset));
            default ->
            {
            }
        }
    }

    public SymbolBook symbol(final int symbolId)
    {
        return symbols.get(symbolId);
    }

    /** Known symbol ids in ascending order. Do not modify. */
    public IntArrayList sortedSymbolIds()
    {
        return sortedSymbolIds;
    }

    public long lastEventSeq(final int shardId)
    {
        final ShardStage s = shards.get(shardId);
        return s == null ? 0 : s.lastEventSeq;
    }

    /** eventSeq of the last CommandApplied applied for the shard: the books reflect exactly the events up to it. */
    public long committedEventSeq(final int shardId)
    {
        final ShardStage s = shards.get(shardId);
        return s == null ? 0 : s.committedEventSeq;
    }

    /** Shard ids seen so far (or restored). Allocates; not for the hot path. */
    public int[] shardIds()
    {
        final int[] ids = new int[shards.size()];
        int i = 0;
        for (final int id : shards.keySet())
        {
            ids[i++] = id;
        }
        java.util.Arrays.sort(ids);
        return ids;
    }

    /** Restore: the next event expected for the shard is committedEventSeq + 1. Only before any event. */
    void restoreShard(final int shardId, final long committedEventSeq, final long session)
    {
        final ShardStage stage = new ShardStage(shardId);
        stage.lastEventSeq = committedEventSeq;
        stage.committedEventSeq = committedEventSeq;
        stage.session = session;
        shards.put(shardId, stage);
    }

    /**
     * Forgets the shard (its symbols and staged events) and expects the event after {@code afterEventSeq} next, in
     * {@code session}. {@code anchored = false}: the position is not known to be a day start, so nothing is applied
     * until the next {@code DayRolled} (which starts its own session). Between batches only.
     */
    public void resetShard(final int shardId, final long afterEventSeq, final long session, final boolean anchored)
    {
        dropSymbolsOf(shardId);
        final ShardStage stage = new ShardStage(shardId);
        stage.lastEventSeq = afterEventSeq;
        stage.committedEventSeq = afterEventSeq;
        stage.session = session;
        stage.anchored = anchored;
        shards.put(shardId, stage);
    }

    /** True if the shard was seen or restored. */
    public boolean knows(final int shardId)
    {
        return shards.containsKey(shardId);
    }

    /** Feed session of the shard's symbols (0 if the shard is unknown). */
    public long session(final int shardId)
    {
        final ShardStage s = shards.get(shardId);
        return s == null ? 0 : s.session;
    }

    /** False while the shard waits for a DayRolled (see {@link #resetShard}). */
    public boolean anchored(final int shardId)
    {
        final ShardStage s = shards.get(shardId);
        return s == null || s.anchored;
    }

    /** Newest session over all shards (the packet header's diagnostic sessionId); {@code base} if none is larger. */
    public long newestSession(final long base)
    {
        long max = base;
        for (final ShardStage s : shards.values())
        {
            max = Math.max(max, s.session);
        }
        return max;
    }

    /** Restore: creates (or returns) the symbol so its fields can be filled. Only before any event. */
    SymbolBook restoreSymbol(final int symbolId, final int shardId)
    {
        return symbolFor(symbolId, shardId);
    }

    public long duplicateEvents()
    {
        return duplicateEvents;
    }

    public long eventGaps()
    {
        return eventGaps;
    }

    public long eventsProcessed()
    {
        return eventsProcessed;
    }

    // ---------------------------------------------------------------------------------------------

    private void commit(final ShardStage stage, final long timestampNs)
    {
        batchLength = 0;
        messageOffsets.clear();
        messageLengths.clear();
        messageSymbols.clear();
        touched.clear();

        final ExpandableArrayBuffer data = stage.data;
        for (int i = 0; i < stage.offsets.size(); i++)
        {
            final int at = stage.offsets.getInt(i);
            if (!stage.anchored)
            {
                if (Events.templateId(data, at) != DayRolledDecoder.TEMPLATE_ID)
                {
                    continue; // no known day start yet: wait for the next roll
                }
                stage.anchored = true;
                LOG.info("shard {}: day start found at eventSeq {}, publishing from it", stage.shardId,
                    Events.eventSeq(data, at));
            }
            apply(stage.shardId, data, at, timestampNs);
        }
        stage.headerOpen = false;

        for (int i = 0; i < touched.size(); i++)
        {
            final SymbolBook s = touched.get(i);
            if (s.lastMessageOffset >= 0)
            {
                MdWire.setFlags(batch, s.lastMessageOffset, MdWire.FLAG_END_OF_BATCH);
                s.lastMessageOffset = -1;
            }
        }
        final int count = messageOffsets.size();
        for (int i = 0; i < count; i++)
        {
            output.onMessage(stage.shardId, messageSymbols.get(i), batch, messageOffsets.getInt(i), messageLengths.getInt(i));
        }
        if (stage.sessionStarted)
        {
            stage.sessionStarted = false;
            output.onSessionStart(stage.shardId, stage.session);
        }
        if (count > 0)
        {
            output.onBatchEnd(stage.shardId, stage.firstReceiveNanos, timestampNs);
        }
        stage.committedEventSeq = stage.lastEventSeq;
        stage.reset();
    }

    private void apply(final int shardId, final DirectBuffer b, final int offset, final long timestampNs)
    {
        final int templateId = Events.templateId(b, offset);
        final int blockLength = b.getShort(offset, ByteOrder.LITTLE_ENDIAN) & 0xFFFF;
        final int version = b.getShort(offset + 6, ByteOrder.LITTLE_ENDIAN) & 0xFFFF;
        final int body = offset + MdWire.HEADER_LENGTH;
        switch (templateId)
        {
            case BookDeltaDecoder.TEMPLATE_ID ->
            {
                bookDelta.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)bookDelta.symbolId(), shardId);
                final int sideRaw = bookDelta.sideRaw();
                if (sideRaw != 1 && sideRaw != 2)
                {
                    return;
                }
                final long qty = Math.max(0, bookDelta.quantity());
                s.book.set(OrderBook.sideIndex(sideRaw), bookDelta.price(), qty, bookDelta.orderCount());
                final int at = begin(LevelUpdateEncoder.BLOCK_LENGTH, LevelUpdateEncoder.TEMPLATE_ID);
                levelUpdate.wrap(batch, at + MdWire.HEADER_LENGTH);
                seqHeader(levelUpdate.seqHeader(), s, timestampNs);
                levelUpdate.price(bookDelta.price()).quantity(qty).orderCount(qty == 0 ? 0 : bookDelta.orderCount())
                    .side(BookSide.get((short)sideRaw));
                end(s, at, MdWire.HEADER_LENGTH + LevelUpdateEncoder.BLOCK_LENGTH);
            }
            case TradeDecoder.TEMPLATE_ID ->
            {
                trade.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)trade.symbolId(), shardId);
                final int at = begin(TradePrintEncoder.BLOCK_LENGTH, TradePrintEncoder.TEMPLATE_ID);
                tradePrint.wrap(batch, at + MdWire.HEADER_LENGTH);
                seqHeader(tradePrint.seqHeader(), s, timestampNs);
                tradePrint.matchId(trade.matchId()).price(trade.price()).quantity(trade.quantity())
                    .aggressorSide(BookSide.get(trade.aggressorSideRaw()))
                    .isAuction(trade.isAuctionRaw() == 1 ? YesNo.YES : YesNo.NO);
                end(s, at, MdWire.HEADER_LENGTH + TradePrintEncoder.BLOCK_LENGTH);
            }
            case SymbolStateChangedDecoder.TEMPLATE_ID ->
            {
                stateChanged.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)stateChanged.symbolId(), shardId);
                s.state = stateChanged.newStateRaw();
                s.stateCause = stateChanged.causeRaw();
                final int at = begin(SymbolStatusEncoder.BLOCK_LENGTH, SymbolStatusEncoder.TEMPLATE_ID);
                symbolStatus.wrap(batch, at + MdWire.HEADER_LENGTH);
                seqHeader(symbolStatus.seqHeader(), s, timestampNs);
                symbolStatus.reasonCode(stateChanged.reasonCode())
                    .state(TradingState.get(stateChanged.newStateRaw()))
                    .previousState(TradingState.get(stateChanged.previousStateRaw()))
                    .cause(MdWire.stateCause(s.stateCause));
                end(s, at, MdWire.HEADER_LENGTH + SymbolStatusEncoder.BLOCK_LENGTH);
            }
            case AuctionUpdateDecoder.TEMPLATE_ID ->
            {
                auctionUpdate.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)auctionUpdate.symbolId(), shardId);
                final int at = begin(AuctionIndicativeEncoder.BLOCK_LENGTH, AuctionIndicativeEncoder.TEMPLATE_ID);
                auctionIndicative.wrap(batch, at + MdWire.HEADER_LENGTH);
                seqHeader(auctionIndicative.seqHeader(), s, timestampNs);
                auctionIndicative.price(auctionUpdate.price())
                    .matchedQuantity(auctionUpdate.matchedQuantity())
                    .imbalanceQuantity(auctionUpdate.imbalanceQuantity())
                    .imbalanceSide(BookSide.get(auctionUpdate.imbalanceSideRaw()))
                    .isFinal(auctionUpdate.isFinalRaw() == 1 ? YesNo.YES : YesNo.NO);
                end(s, at, MdWire.HEADER_LENGTH + AuctionIndicativeEncoder.BLOCK_LENGTH);
            }
            case SymbolDefinedDecoder.TEMPLATE_ID ->
            {
                symbolDefined.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)symbolDefined.symbolId(), shardId);
                s.tickSize = symbolDefined.tickSize();
                s.lotSize = symbolDefined.lotSize();
                final long ref = symbolDefined.referencePrice();
                final long bandBps = symbolDefined.priceBandBps();
                if (ref != s.referencePrice || bandBps != s.priceBandBps)
                {
                    // The matcher recomputed the band without a ReferencePriceApplied: the last one no longer holds.
                    s.bandLow = Long.MIN_VALUE;
                    s.bandHigh = Long.MIN_VALUE;
                }
                s.referencePrice = ref;
                s.priceBandBps = bandBps;
                s.dynamicBandBps = symbolDefined.dynamicBandBps();
                s.volatilityAuctionNs = symbolDefined.volatilityAuctionNs();
                s.state = symbolDefined.stateRaw();
                symbolDefined.getTicker(s.ticker, 0);
                final int at = begin(InstrumentDefinitionEncoder.BLOCK_LENGTH,
                    InstrumentDefinitionEncoder.TEMPLATE_ID);
                instrumentDefinition.wrap(batch, at + MdWire.HEADER_LENGTH);
                seqHeader(instrumentDefinition.seqHeader(), s, timestampNs);
                instrumentDefinition.tickSize(s.tickSize).lotSize(s.lotSize).referencePrice(s.referencePrice)
                    .putTicker(s.ticker, 0).state(TradingState.get((short)s.state))
                    .priceBandBps(s.priceBandBps).dynamicBandBps(s.dynamicBandBps)
                    .volatilityAuctionNs(s.volatilityAuctionNs);
                end(s, at, MdWire.HEADER_LENGTH + InstrumentDefinitionEncoder.BLOCK_LENGTH);
                final ShardStage stage = shards.get(shardId);
                if (stage.headerOpen && s.referencePrice != Long.MIN_VALUE && s.tickSize > 0)
                {
                    // Day-start header: the ReferencePriceApplied that set today's band is in the previous session.
                    computeBand(s);
                    referenceMessage(s, timestampNs);
                }
                if (stage.headerOpen && symbolDefined.lastCloseSourceRaw() != ClosePriceSource.NULL_VAL.value())
                {
                    // ... and so is the close: carried by the header (the close before it is not, so previousClose
                    // is null here; a publisher started at the day start could not know it).
                    s.closePrice = symbolDefined.lastClosePrice();
                    s.previousClose = Long.MIN_VALUE;
                    s.closeTradingDate = (int)symbolDefined.lastCloseTradingDate();
                    s.closeSource = symbolDefined.lastCloseSourceRaw();
                    closeMessage(s, timestampNs);
                }
            }
            case ReferencePriceAppliedDecoder.TEMPLATE_ID ->
            {
                referenceApplied.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)referenceApplied.symbolId(), shardId);
                s.referencePrice = referenceApplied.referencePrice();
                s.bandLow = referenceApplied.bandLow();
                s.bandHigh = referenceApplied.bandHigh();
                referenceMessage(s, timestampNs);
            }
            case ClosingPriceDecoder.TEMPLATE_ID ->
            {
                closingPrice.wrap(b, body, blockLength, version);
                final SymbolBook s = symbolFor((int)closingPrice.symbolId(), shardId);
                s.closePrice = closingPrice.price();
                s.previousClose = closingPrice.previousClose();
                s.closeTradingDate = closingPrice.tradingDate();
                s.closeSource = closingPrice.sourceRaw();
                closeMessage(s, timestampNs);
            }
            case DayRolledDecoder.TEMPLATE_ID ->
            {
                clearShardBooks(shardId, timestampNs);
                dayRolled.wrap(b, body, blockLength, version);
                startSession(shardId, dayRolled.tradingDate());
            }
            default ->
            {
            }
        }
    }

    private void closeMessage(final SymbolBook s, final long timestampNs)
    {
        final int at = begin(ClosingPriceEncoder.BLOCK_LENGTH, ClosingPriceEncoder.TEMPLATE_ID);
        closingPriceOut.wrap(batch, at + MdWire.HEADER_LENGTH);
        seqHeader(closingPriceOut.seqHeader(), s, timestampNs);
        closingPriceOut.price(s.closePrice).previousClose(s.previousClose).tradingDate(s.closeTradingDate)
            .source(MdWire.closeSource(s.closeSource));
        end(s, at, MdWire.HEADER_LENGTH + ClosingPriceEncoder.BLOCK_LENGTH);
    }

    private void referenceMessage(final SymbolBook s, final long timestampNs)
    {
        final int at = begin(ReferencePriceEncoder.BLOCK_LENGTH, ReferencePriceEncoder.TEMPLATE_ID);
        referencePrice.wrap(batch, at + MdWire.HEADER_LENGTH);
        seqHeader(referencePrice.seqHeader(), s, timestampNs);
        referencePrice.referencePrice(s.referencePrice).bandLow(s.bandLow).bandHigh(s.bandHigh);
        end(s, at, MdWire.HEADER_LENGTH + ReferencePriceEncoder.BLOCK_LENGTH);
    }

    /** The matcher's limit price band ({@code Symbol.computeBand}, matcher-core): ref +/- bps, inward to the tick. */
    static void computeBand(final SymbolBook s)
    {
        final long ref = s.referencePrice;
        final long tick = s.tickSize;
        final long bps = s.priceBandBps;
        final long denom = 10_000L * tick;
        long low = bps >= 10_000L ? tick : Math.ceilDiv(ref * (10_000L - bps), denom) * tick;
        if (low < tick)
        {
            low = tick;
        }
        long high = Math.floorDiv(ref * (10_000L + bps), denom) * tick;
        if (high > MATCHER_MAX_PRICE)
        {
            high = (MATCHER_MAX_PRICE / tick) * tick;
        }
        s.bandLow = low;
        s.bandHigh = high;
    }

    /**
     * New feed session for the shard at its DayRolled: its symbols are dropped (their last message in this batch keeps
     * END_OF_BATCH, in the old session) and re-created by the header with md_seq from 1.
     */
    private void startSession(final int shardId, final long tradingDate)
    {
        final ShardStage stage = shards.get(shardId);
        dropSymbolsOf(shardId);
        stage.session = tradingDate;
        stage.headerOpen = true;
        stage.sessionStarted = true;
    }

    private void dropSymbolsOf(final int shardId)
    {
        for (int i = sortedSymbolIds.size() - 1; i >= 0; i--)
        {
            final int id = sortedSymbolIds.getInt(i);
            final SymbolBook s = symbols.get(id);
            if (s.shardId != shardId)
            {
                continue;
            }
            if (s.lastMessageOffset >= 0)
            {
                MdWire.setFlags(batch, s.lastMessageOffset, MdWire.FLAG_END_OF_BATCH);
                s.lastMessageOffset = -1;
            }
            symbols.remove(id);
            sortedSymbolIds.removeAt(i);
        }
    }

    /** Safety net on DayRolled: removes every level still resting on the shard's symbols, in symbolId order. */
    private void clearShardBooks(final int shardId, final long timestampNs)
    {
        for (int i = 0; i < sortedSymbolIds.size(); i++)
        {
            final SymbolBook s = symbols.get(sortedSymbolIds.getInt(i));
            if (s.shardId != shardId || s.book.isEmpty())
            {
                continue;
            }
            for (int side = OrderBook.BID; side <= OrderBook.ASK; side++)
            {
                while (s.book.levels(side) > 0)
                {
                    final long price = s.book.price(side, 0);
                    s.book.set(side, price, 0, 0);
                    final int at = begin(LevelUpdateEncoder.BLOCK_LENGTH, LevelUpdateEncoder.TEMPLATE_ID);
                    levelUpdate.wrap(batch, at + MdWire.HEADER_LENGTH);
                    seqHeader(levelUpdate.seqHeader(), s, timestampNs);
                    levelUpdate.price(price).quantity(0).orderCount(0)
                        .side(BookSide.get((short)OrderBook.wireSide(side)));
                    end(s, at, MdWire.HEADER_LENGTH + LevelUpdateEncoder.BLOCK_LENGTH);
                }
            }
        }
    }

    private int begin(final int blockLength, final int templateId)
    {
        final int at = batchLength;
        batch.checkLimit(at + MdWire.MAX_SEQUENCED_LENGTH + 64);
        header.wrap(batch, at)
            .blockLength(blockLength)
            .templateId(templateId)
            .schemaId(MessageHeaderEncoder.SCHEMA_ID)
            .version(MessageHeaderEncoder.SCHEMA_VERSION);
        return at;
    }

    private static void seqHeader(final SeqHeaderEncoder h, final SymbolBook s, final long timestampNs)
    {
        s.seq++;
        s.lastTransactTimeNs = timestampNs;
        h.seq(s.seq).transactTimeNs(timestampNs).symbolId(s.symbolId).flags((short)0).reserved1((short)0).reserved2(0)
            .sessionId(s.sessionId);
    }

    private void end(final SymbolBook s, final int at, final int length)
    {
        messageOffsets.addInt(at);
        messageLengths.addInt(length);
        messageSymbols.add(s);
        if (s.lastMessageOffset < 0)
        {
            touched.add(s);
        }
        s.lastMessageOffset = at;
        batchLength = at + length;
    }

    private SymbolBook symbolFor(final int symbolId, final int shardId)
    {
        SymbolBook s = symbols.get(symbolId);
        if (s == null)
        {
            s = new SymbolBook(symbolId);
            final ShardStage stage = shards.get(shardId);
            s.sessionId = stage == null ? 0 : stage.session;
            symbols.put(symbolId, s);
            int i = 0;
            while (i < sortedSymbolIds.size() && sortedSymbolIds.getInt(i) < symbolId)
            {
                i++;
            }
            sortedSymbolIds.addInt(i, symbolId);
        }
        s.shardId = shardId;
        return s;
    }

    private static final class ShardStage
    {
        final int shardId;
        final ExpandableArrayBuffer data = new ExpandableArrayBuffer(4096);
        final IntArrayList offsets = new IntArrayList();
        int length;
        long lastEventSeq;
        long committedEventSeq;
        boolean batchOpen;
        long firstReceiveNanos;
        /** Feed session of the shard's symbols. */
        long session;
        /** False: position not known to be a day start; skip everything until a DayRolled. */
        boolean anchored = true;
        /** Inside the batch of a DayRolled, after it: header SymbolDefined events get their band. */
        boolean headerOpen;
        boolean sessionStarted;

        ShardStage(final int shardId)
        {
            this.shardId = shardId;
        }

        void stage(final DirectBuffer buffer, final int offset, final int len)
        {
            data.putBytes(length, buffer, offset, len);
            offsets.addInt(length);
            length += len;
        }

        void reset()
        {
            offsets.clear();
            length = 0;
            batchOpen = false;
            firstReceiveNanos = 0;
        }
    }
}
