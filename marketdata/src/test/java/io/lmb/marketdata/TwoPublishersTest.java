package io.lmb.marketdata;

import io.lmb.marketdata.wire.MdWire;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.collections.IntArrayList;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static io.lmb.marketdata.CheckpointRestartTest.drain;
import static io.lmb.marketdata.CheckpointRestartTest.engine;
import static io.lmb.marketdata.CheckpointRestartTest.engineConfig;
import static io.lmb.marketdata.CheckpointRestartTest.messages;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Feeds A and B (and any number of instances) publish the same messages, byte for byte, with the same md_seq. */
class TwoPublishersTest
{
    private final List<AutoCloseable> closeables = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception
    {
        for (int i = closeables.size() - 1; i >= 0; i--)
        {
            closeables.get(i).close();
        }
    }

    @Test
    void instancesReadingAtDifferentPacesProduceIdenticalMessagesAndSnapshots() throws Exception
    {
        final VenueDriver v = TestSupport.venueWithSymbols(2);
        final RetransmitHistory ha = new RetransmitHistory(1 << 16);
        final RetransmitHistory hb = new RetransmitHistory(1 << 16);
        final MarketDataEngine a = engine(engineConfig(2, null, 3), v.venue, ha); // tiny polls: batches split across polls
        closeables.add(a);
        for (int i = 0; i < 30; i++)
        {
            CheckpointRestartTest.activity(v, 40 + i * 7L, 1);
            if (i == 20) // day-cycle / band-stp: cause, ReferencePrice and ClosingPrice must match too
            {
                v.volatilityThenRollovers(0, DayCycleMdTest.VOL, DayCycleMdTest.DAY1);
            }
            for (int k = 0; k < 5; k++)
            {
                a.doWork(i);
            }
        }
        final MarketDataEngine b = engine(engineConfig(2, null, 10_000), v.venue, hb); // joins late, one big read
        closeables.add(b);
        drain(a, v, 99);
        drain(b, v, 99);

        assertTrue(assertSameOutput(a, ha, b, hb) > 500, "messages compared");
        // b started cold after the rolls: VOL's session is the second roll's, md_seq 1 = header definition.
        assertEquals(DayCycleMdTest.DAY1 + 1, a.builder().session(0));
        assertEquals(DayCycleMdTest.DAY1 + 1, b.builder().session(0));
        final java.util.Set<Integer> templates = new java.util.HashSet<>();
        for (final byte[] m : messages(ha, a.builder()).get(DayCycleMdTest.VOL))
        {
            templates.add(MdWire.templateId(new UnsafeBuffer(m), 0));
        }
        assertTrue(templates.contains(io.lmb.marketdata.sbe.ReferencePriceDecoder.TEMPLATE_ID)
            && templates.contains(io.lmb.marketdata.sbe.InstrumentDefinitionDecoder.TEMPLATE_ID), "new messages compared");
    }

    /**
     * Same messages (by md_seq, current session) and byte-identical snapshots for every symbol; returns the number
     * of messages compared.
     */
    static int assertSameOutput(final MarketDataEngine a, final RetransmitHistory ha, final MarketDataEngine b,
        final RetransmitHistory hb)
    {
        final TreeMap<Integer, byte[][]> ma = messages(ha, a.builder());
        final TreeMap<Integer, byte[][]> mb = messages(hb, b.builder());
        assertEquals(ma.keySet(), mb.keySet());
        int n = 0;
        for (final int id : ma.keySet())
        {
            assertEquals(a.builder().session(a.builder().symbol(id).shardId),
                b.builder().session(b.builder().symbol(id).shardId), "symbol " + id + " session");
            assertEquals(ma.get(id).length, mb.get(id).length, "symbol " + id + " md_seq");
            for (int i = 0; i < ma.get(id).length; i++)
            {
                assertNotNull(ma.get(id)[i]);
                assertArrayEquals(ma.get(id)[i], mb.get(id)[i], "symbol " + id + " md_seq " + (i + 1));
                n++;
            }
        }
        final SnapshotWriter w = new SnapshotWriter();
        final ExpandableArrayBuffer sa = new ExpandableArrayBuffer();
        final ExpandableArrayBuffer sb = new ExpandableArrayBuffer();
        final IntArrayList ids = a.builder().sortedSymbolIds();
        for (int i = 0; i < ids.size(); i++)
        {
            final int la = w.write(a.builder().symbol(ids.getInt(i)), sa, 0);
            final int lb = w.write(b.builder().symbol(ids.getInt(i)), sb, 0);
            final byte[] ba = new byte[la];
            final byte[] bb = new byte[lb];
            sa.getBytes(0, ba);
            sb.getBytes(0, bb);
            assertArrayEquals(ba, bb, "snapshot of symbol " + ids.getInt(i));
        }
        return n;
    }

    @Test
    void shardsRollingAtDifferentEventPositionsGiveTheSameOutputWhateverTheInterleaving() throws Exception
    {
        final int date = 20261118;
        final VenueDriver v = TestSupport.venueWithSymbols(2);
        final RetransmitHistory h1 = new RetransmitHistory(1 << 16);
        final RetransmitHistory hb = new RetransmitHistory(1 << 16);
        final MarketDataEngine one = engine(engineConfig(2, null, 1), v.venue, h1); // one event per shard per poll
        final MarketDataEngine big = engine(engineConfig(2, null, 10_000), v.venue, hb);
        closeables.add(one);
        closeables.add(big);
        CheckpointRestartTest.activity(v, 61, 3);
        drain(one, v, 0);
        drain(big, v, 0);
        assertSameOutput(one, h1, big, hb);

        // Shard 0 rolls early in its stream, shard 1 only after more activity: 'one' reads while it is produced.
        v.dayRollover(0, date);
        v.state(0, 1, io.lmb.sbe.SymbolState.CONTINUOUS);
        v.state(0, 2, io.lmb.sbe.SymbolState.CONTINUOUS);
        for (int i = 0; i < 6; i++)
        {
            CheckpointRestartTest.activity(v, 62 + i, 1);
            one.doWork(0);
        }
        drain(one, v, 0);
        drain(big, v, 0);
        assertEquals(date, one.builder().session(0)); // between the rolls the feed carries both sessions
        assertEquals(1, one.builder().session(1));
        assertSameOutput(one, h1, big, hb);

        CheckpointRestartTest.activity(v, 70, 2);
        v.dayRollover(1, date);
        v.state(1, 3, io.lmb.sbe.SymbolState.CONTINUOUS);
        for (int i = 0; i < 4; i++)
        {
            CheckpointRestartTest.activity(v, 71 + i, 1);
            big.doWork(0);
        }
        drain(one, v, 0);
        drain(big, v, 0);
        final RetransmitHistory hc = new RetransmitHistory(1 << 16);
        final MarketDataEngine cold = engine(engineConfig(2, null, 7), v.venue, hc); // started after both rolls
        closeables.add(cold);
        drain(cold, v, 0);
        for (int shard = 0; shard < 2; shard++)
        {
            assertEquals(date, one.builder().session(shard));
        }
        assertTrue(assertSameOutput(one, h1, big, hb) > 100);
        assertSameOutput(one, h1, cold, hc);
        // the header carried every symbol's close into the new session (the first roll closed day 0)
        final IntArrayList ids = cold.builder().sortedSymbolIds();
        for (int i = 0; i < ids.size(); i++)
        {
            final SymbolBook s = cold.builder().symbol(ids.getInt(i));
            assertTrue(s.closeSource() != 255, "close of symbol " + ids.getInt(i));
            assertEquals(0, s.closeTradingDate());
        }
    }

    /** Raw UDP receiver: every sequenced message by (session, symbolId, md_seq), plus the feed ids seen. */
    private static final class Capture implements AutoCloseable
    {
        final DatagramChannel channel;
        final ByteBuffer packet = ByteBuffer.allocateDirect(65536);
        final UnsafeBuffer view = new UnsafeBuffer(packet);
        final Map<List<Long>, byte[]> bySymbolSeq = new HashMap<>(); // (session, symbolId, md_seq)
        final Set<Integer> feedIds = new HashSet<>();
        final Set<Long> sessionIds = new HashSet<>();
        long duplicates;

        Capture(final int port) throws Exception
        {
            channel = DatagramChannel.open();
            channel.setOption(StandardSocketOptions.SO_RCVBUF, 4 << 20);
            channel.bind(new InetSocketAddress("127.0.0.1", port));
            channel.configureBlocking(false);
        }

        void poll() throws Exception
        {
            while (true)
            {
                packet.clear();
                if (channel.receive(packet) == null)
                {
                    return;
                }
                view.wrap(packet, 0, packet.position());
                feedIds.add(MdWire.feedId(view, 0));
                sessionIds.add(MdWire.sessionId(view, 0));
                int pos = MdWire.PACKET_HEADER_LENGTH;
                for (int m = 0; m < MdWire.messageCount(view, 0); m++)
                {
                    final int len = MdWire.frameLength(view, pos);
                    final int msg = pos + MdWire.FRAME_PREFIX_LENGTH;
                    if (MdWire.isSequenced(MdWire.templateId(view, msg)))
                    {
                        final byte[] bytes = new byte[len];
                        view.getBytes(msg, bytes);
                        final List<Long> key = List.of(MdWire.messageSessionId(view, msg),
                            (long)MdWire.symbolId(view, msg), MdWire.seq(view, msg));
                        if (bySymbolSeq.put(key, bytes) != null)
                        {
                            duplicates++;
                        }
                    }
                    pos = msg + len;
                }
            }
        }

        /** Holds the last message of every symbol the publisher published, in its current session. */
        boolean hasLastOf(final MarketDataPublisher p)
        {
            final BookBuilder bb = p.engine().builder();
            final IntArrayList ids = bb.sortedSymbolIds();
            for (int i = 0; i < ids.size(); i++)
            {
                final SymbolBook sym = bb.symbol(ids.getInt(i));
                if (!bySymbolSeq.containsKey(List.of(bb.session(sym.shardId), (long)sym.symbolId, sym.seq())))
                {
                    return false;
                }
            }
            return true;
        }

        @Override
        public void close() throws Exception
        {
            channel.close();
        }
    }

    @Test
    void feedsAAndBAndAPublisherStartedAfterTheRollCarryTheSameMessagesOnTheWire() throws Exception
    {
        final VenueDriver v = TestSupport.venueWithSymbols(2);
        final int a = TestSupport.ports();
        final int b = TestSupport.ports();
        final Capture ca = new Capture(a + 2);
        final Capture cb = new Capture(b + 2);
        final int c = TestSupport.ports();
        final Capture cc = new Capture(c + 2);
        closeables.add(ca);
        closeables.add(cb);
        closeables.add(cc);
        final MdConfig cfgA = TestSupport.config(0, 2, a, true, null);
        final MdConfig cfgB = TestSupport.config(1, 2, b, true, null);
        cfgB.pollLimit = 7; // B reads in different chunks than A
        cfgB.suppressCatchUp = false; // with 7-event polls the initial definitions would count as a backlog
        final MarketDataPublisher pa = new MarketDataPublisher(cfgA, v.venue);
        final MarketDataPublisher pb = new MarketDataPublisher(cfgB, v.venue);
        closeables.add(pa);
        closeables.add(pb);
        pa.start();
        pb.start();
        assertTrue(pa.awaitReady(5_000) && pb.awaitReady(5_000));
        final MarketDataPublisher[] pc = new MarketDataPublisher[1];
        for (int i = 0; i < 30; i++)
        {
            CheckpointRestartTest.activity(v, 3_000 + i, 1);
            if (i == 20)
            {
                v.volatilityThenRollovers(0, DayCycleMdTest.VOL, DayCycleMdTest.DAY1);
                final MdConfig cfgC = TestSupport.config(2, 2, c, true, null); // cold, after shard 0's rolls
                cfgC.pollLimit = 5;
                cfgC.suppressCatchUp = false; // multicasts from the day start on, as the running ones did
                pc[0] = new MarketDataPublisher(cfgC, v.venue);
                closeables.add(pc[0]);
                pc[0].start();
            }
            for (int k = 0; k < 3; k++)
            {
                ca.poll();
                cb.poll();
                cc.poll();
                Thread.sleep(1);
            }
        }
        TestSupport.await("both publishers consumed everything", 10_000, () ->
        {
            for (int s = 0; s < 2; s++)
            {
                if (pa.engine().builder().lastEventSeq(s) != v.venue.eventCount(s)
                    || pb.engine().builder().lastEventSeq(s) != v.venue.eventCount(s)
                    || pc[0].engine().builder().lastEventSeq(s) != v.venue.eventCount(s))
                {
                    return false;
                }
            }
            return true;
        });
        TestSupport.await("every message received on all feeds", 10_000, () ->
        {
            try
            {
                ca.poll();
                cb.poll();
                cc.poll();
            }
            catch (final Exception e)
            {
                throw new AssertionError(e);
            }
            return ca.hasLastOf(pa) && cb.hasLastOf(pb) && cc.hasLastOf(pc[0]) && ca.bySymbolSeq.size() == cb.bySymbolSeq.size();
        });
        assertTrue(ca.bySymbolSeq.size() > 500, "messages: " + ca.bySymbolSeq.size());
        assertEquals(ca.bySymbolSeq.keySet(), cb.bySymbolSeq.keySet());
        for (final var e : ca.bySymbolSeq.entrySet())
        {
            assertTrue(Arrays.equals(e.getValue(), cb.bySymbolSeq.get(e.getKey())), "B differs at " + e.getKey());
        }
        // The cold publisher: a subset of A, byte for byte, holding everything of the current day start on.
        final long today = DayCycleMdTest.DAY1 + 1;
        int fromDayStart = 0;
        for (final var e : cc.bySymbolSeq.entrySet())
        {
            assertTrue(Arrays.equals(e.getValue(), ca.bySymbolSeq.get(e.getKey())), "C differs at " + e.getKey());
        }
        for (final List<Long> k : ca.bySymbolSeq.keySet())
        {
            if (k.get(0) == today)
            {
                assertTrue(cc.bySymbolSeq.containsKey(k), "C misses " + k);
                fromDayStart++;
            }
        }
        assertTrue(fromDayStart > 20, "messages of the day compared: " + fromDayStart);
        assertEquals(0, cc.duplicates);
        assertEquals(0, ca.duplicates + cb.duplicates);
        assertEquals(Set.of(MdWire.FEED_A), ca.feedIds);
        assertEquals(Set.of(MdWire.FEED_B), cb.feedIds);
        assertEquals(ca.sessionIds, cb.sessionIds);
    }
}
